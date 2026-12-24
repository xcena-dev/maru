#include <fcntl.h>
#include <sys/mman.h>

#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "maru/allocator_plugin.h"
#include "unique_fd.h"

namespace {

struct Grant {
    maru::UniqueFd fd;
    bool retired{false};
};

struct Plugin {
    uint64_t capacity{1};
    bool deferMappedRelease{false};
    std::chrono::milliseconds delay{0};
    bool slowAllocate{true};
    bool slowStatus{false};
    bool slowMaxChunks{false};
    std::string backing;
    bool connected{false};
    uint64_t nextId{1};
    uint64_t busyReleases{0};
    std::map<uint64_t, Grant> grants;
};

int openPlugin(const char *config, void **ctx) {
    auto plugin = std::make_unique<Plugin>();
    std::string_view options(config);
    while (!options.empty()) {
        const size_t comma = options.find(',');
        const auto option = options.substr(0, comma);
        options = comma == options.npos ? std::string_view{} : options.substr(comma + 1);
        const auto separator = option.find('=');
        if (separator == option.npos) return -EINVAL;
        const auto key = option.substr(0, separator);
        const auto value = option.substr(separator + 1);
        if (key == "capacity") {
            const char *end = value.data() + value.size();
            const auto parsed = std::from_chars(value.data(), end, plugin->capacity);
            if (parsed.ec != std::errc{} || parsed.ptr != end || plugin->capacity == 0)
                return -EINVAL;
        } else if (key == "delay_ms") {
            const char *end = value.data() + value.size();
            uint32_t delayMs = 0;
            const auto parsed = std::from_chars(value.data(), end, delayMs);
            if (parsed.ec != std::errc{} || parsed.ptr != end) return -EINVAL;
            plugin->delay = std::chrono::milliseconds(delayMs);
        } else if (key == "slow") {
            plugin->slowAllocate = plugin->slowStatus = plugin->slowMaxChunks = false;
            for (std::string_view calls = value; !calls.empty();) {
                const size_t plus = calls.find('+');
                const auto call = calls.substr(0, plus);
                calls = plus == calls.npos ? std::string_view{} : calls.substr(plus + 1);
                if (call == "allocate") {
                    plugin->slowAllocate = true;
                } else if (call == "status") {
                    plugin->slowStatus = true;
                } else if (call == "max_chunks") {
                    plugin->slowMaxChunks = true;
                } else {
                    return -EINVAL;
                }
            }
        } else if (key == "busy" && (value == "0" || value == "1")) {
            plugin->deferMappedRelease = value == "1";
        } else if (key == "backing" && !value.empty() && value.front() == '/') {
            plugin->backing = value;
        } else {
            return -EINVAL;
        }
    }
    *ctx = plugin.release();
    return 0;
}

void closePlugin(void *ctx) { delete static_cast<Plugin *>(ctx); }

bool stillMapped(const Grant &grant) {
    // INTENTIONAL: each grant has fresh bytes; the seal only models delayed capacity reuse.
    return ::fcntl(grant.fd.get(), F_ADD_SEALS, F_SEAL_WRITE) != 0;
}

void collectRetired(Plugin &plugin) {
    for (auto it = plugin.grants.begin(); it != plugin.grants.end();) {
        if (it->second.retired && !stillMapped(it->second)) {
            it = plugin.grants.erase(it);
        } else {
            ++it;
        }
    }
}

int allocate(void *ctx, uint64_t size, maru_chunk *out) {
    auto &plugin = *static_cast<Plugin *>(ctx);
    if (plugin.slowAllocate && plugin.delay.count() > 0) {
        std::fprintf(stderr, "test plugin: allocating\n");
        std::this_thread::sleep_for(plugin.delay);
    }
    plugin.connected = plugin.backing.empty() || ::access(plugin.backing.c_str(), F_OK) == 0;
    if (!plugin.connected) return -EAGAIN;
    if (size == 0 || size > static_cast<uint64_t>(std::numeric_limits<off_t>::max())) return -EINVAL;
    collectRetired(plugin);
    if (plugin.grants.size() >= plugin.capacity) return -ENOMEM;

    maru::UniqueFd fd(::memfd_create("maru-test-chunk", MFD_ALLOW_SEALING | MFD_CLOEXEC));
    if (!fd.valid() || ::ftruncate(fd.get(), static_cast<off_t>(size)) != 0) return -EIO;
    maru::UniqueFd duplicate(::fcntl(fd.get(), F_DUPFD_CLOEXEC, 0));
    if (!duplicate.valid()) return -EIO;
    const uint64_t id = plugin.nextId++;
    plugin.grants.emplace(id, Grant{std::move(fd)});
    *out = maru_chunk{id, size, duplicate.release()};
    return 0;
}

void release(void *ctx, uint64_t id) {
    auto &plugin = *static_cast<Plugin *>(ctx);
    auto it = plugin.grants.find(id);
    if (it == plugin.grants.end()) return;
    if (plugin.deferMappedRelease && stillMapped(it->second)) {
        it->second.retired = true;
        ++plugin.busyReleases;
    } else {
        plugin.grants.erase(it);
    }
}

size_t status(void *ctx, char *buf, size_t len) {
    auto &plugin = *static_cast<Plugin *>(ctx);
    if (plugin.slowStatus) std::this_thread::sleep_for(plugin.delay);
    collectRetired(plugin);
    return std::snprintf(buf, len, "state=%s\ncapacity=%llu\nlive_chunks=%zu\nbusy_releases=%llu\n",
                         plugin.connected ? "up" : "down",
                         static_cast<unsigned long long>(plugin.capacity), plugin.grants.size(),
                         static_cast<unsigned long long>(plugin.busyReleases));
}

uint64_t maxChunks(void *ctx) {
    const auto &plugin = *static_cast<Plugin *>(ctx);
    if (plugin.slowMaxChunks) std::this_thread::sleep_for(plugin.delay);
    return plugin.connected ? plugin.capacity : 0;
}

int probe() {
#ifdef MARU_TEST_PLUGIN_PROBE_RESULT
    return MARU_TEST_PLUGIN_PROBE_RESULT;
#else
    return 1;
#endif
}

}  // namespace

extern "C" const maru_allocator_plugin_ops *maru_allocator_plugin_v1() {
#ifdef MARU_TEST_BAD_PLUGIN_ABI
    constexpr uint32_t version = MARU_ALLOCATOR_PLUGIN_ABI_VERSION + 1;
#else
    constexpr uint32_t version = MARU_ALLOCATOR_PLUGIN_ABI_VERSION;
#endif
    static const maru_allocator_plugin_ops ops{
        version, sizeof(ops), openPlugin, closePlugin, allocate, release, status, maxChunks,
        probe, {}};
    return &ops;
}
