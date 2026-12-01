#include <fcntl.h>
#include <sys/mman.h>

#include <cerrno>
#include <charconv>
#include <cstdio>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <string_view>

#include "maru/chunk_provider.h"
#include "unique_fd.h"

namespace {

struct Grant {
    maru::UniqueFd fd;
    bool retired{false};
};

struct Provider {
    uint64_t capacity{1};
    bool deferMappedRelease{false};
    std::string backing;
    bool connected{false};
    uint64_t nextId{1};
    uint64_t busyReleases{0};
    std::map<uint64_t, Grant> grants;
};

int openProvider(const char *config, void **ctx) {
    auto provider = std::make_unique<Provider>();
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
            const auto parsed = std::from_chars(value.data(), end, provider->capacity);
            if (parsed.ec != std::errc{} || parsed.ptr != end || provider->capacity == 0)
                return -EINVAL;
        } else if (key == "busy" && (value == "0" || value == "1")) {
            provider->deferMappedRelease = value == "1";
        } else if (key == "backing" && !value.empty() && value.front() == '/') {
            provider->backing = value;
        } else {
            return -EINVAL;
        }
    }
    *ctx = provider.release();
    return 0;
}

void closeProvider(void *ctx) { delete static_cast<Provider *>(ctx); }

bool stillMapped(const Grant &grant) {
    // INTENTIONAL: each grant has fresh bytes; the seal only models delayed capacity reuse.
    return ::fcntl(grant.fd.get(), F_ADD_SEALS, F_SEAL_WRITE) != 0;
}

void collectRetired(Provider &provider) {
    for (auto it = provider.grants.begin(); it != provider.grants.end();) {
        if (it->second.retired && !stillMapped(it->second)) {
            it = provider.grants.erase(it);
        } else {
            ++it;
        }
    }
}

int allocate(void *ctx, uint64_t size, maru_chunk *out) {
    auto &provider = *static_cast<Provider *>(ctx);
    provider.connected = provider.backing.empty() || ::access(provider.backing.c_str(), F_OK) == 0;
    if (!provider.connected) return -EAGAIN;
    if (size == 0 || size > static_cast<uint64_t>(std::numeric_limits<off_t>::max())) return -EINVAL;
    collectRetired(provider);
    if (provider.grants.size() >= provider.capacity) return -ENOMEM;

    maru::UniqueFd fd(::memfd_create("maru-test-chunk", MFD_ALLOW_SEALING | MFD_CLOEXEC));
    if (!fd.valid() || ::ftruncate(fd.get(), static_cast<off_t>(size)) != 0) return -EIO;
    maru::UniqueFd duplicate(::fcntl(fd.get(), F_DUPFD_CLOEXEC, 0));
    if (!duplicate.valid()) return -EIO;
    const uint64_t id = provider.nextId++;
    provider.grants.emplace(id, Grant{std::move(fd)});
    *out = maru_chunk{id, size, duplicate.release()};
    return 0;
}

void release(void *ctx, uint64_t id) {
    auto &provider = *static_cast<Provider *>(ctx);
    auto it = provider.grants.find(id);
    if (it == provider.grants.end()) return;
    if (provider.deferMappedRelease && stillMapped(it->second)) {
        it->second.retired = true;
        ++provider.busyReleases;
    } else {
        provider.grants.erase(it);
    }
}

size_t status(void *ctx, char *buf, size_t len) {
    auto &provider = *static_cast<Provider *>(ctx);
    collectRetired(provider);
    return std::snprintf(buf, len, "state=%s\ncapacity=%llu\nlive_chunks=%zu\nbusy_releases=%llu\n",
                         provider.connected ? "up" : "down",
                         static_cast<unsigned long long>(provider.capacity), provider.grants.size(),
                         static_cast<unsigned long long>(provider.busyReleases));
}

uint64_t maxChunks(void *ctx) {
    const auto &provider = *static_cast<Provider *>(ctx);
    return provider.connected ? provider.capacity : 0;
}

int probe() {
#ifdef MARU_TEST_PROVIDER_PROBE_RESULT
    return MARU_TEST_PROVIDER_PROBE_RESULT;
#else
    return 1;
#endif
}

}  // namespace

extern "C" const maru_chunk_provider_ops *maru_chunk_provider_v1() {
#ifdef MARU_TEST_BAD_PROVIDER_ABI
    constexpr uint32_t version = MARU_CHUNK_PROVIDER_ABI_VERSION + 1;
#else
    constexpr uint32_t version = MARU_CHUNK_PROVIDER_ABI_VERSION;
#endif
    static const maru_chunk_provider_ops ops{
        version, sizeof(ops), openProvider, closeProvider, allocate, release, status, maxChunks,
        probe, {}};
    return &ops;
}
