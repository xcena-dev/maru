#include "plugin_chunk_source.h"

#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <iterator>

#include "log.h"

namespace maru {

std::unique_ptr<PluginChunkSource> PluginChunkSource::load(const std::string &path,
                                                          const std::string &config) {
    std::unique_ptr<PluginChunkSource> plugin(new PluginChunkSource(path));
    if (path.empty() || path.front() != '/') {
        logf(LogLevel::Error, "chunk provider path must be absolute: %s", path.c_str());
        return nullptr;
    }
    plugin->file_.reset(::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK));
    struct stat st{};
    if (!plugin->file_.valid() || ::fstat(plugin->file_.get(), &st) != 0) {
        logf(LogLevel::Error, "cannot open chunk provider %s: %s",
             path.c_str(), std::strerror(errno));
        return nullptr;
    }
    if (!S_ISREG(st.st_mode) || (st.st_uid != 0 && st.st_uid != ::geteuid()) ||
        (st.st_mode & (S_IWGRP | S_IWOTH))) {
        logf(LogLevel::Error, "unsafe chunk provider file type, owner or mode: %s", path.c_str());
        return nullptr;
    }
    const std::string fdPath = "/proc/self/fd/" + std::to_string(plugin->file_.get());
    plugin->library_ = ::dlopen(fdPath.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!plugin->library_) {
        logf(LogLevel::Error, "cannot load chunk provider %s: %s", path.c_str(), ::dlerror());
        return nullptr;
    }
    const auto entry = reinterpret_cast<decltype(&maru_chunk_provider_v1)>(
        ::dlsym(plugin->library_, "maru_chunk_provider_v1"));
    const auto *ops = entry ? entry() : nullptr;
    if (!ops || ops->abi_version != MARU_CHUNK_PROVIDER_ABI_VERSION ||
        ops->struct_size < sizeof(*ops) || !ops->open || !ops->close || !ops->allocate ||
        !ops->release || !ops->status || !ops->max_chunks ||
        std::any_of(std::begin(ops->reserved), std::end(ops->reserved),
                    [](const void *slot) { return slot != nullptr; })) {
        logf(LogLevel::Error, "invalid chunk provider ABI or operations: %s", path.c_str());
        return nullptr;
    }
    const int rc = ops->open(config.c_str(), &plugin->context_);
    if (rc != 0) {
        logf(LogLevel::Error, "chunk provider open failed for %s (status=%d)", path.c_str(), rc);
        return nullptr;
    }
    plugin->ops_ = ops;
    return plugin;
}

PluginChunkSource::~PluginChunkSource() {
    if (ops_) ops_->close(context_);
    if (library_) ::dlclose(library_);
}

int PluginChunkSource::allocate(uint64_t size, Chunk &out) {
    std::lock_guard<std::mutex> lock(mutex_);
    maru_chunk chunk{0, 0, -1};
    const int rc = ops_->allocate(context_, size, &chunk);
    if (rc != 0) return rc;
    UniqueFd fd(chunk.fd);
    if (!fd.valid() || ::fcntl(fd.get(), F_SETFD, FD_CLOEXEC) < 0) {
        fd.reset();
        ops_->release(context_, chunk.id);
        logf(LogLevel::Error, "chunk provider returned an unusable fd");
        return -EIO;
    }
    out = Chunk{chunk.id, chunk.size, std::move(fd)};
    return 0;
}

void PluginChunkSource::release(uint64_t id) {
    std::lock_guard<std::mutex> lock(mutex_);
    ops_->release(context_, id);
}

std::string PluginChunkSource::status() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string text(256, '\0');
    for (int attempt = 0; attempt < 2; ++attempt) {
        const size_t bytes = ops_->status(context_, text.data(), text.size());
        if (bytes < text.size()) {
            text.resize(bytes);
            return text;
        }
        if (bytes >= text.max_size()) break;
        text.resize(bytes + 1);
    }
    return "status_error=invalid_length\n";
}

uint64_t PluginChunkSource::maxChunks() {
    std::lock_guard<std::mutex> lock(mutex_);
    return ops_->max_chunks(context_);
}

}  // namespace maru
