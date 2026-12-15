#include "plugin_chunk_source.h"

#include <dirent.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iterator>
#include <string_view>
#include <vector>

#include "log.h"

namespace maru {

static bool trustedOwner(const struct stat &st) {
    return st.st_uid == 0 || st.st_uid == ::geteuid();
}

static bool writableByOthers(const struct stat &st) {
    return (st.st_mode & (S_IWGRP | S_IWOTH)) != 0;
}

static void warnIfSlow(const std::string &path, const char *call,
                       std::chrono::steady_clock::duration took) {
    if (took <= std::chrono::seconds(MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS)) return;
    logf(LogLevel::Warn, "allocator plugin %s: %s took %.1f s, over its %u s limit", path.c_str(),
         call, std::chrono::duration<double>(took).count(), MARU_ALLOCATOR_PLUGIN_MAX_CALL_SECONDS);
}

static std::string pluginPath(const std::string &root, std::string_view path) {
    if (path.empty()) return root;
    return root + (root.back() == '/' ? "" : "/") + std::string(path);
}

static int openPluginDirectory(const std::string &root, std::string_view path) {
    constexpr auto endOfPath = std::string_view::npos;
    constexpr int directoryFlags = O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
    size_t begin = 0;
    size_t end = 0;
    UniqueFd directory(::open(root.c_str(), directoryFlags | O_PATH));
    if (!directory.valid()) return -errno;

    for (;;) {
        const bool leaf = begin == endOfPath;
        struct stat st{};
        if (::fstat(directory.get(), &st) != 0) return -errno;
        const bool writable = writableByOthers(st);
        if (!trustedOwner(st) || (writable && (leaf || !(st.st_mode & S_ISVTX)))) {
            logf(LogLevel::Error,
                 "unsafe allocator plugin directory owner or mode: %s. "
                 "Fix the directory ownership or permissions, or on a DAX host start with "
                 "--allocator-plugin=none.",
                 pluginPath(root, path.substr(0, end)).c_str());
            return -EACCES;
        }
        if (leaf) return directory.release();

        end = path.find('/', begin);
        const std::string component(path.substr(begin, end - begin));
        if (component == "..") return -EINVAL;
        begin = end == endOfPath ? endOfPath : path.find_first_not_of('/', end);
        const int flags = directoryFlags | (begin == endOfPath ? O_RDONLY : O_PATH);
        UniqueFd child(::openat(directory.get(), component.c_str(), flags));
        if (!child.valid()) {
            const int error = errno;
            // INTENTIONAL: absence under a shared sticky directory is not enough to use DAX.
            return error == ENOENT && writable ? -EACCES : -error;
        }
        directory = std::move(child);
    }
}

static int pluginFiles(DIR *directory, std::vector<std::string> &files) {
    constexpr std::string_view suffix = ".so";
    for (;;) {
        errno = 0;
        const auto *entry = ::readdir(directory);
        if (!entry) return -errno;
        const std::string_view name(entry->d_name);
        if (name.size() >= suffix.size() && name.substr(name.size() - suffix.size()) == suffix)
            files.emplace_back(name);
    }
}

int PluginChunkSource::select(const std::string &root, std::string_view relativeDirectory,
                               const std::string &name,
                               const std::string &config, std::unique_ptr<ChunkSource> &out) {
    out.reset();
    if (name == "none") return 0;
    if (name.find_first_of("/\r\n") != std::string::npos) {
        logf(LogLevel::Error, "--allocator-plugin needs a name without a path or line breaks");
        return -EINVAL;
    }
    if (root.empty() || root.front() != '/' || relativeDirectory.empty() ||
        relativeDirectory.front() == '/') {
        logf(LogLevel::Error, "invalid allocator plugin root or relative directory");
        return -EINVAL;
    }

    const std::string directory = pluginPath(root, relativeDirectory);
    const int directoryResult = openPluginDirectory(root, relativeDirectory);
    if (directoryResult < 0) {
        if (directoryResult == -ENOENT && name.empty()) return 0;
        logf(LogLevel::Error, "cannot open allocator plugin directory %s: %s",
             directory.c_str(), std::strerror(-directoryResult));
        return directoryResult;
    }
    UniqueFd fd(directoryResult);

    const auto closeDirectory = [](DIR *dir) { ::closedir(dir); };
    std::unique_ptr<DIR, decltype(closeDirectory)> entries(::fdopendir(fd.get()), closeDirectory);
    if (!entries) {
        const int error = errno;
        logf(LogLevel::Error, "cannot read allocator plugin directory %s: %s",
             directory.c_str(), std::strerror(error));
        return -error;
    }
    const int directoryFd = fd.release();
    std::vector<std::string> files;
    if (name.empty()) {
        const int rc = pluginFiles(entries.get(), files);
        if (rc != 0) {
            logf(LogLevel::Error, "cannot read allocator plugin directory %s: %s",
                 directory.c_str(), std::strerror(-rc));
            return rc;
        }
        std::sort(files.begin(), files.end());
    } else {
        files.push_back(name + ".so");
    }

    // INTENTIONAL: a library may stay loaded after dlclose, so do not reuse its /proc/self/fd path during discovery.
    std::vector<UniqueFd> probedFiles;
    std::unique_ptr<PluginChunkSource> selected;
    for (const auto &fileName : files) {
        auto plugin = load(directoryFd, directory, fileName);
        if (!plugin) return -EINVAL;
        const int present = plugin->ops_->probe();
        if (present < 0 || present > 1) {
            logf(LogLevel::Error, "allocator plugin probe failed for %s (status=%d)",
                 plugin->path().c_str(), present);
            return present < 0 ? present : -EINVAL;
        }
        if (present == 0) {
            if (!name.empty()) {
                logf(LogLevel::Error, "backing allocator is not installed for allocator plugin %s",
                     plugin->path().c_str());
                return -ENODEV;
            }
            probedFiles.push_back(std::move(plugin->file_));
            continue;
        }
        if (selected) {
            logf(LogLevel::Error, "multiple allocator plugins detected: %s and %s; select a name",
                 selected->path().c_str(), plugin->path().c_str());
            return -EEXIST;
        }
        selected = std::move(plugin);
    }
    if (!selected) return 0;
    const int rc = selected->ops_->open(config.c_str(), &selected->context_);
    if (rc != 0) {
        logf(LogLevel::Error, "allocator plugin open failed for %s (status=%d)",
             selected->path().c_str(), rc);
        return rc;
    }
    selected->opened_ = true;
    logf(LogLevel::Info, "using allocator plugin %s", selected->path().c_str());
    out = std::move(selected);
    return 0;
}

std::unique_ptr<PluginChunkSource> PluginChunkSource::load(int directoryFd,
                                                          const std::string &directory,
                                                          const std::string &fileName) {
    if (fileName.find_first_of("\r\n") != std::string::npos) {
        logf(LogLevel::Error, "allocator plugin file name contains a line break");
        return nullptr;
    }
    const std::string path = directory + "/" + fileName;
    std::unique_ptr<PluginChunkSource> plugin(new PluginChunkSource(path));
    plugin->file_.reset(::openat(directoryFd, fileName.c_str(),
                                 O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK));
    struct stat st{};
    if (!plugin->file_.valid() || ::fstat(plugin->file_.get(), &st) != 0) {
        logf(LogLevel::Error, "cannot open allocator plugin %s: %s",
             path.c_str(), std::strerror(errno));
        return nullptr;
    }
    if (!S_ISREG(st.st_mode) || !trustedOwner(st) || writableByOthers(st)) {
        logf(LogLevel::Error, "unsafe allocator plugin file type, owner or mode: %s", path.c_str());
        return nullptr;
    }
    const std::string fdPath = "/proc/self/fd/" + std::to_string(plugin->file_.get());
    plugin->library_ = ::dlopen(fdPath.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!plugin->library_) {
        logf(LogLevel::Error, "cannot load allocator plugin %s: %s", path.c_str(), ::dlerror());
        return nullptr;
    }
    const auto entry = reinterpret_cast<decltype(&maru_allocator_plugin_v1)>(
        ::dlsym(plugin->library_, "maru_allocator_plugin_v1"));
    const auto *ops = entry ? entry() : nullptr;
    if (!ops || ops->abi_version != MARU_ALLOCATOR_PLUGIN_ABI_VERSION ||
        ops->struct_size < sizeof(*ops) || !ops->open || !ops->close || !ops->allocate ||
        !ops->release || !ops->status || !ops->max_chunks || !ops->probe ||
        std::any_of(std::begin(ops->reserved), std::end(ops->reserved),
                    [](const void *slot) { return slot != nullptr; })) {
        logf(LogLevel::Error, "invalid allocator plugin ABI or operations: %s", path.c_str());
        return nullptr;
    }
    plugin->ops_ = ops;
    return plugin;
}

PluginChunkSource::~PluginChunkSource() {
    if (opened_) ops_->close(context_);
    if (library_) ::dlclose(library_);
}

int PluginChunkSource::allocate(uint64_t size, Chunk &out) {
    std::unique_lock<std::mutex> lock(mutex_);
    maru_chunk chunk{0, 0, -1};
    const auto start = std::chrono::steady_clock::now();
    const int rc = ops_->allocate(context_, size, &chunk);
    const auto took = std::chrono::steady_clock::now() - start;
    UniqueFd fd;
    if (rc == 0) {
        fd.reset(chunk.fd);
        if (!fd.valid() || ::fcntl(fd.get(), F_SETFD, FD_CLOEXEC) < 0) {
            fd.reset();
            ops_->release(context_, chunk.id);
        }
    }
    lock.unlock();
    warnIfSlow(path_, "allocate()", took);
    if (rc != 0) return rc;
    if (!fd.valid()) {
        logf(LogLevel::Error, "allocator plugin returned an unusable fd");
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
    std::string text(256, '\0');
    std::array<std::chrono::steady_clock::duration, 2> took{};
    bool complete = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (size_t attempt = 0; attempt < took.size() && !complete; ++attempt) {
            const auto start = std::chrono::steady_clock::now();
            const size_t bytes = ops_->status(context_, text.data(), text.size());
            took[attempt] = std::chrono::steady_clock::now() - start;
            if (bytes < text.size()) {
                text.resize(bytes);
                complete = true;
            } else if (bytes >= text.max_size()) {
                break;
            } else {
                text.resize(bytes + 1);
            }
        }
    }
    for (const auto &call : took) warnIfSlow(path_, "status()", call);
    return complete ? text : "status_error=invalid_length\n";
}

uint64_t PluginChunkSource::maxChunks() {
    std::unique_lock<std::mutex> lock(mutex_);
    const auto start = std::chrono::steady_clock::now();
    const uint64_t chunks = ops_->max_chunks(context_);
    const auto took = std::chrono::steady_clock::now() - start;
    lock.unlock();
    warnIfSlow(path_, "max_chunks()", took);
    return chunks;
}

}  // namespace maru
