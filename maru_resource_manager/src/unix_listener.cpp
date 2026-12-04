#include "unix_listener.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

#include "log.h"

namespace maru {
namespace {

constexpr const char *kLockDirName = ".maru-socket-locks";

std::string fdPath(int fd) {
    return "/proc/self/fd/" + std::to_string(fd);
}

int makeAddress(const std::string &path, sockaddr_un &addr) {
    if (path.empty()) return -EINVAL;
    if (path.size() >= sizeof(addr.sun_path)) return -ENAMETOOLONG;
    addr.sun_family = AF_UNIX;
    std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
    return 0;
}

int compareEntry(int directory, const char *name, int entry) {
    struct stat current{}, owned{};
    if (::fstatat(directory, name, &current, AT_SYMLINK_NOFOLLOW) != 0)
        return errno == ENOENT ? 0 : -errno;
    if (::fstat(entry, &owned) != 0) return -errno;
    return current.st_dev == owned.st_dev && current.st_ino == owned.st_ino;
}

class SocketDirectoryLock {
public:
    SocketDirectoryLock() = default;
    SocketDirectoryLock(const SocketDirectoryLock &) = delete;
    SocketDirectoryLock &operator=(const SocketDirectoryLock &) = delete;
    ~SocketDirectoryLock() {
        if (fd_ >= 0) ::flock(fd_, LOCK_UN);
    }

    int acquire(int fd) {
        using namespace std::chrono_literals;
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        for (;;) {
            if (::flock(fd, LOCK_EX | LOCK_NB) == 0) {
                fd_ = fd;
                return 0;
            }
            const int error = errno;
            if (error != EWOULDBLOCK && error != EINTR) return -error;
            if (std::chrono::steady_clock::now() >= deadline) return -ETIMEDOUT;
            std::this_thread::sleep_for(10ms);
        }
    }

private:
    int fd_{-1};
};

int removeStaleSocket(int directory, const char *name) {
    UniqueFd entry(::openat(directory, name, O_PATH | O_NOFOLLOW | O_CLOEXEC));
    if (!entry.valid()) return errno == ENOENT ? 0 : -errno;
    struct stat st{};
    if (::fstat(entry.get(), &st) != 0) return -errno;
    if (!S_ISSOCK(st.st_mode)) return -EEXIST;
    if (st.st_uid != ::geteuid()) return -EACCES;

    UniqueFd probe(::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    if (!probe.valid()) return -errno;
    sockaddr_un addr{};
    const int rc = makeAddress(fdPath(entry.get()), addr);
    if (rc != 0) return rc;
    if (::connect(probe.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0)
        return -EADDRINUSE;
    if (errno == EAGAIN) return -EADDRINUSE;
    if (errno != ECONNREFUSED) return -errno;
    const int matches = compareEntry(directory, name, entry.get());
    if (matches <= 0) return matches == 0 ? -ESTALE : matches;
    return ::unlinkat(directory, name, 0) == 0 ? 0 : -errno;
}

struct StagedSocket {
    std::string directory;
    std::string socketPath;
    std::string lockPath;

    ~StagedSocket() {
        ::unlink(socketPath.c_str());
        ::rmdir(lockPath.c_str());
        ::rmdir(directory.c_str());
    }
};

int openLockDirectory(int directory, const StagedSocket &stage, UniqueFd &lock) {
    const int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
    lock.reset(::openat(directory, kLockDirName, flags));
    if (!lock.valid() && errno == ENOENT) {
        if (::mkdir(stage.lockPath.c_str(), S_IRWXU) != 0 ||
            ::chmod(stage.lockPath.c_str(), S_IRWXU) != 0)
            return -errno;
        if (::renameat2(AT_FDCWD, stage.lockPath.c_str(), directory, kLockDirName,
                        RENAME_NOREPLACE) != 0 && errno != EEXIST)
            return -errno;
        lock.reset(::openat(directory, kLockDirName, flags));
    }
    if (!lock.valid()) return -errno;
    struct stat st{};
    if (::fstat(lock.get(), &st) != 0) return -errno;
    if (st.st_uid != ::geteuid() || (st.st_mode & 0777) != S_IRWXU) return -EACCES;
    return 0;
}

}  // namespace

int UnixListener::start(const std::string &path, int backlog, int socketFlags,
                        std::optional<gid_t> group) {
    if (listener_.valid()) return -EALREADY;
    if (path.empty() || path.back() == '/') return -EINVAL;
    if (path.size() >= sizeof(sockaddr_un::sun_path)) return -ENAMETOOLONG;
    const size_t split = path.rfind('/');
    const std::string parent = split == std::string::npos ? "." : path.substr(0, split + 1);
    std::string name = path.substr(split == std::string::npos ? 0 : split + 1);
    if (name == "." || name == ".." || name == kLockDirName) return -EINVAL;
    std::string socketPath = path;

    UniqueFd directory(::open(parent.c_str(), O_PATH | O_DIRECTORY | O_CLOEXEC));
    if (!directory.valid()) return -errno;
    struct stat st{};
    if (::fstat(directory.get(), &st) != 0) return -errno;
    if ((st.st_uid != 0 && st.st_uid != ::geteuid()) || (st.st_mode & (S_IWGRP | S_IWOTH)))
        return -EACCES;

    const std::string parentFdPath = fdPath(directory.get());
    std::string stageDir = parentFdPath + "/.maru-socket-XXXXXX";
    if (!::mkdtemp(stageDir.data())) return -errno;
    const StagedSocket stage{stageDir, stageDir + "/socket", stageDir + "/lock"};
    if (::stat(stage.directory.c_str(), &st) != 0) return -errno;
    if ((st.st_mode & S_IRWXU) != S_IRWXU &&
        ::chmod(stage.directory.c_str(), S_IRWXU | (st.st_mode & S_ISGID)) != 0)
        return -errno;

    UniqueFd lockDirectory;
    int rc = openLockDirectory(directory.get(), stage, lockDirectory);
    if (rc != 0) return rc;
    rc = compareEntry(directory.get(), name.c_str(), lockDirectory.get());
    if (rc != 0) return rc > 0 ? -EINVAL : rc;

    sockaddr_un addr{};
    rc = makeAddress(stage.socketPath, addr);
    if (rc != 0) return rc;
    UniqueFd listener(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | socketFlags, 0));
    if (!listener.valid()) return -errno;
    // INTENTIONAL: Linux copies the socket inode's permission bits at bind.
    if (::fchmod(listener.get(), 0600) != 0) return -errno;
    if (::bind(listener.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        return -errno;
    UniqueFd entry(::open(stage.socketPath.c_str(), O_PATH | O_NOFOLLOW | O_CLOEXEC));
    if (!entry.valid()) return -errno;
    if (::fstat(entry.get(), &st) != 0) return -errno;
    if (!S_ISSOCK(st.st_mode) || st.st_uid != ::geteuid()) return -EACCES;
    if (group && ::fchownat(entry.get(), "", static_cast<uid_t>(-1), *group, AT_EMPTY_PATH) != 0)
        return -errno;
    if (::chmod(fdPath(entry.get()).c_str(), group ? 0660 : 0600) != 0 ||
        ::listen(listener.get(), backlog) != 0)
        return -errno;

    SocketDirectoryLock lock;
    rc = lock.acquire(lockDirectory.get());
    if (rc != 0) return rc;
    rc = removeStaleSocket(directory.get(), name.c_str());
    if (rc != 0) return rc;
    if (::renameat2(AT_FDCWD, stage.socketPath.c_str(), directory.get(), name.c_str(),
                    RENAME_NOREPLACE) != 0)
        return -errno;
    directory_ = std::move(directory);
    lockDirectory_ = std::move(lockDirectory);
    listener_ = std::move(listener);
    socketEntry_ = std::move(entry);
    name_ = std::move(name);
    path_ = std::move(socketPath);
    return 0;
}

void UnixListener::stop() {
    if (socketEntry_.valid()) {
        SocketDirectoryLock lock;
        int rc = lock.acquire(lockDirectory_.get());
        if (rc == 0) {
            rc = compareEntry(directory_.get(), name_.c_str(), socketEntry_.get());
            if (rc == 1 && ::unlinkat(directory_.get(), name_.c_str(), 0) != 0 && errno != ENOENT)
                rc = -errno;
        }
        if (rc < 0) {
            logf(LogLevel::Warn, "cannot remove Unix socket %s: %s", path_.c_str(),
                 std::strerror(-rc));
        }
    }
    listener_.reset();
    socketEntry_.reset();
    lockDirectory_.reset();
    directory_.reset();
}

}  // namespace maru
