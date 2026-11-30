#include "unix_listener.h"

#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "unique_fd.h"

namespace maru {

int listenUnix(const std::string &path, mode_t mode, int backlog, int &outFd,
               std::optional<gid_t> group) {
    outFd = -1;
    sockaddr_un addr{};
    if (path.empty()) return -EINVAL;
    if (path.size() >= sizeof(addr.sun_path)) return -ENAMETOOLONG;
    addr.sun_family = AF_UNIX;
    std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
    struct stat st{};
    if (::lstat(path.c_str(), &st) == 0) {
        if (!S_ISSOCK(st.st_mode)) return -EEXIST;
        UniqueFd probe(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
        const bool live =
            probe.valid() &&
            ::connect(probe.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0;
        if (live) return -EADDRINUSE;
        ::unlink(path.c_str());
    }
    UniqueFd fd(::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
    if (!fd.valid()) return -errno;
    // INTENTIONAL: Linux creates the socket file with the socket inode's mode, so bind never
    // exposes it beyond its owner, whatever the umask.
    if (::fchmod(fd.get(), mode & S_IRWXU) != 0) return -errno;
    if (::bind(fd.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) return -errno;
    if ((group && ::lchown(path.c_str(), static_cast<uid_t>(-1), *group) != 0) ||
        ::chmod(path.c_str(), mode) != 0 || ::listen(fd.get(), backlog) != 0) {
        const int rc = -errno;
        ::unlink(path.c_str());
        return rc;
    }
    outFd = fd.release();
    return 0;
}

}  // namespace maru
