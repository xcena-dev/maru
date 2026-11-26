#include "unix_listener.h"

#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "unique_fd.h"

namespace maru {

int listenUnix(const std::string &path, mode_t mode, int backlog, int &outFd) {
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
    const bool ownerOnly = (mode & 077) == 0;
    // INTENTIONAL: umask is per process; an owner-only socket is bound before other threads start.
    const mode_t previous = ownerOnly ? ::umask(0177) : 0;
    int rc = ::bind(fd.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0 ? 0 : -errno;
    if (ownerOnly) ::umask(previous);
    if (rc != 0) return rc;
    if ((!ownerOnly && ::chmod(path.c_str(), mode) != 0) || ::listen(fd.get(), backlog) != 0) {
        rc = -errno;
        ::unlink(path.c_str());
        return rc;
    }
    outFd = fd.release();
    return 0;
}

}  // namespace maru
