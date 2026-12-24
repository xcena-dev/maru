// Linked only into maru_rm_process_test_daemon. Run production main/TCP code
// with private file-backed DAX devices (fake_dax_fs.cpp) and a kernel-selected
// loopback port. This executable is never installed and refuses to start
// without its fixture.
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "checkpoint_fault.h"
#include "fake_dax_fs.h"
#include "resource_manager_main.h"

extern "C" int __real_bind(int, const struct sockaddr *, socklen_t);
extern "C" int __real_connect(int, const struct sockaddr *, socklen_t);
extern "C" int __real_setsockopt(int, int, int, const void *, socklen_t);

extern "C" int __wrap_main(int, char **) {
    const char *root = std::getenv("MARU_TEST_DAX_ROOT");
    if (!root || !std::filesystem::path(root).is_absolute() ||
        !std::filesystem::is_regular_file(std::string(root) + "/.rm-test-fixture")) {
        std::fprintf(stderr, "Refusing to start: private DAX test fixture required\n");
        return 2;
    }
    fakeRoot = std::filesystem::canonical(root).string();
    if (const char *fault = std::getenv("MARU_TEST_CHECKPOINT_FAILURE")) {
        std::istringstream fields(fault);
        std::string file, operation, extra;
        int error = 0;
        size_t bytes = 0;
        if (!(fields >> file >> operation >> error >> bytes) || (fields >> extra) ||
            (file != "pool_0.meta.tmp" && file != "pool_1.meta.tmp" &&
             file != "global.meta.tmp") ||
            (operation != "write" && operation != "fsync") ||
            (error != ENOSPC && error != EIO)) {
            std::fprintf(stderr, "Invalid checkpoint fault specification\n");
            return 2;
        }
        checkpoint_fault::arm(fakeRoot + "/state/" + file,
            operation == "write" ? checkpoint_fault::Operation::Write
                                 : checkpoint_fault::Operation::Fsync,
            error, bytes);
    }
    // Tests of the disconnect grace period shorten it; nothing else may.
    std::string grace = "300";
    if (const char *seconds = std::getenv("MARU_TEST_GRACE_PERIOD")) {
        grace = seconds;
        if (grace != "1") {
            std::fprintf(stderr, "Invalid grace period specification\n");
            return 2;
        }
    }
    // Do not accept caller-supplied state directories or listening addresses.
    std::string stateDir = fakeRoot + "/state";
    if (std::getenv("MARU_TEST_RELATIVE_STATE_DIR")) {
        if (::chdir(fakeRoot.c_str()) != 0) return 2;
        stateDir = "state";
    }
    std::vector<std::string> args{
        "maru_rm_process_test_daemon", "--state-dir", stateDir,
        "--host", "127.0.0.1", "--port", "1", "--num-workers", "2",
        "--grace-period", grace};
    if (const char *lease = std::getenv("MARU_TEST_NODE_LEASE")) {
        args.push_back("--node-lease");
        args.push_back(lease);
    }
    if (const char *holdGrace = std::getenv("MARU_TEST_HOLD_GRACE")) {
        args.push_back("--hold-grace");
        args.push_back(holdGrace);
    }
    if (const char *group = std::getenv("MARU_TEST_SOCKET_GROUP")) {
        args.push_back("--socket-group");
        args.push_back(group);
    }
    if (const char *name = std::getenv("MARU_TEST_SOCKET_NAME")) {
        const std::filesystem::path path(name);
        if (path.filename().empty() || (path.has_parent_path() && path.parent_path() != "state"))
            return 2;
        args.push_back("--socket");
        args.push_back(fakeRoot + "/" + name);
    }
    if (const char *name = std::getenv("MARU_TEST_ALLOCATOR_PLUGIN")) {
        args.push_back("--allocator-plugin");
        args.push_back(name);
    }
    if (const char *config = std::getenv("MARU_TEST_ALLOCATOR_PLUGIN_CONFIG")) {
        args.push_back("--allocator-plugin-config");
        args.push_back(config);
    }
    if (const char *argument = std::getenv("MARU_TEST_SOCKET_ARGUMENT")) {
        args.push_back("--socket");
        args.push_back(argument);
    }
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    const char *pluginDirectory = std::getenv("MARU_TEST_ALLOCATOR_PLUGIN_DIRECTORY");
    return maru::runResourceManager(
        static_cast<int>(args.size()), argv.data(), fakeRoot,
        pluginDirectory ? pluginDirectory : "lib/maru/allocator-plugins");
}

extern "C" int __wrap_bind(int fd, const struct sockaddr *address, socklen_t size) {
    if (!fakeRoot.empty() && address->sa_family == AF_UNIX) {
        const auto *path = reinterpret_cast<const sockaddr_un *>(address)->sun_path;
        std::error_code error;
        const auto resolved = std::filesystem::weakly_canonical(path, error);
        if (error || resolved.string().rfind(fakeRoot + "/", 0) != 0) {
            errno = EINVAL;
            return -1;
        }
        struct stat parent{};
        if (::stat(resolved.parent_path().c_str(), &parent) != 0 ||
            (parent.st_mode & S_IRWXU) != S_IRWXU) {
            std::fprintf(stderr, "Socket directory lacks owner permissions at bind: %s\n", path);
            errno = EACCES;
            return -1;
        }
        if (__real_bind(fd, address, size) != 0) return -1;
        struct stat st{};
        if (::lstat(path, &st) == 0 && !(st.st_mode & (S_IRWXG | S_IRWXO))) return 0;
        std::fprintf(stderr, "Socket was accessible beyond its owner at bind: %s\n", path);
        ::unlink(path);
        errno = EACCES;
        return -1;
    }
    if (fakeRoot.empty() || size != sizeof(sockaddr_in) ||
        address->sa_family != AF_INET) {
        errno = EINVAL;
        return -1;
    }
    auto addr = *reinterpret_cast<const sockaddr_in *>(address);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0; // No race-prone probe/close/rebind or production RM port.
    const int rc = __real_bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr));
    if (rc != 0) return rc;
    socklen_t boundSize = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &boundSize) != 0)
        return -1;
    std::ofstream portFile(fakeRoot + "/port");
    portFile << ntohs(addr.sin_port) << '\n';
    portFile.close();
    if (!portFile) { errno = EIO; return -1; }
    return 0;
}

extern "C" int __wrap_connect(int fd, const struct sockaddr *address, socklen_t size) {
    if (address->sa_family == AF_UNIX && std::getenv("MARU_TEST_DENY_SOCKET_PROBE")) {
        errno = EACCES;
        return -1;
    }
    return __real_connect(fd, address, size);
}

extern "C" int __wrap_setsockopt(int fd, int level, int name, const void *value, socklen_t size) {
    if (level == SOL_SOCKET && name == SO_RCVTIMEO && std::getenv("MARU_TEST_SMALL_SEND_BUFFER")) {
        const int bytes = 4096;
        if (__real_setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) != 0) return -1;
    }
    const char *divisor = std::getenv("MARU_TEST_SEND_TIMEOUT_DIVISOR");
    if (!divisor || level != SOL_SOCKET || name != SO_SNDTIMEO)
        return __real_setsockopt(fd, level, name, value, size);
    const auto *requested = static_cast<const timeval *>(value);
    const long micros = (requested->tv_sec * 1000000L + requested->tv_usec) / std::atol(divisor);
    const timeval shortened{micros / 1000000, micros % 1000000};
    return __real_setsockopt(fd, level, name, &shortened, sizeof(shortened));
}
