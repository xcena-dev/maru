#pragma once

#include <atomic>
#include <functional>
#include <string>
#include <thread>

#include "unique_fd.h"

namespace maru {

class PoolManager;

/// Local endpoint for maru-rm-ctl: <stateDir>/admin.sock, mode 0600, one
/// request line per connection. Kept off the TCP port, which has no
/// authentication and may listen on every interface.
class AdminServer {
public:
    explicit AdminServer(std::string socketPath);
    ~AdminServer();

    AdminServer(const AdminServer &) = delete;
    AdminServer &operator=(const AdminServer &) = delete;

    int bindSocket();
    int start(PoolManager &pm);
    void stop();

    /// Run one request line and return the reply ("OK" or "ERR <errno> ...").
    /// Long commands (wipe) stop early once `cancelled` returns true.
    static std::string handleLine(PoolManager &pm, const std::string &line,
                                  const std::function<bool()> &cancelled = {});

private:
    void loop(PoolManager &pm);
    void serve(PoolManager &pm, int fd);

    std::string path_;
    UniqueFd listenFd_;
    int stopPipe_[2]{-1, -1};
    std::thread thread_;
    std::atomic<bool> stopping_{false};
};

} // namespace maru
