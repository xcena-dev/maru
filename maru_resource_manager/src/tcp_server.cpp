#include "tcp_server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <climits>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "ipc.h"
#include "ipc_serialize.h"
#include "log.h"
#include "util.h"

namespace maru {

static constexpr time_t kClientIoTimeoutSec = 30;
static constexpr auto kStopSendLimit = std::chrono::seconds(2);
static constexpr auto kStopPollInterval = std::chrono::milliseconds(100);

TcpServer::TcpServer(PoolManager &pm, const std::string &host, uint16_t port,
                     int numWorkers, int maxClients, std::string unixPath,
                     std::optional<gid_t> unixGroup)
    : pm_(pm), handler_(pm), host_(host), port_(port), numWorkers_(numWorkers),
      unixPath_(std::move(unixPath)), unixGroup_(unixGroup), maxClients_(maxClients) {}

TcpServer::~TcpServer() { stop(); }

int TcpServer::start() {
    int rc = initSecret(pm_.stateDir(), pm_.hasExistingAllocations());
    if (rc != 0) {
        logf(LogLevel::Error, "Failed to init secret: %d", rc);
        return rc;
    }

    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return -errno;
    }

    int enable = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port_);
    if (host_ == "0.0.0.0" || host_.empty()) {
        addr.sin_addr.s_addr = INADDR_ANY;
        logf(LogLevel::Warn,
             "Binding to 0.0.0.0 — server is accessible from ALL network "
             "interfaces. Auth tokens and device paths are sent in PLAINTEXT. "
             "Use 127.0.0.1 for local-only access or an encrypted tunnel "
             "(WireGuard, SSH) for multi-node deployments.");
    } else if (host_ != "127.0.0.1" && host_ != "localhost") {
        logf(LogLevel::Warn,
             "Binding to non-loopback address '%s' — traffic including auth "
             "tokens will be sent in PLAINTEXT. Use an encrypted tunnel for "
             "production multi-node deployments.",
             host_.c_str());
    }
    if (host_ != "0.0.0.0" && !host_.empty()) {
        if (::inet_pton(AF_INET, host_.c_str(), &addr.sin_addr) != 1) {
            ::close(fd);
            return -EINVAL;
        }
    }

    if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
        int err = -errno;
        ::close(fd);
        return err;
    }
    if (::listen(fd, 64) != 0) {
        int err = -errno;
        ::close(fd);
        return err;
    }

    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    // Create epoll instance for I/O multiplexing
    epollFd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epollFd_ < 0) {
        int err = -errno;
        ::close(fd);
        return err;
    }

    // Monitor listen socket (level-triggered, persistent — not ONESHOT)
    struct epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = fd;
    if (epoll_ctl(epollFd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
        int err = -errno;
        ::close(fd);
        ::close(epollFd_);
        epollFd_ = -1;
        return err;
    }

    if (!unixPath_.empty()) {
        int err = unixListener_.start(unixPath_, 64, SOCK_NONBLOCK, unixGroup_);
        if (err == 0) {
            struct epoll_event uev{};
            uev.events = EPOLLIN;
            uev.data.fd = unixListener_.fd();
            if (epoll_ctl(epollFd_, EPOLL_CTL_ADD, unixListener_.fd(), &uev) != 0) {
                err = -errno;
                unixListener_.stop();
            }
        }
        if (err != 0) {
            logf(LogLevel::Error, "cannot create socket %s: %s", unixPath_.c_str(),
                 std::strerror(-err));
            unixFailed_ = true;
            ::close(fd);
            ::close(epollFd_);
            epollFd_ = -1;
            return err;
        }
        logf(LogLevel::Info, "socket: %s (mode %s)", unixPath_.c_str(),
             unixGroup_ ? "0660" : "0600");
    }

    listenFd_ = fd;
    stop_ = false;

    // Start worker threads
    for (int i = 0; i < numWorkers_; ++i) {
        workers_.emplace_back(&TcpServer::workerLoop, this);
    }

    // Start event loop thread
    eventTh_ = std::thread(&TcpServer::eventLoop, this);

    logf(LogLevel::Debug, "TcpServer: %d worker threads started (epoll)", numWorkers_);
    return 0;
}

void TcpServer::stop() {
    {
        std::lock_guard<std::mutex> lk(queueMutex_);
        stop_ = true;
        runningWorkers_ = workers_.size();
    }

    // Wake up event loop by closing listen fd
    int fd = listenFd_.exchange(-1);
    if (fd >= 0) {
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
    }
    if (unixListener_.fd() >= 0) ::shutdown(unixListener_.fd(), SHUT_RDWR);
    if (eventTh_.joinable()) {
        eventTh_.join();
    }
    unixListener_.stop();

    {
        std::lock_guard<std::mutex> lk(fdSetMutex_);
        for (int clientFd : connectedFds_) {
            ::shutdown(clientFd, SHUT_RD);
        }
    }

    // Wake up all workers and join
    queueCv_.notify_all();
    waitForWorkers();
    for (auto &w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    workers_.clear();

    // Drain any remaining fds in the task queue (not yet picked up by workers)
    {
        std::lock_guard<std::mutex> lk(queueMutex_);
        while (!taskQueue_.empty()) {
            taskQueue_.pop();
            // fds are tracked in connectedFds_, closed below
        }
    }

    // Close all connected client fds
    {
        std::lock_guard<std::mutex> lk(fdSetMutex_);
        for (int fd : connectedFds_) {
            ::close(fd);
        }
        connectedFds_.clear();
    }
    {
        std::lock_guard<std::mutex> lk(fdClientMutex_);
        fdClientMap_.clear();
    }

    if (epollFd_ >= 0) {
        ::close(epollFd_);
        epollFd_ = -1;
    }
}

void TcpServer::waitForWorkers() {
    std::unordered_map<int, SteadyClock::time_point> blockedSince;
    std::unique_lock<std::mutex> lk(queueMutex_);
    while (!queueCv_.wait_for(lk, kStopPollInterval, [this] { return runningWorkers_ == 0; })) {
        lk.unlock();
        disconnectBlockedClients(blockedSince);
        lk.lock();
    }
}

void TcpServer::disconnectBlockedClients(
    std::unordered_map<int, SteadyClock::time_point> &blockedSince) {
    const auto now = SteadyClock::now();
    std::lock_guard<std::mutex> lk(fdSetMutex_);
    for (int fd : connectedFds_) {
        pollfd client{fd, POLLOUT, 0};
        const bool blocked = ::poll(&client, 1, 0) == 0;
        if (!blocked) {
            blockedSince.erase(fd);
        } else if (now - blockedSince.try_emplace(fd, now).first->second >= kStopSendLimit) {
            logf(LogLevel::Warn, "fd=%d does not read its replies; disconnected to stop", fd);
            ::shutdown(fd, SHUT_RDWR);
        }
    }
}

/// Parse client_id string from payload after fixed-size request struct.
/// Sets outEnd to the byte offset after client_id (for subsequent fields).
static std::string parseClientId(const std::vector<uint8_t> &payload,
                                  size_t fixedSize, size_t &outEnd) {
    outEnd = fixedSize;
    if (payload.size() <= fixedSize + 2) {
        return "";
    }
    uint16_t idLen = 0;
    std::memcpy(&idLen, payload.data() + fixedSize, sizeof(idLen));
    if (idLen == 0 || fixedSize + 2 + idLen > payload.size()) {
        return "";
    }
    // Reject oversized client_id that would be truncated in Allocation::clientId
    if (idLen >= kMaxClientIdLen) {
        return "";
    }
    const auto *start = payload.data() + fixedSize + 2;
    // Reject embedded null bytes — they cause mismatch between std::string
    // keys and null-terminated char[] stored in Allocation
    if (std::memchr(start, '\0', idLen) != nullptr) {
        return "";
    }
    outEnd = fixedSize + 2 + idLen;
    return std::string(reinterpret_cast<const char *>(start), idLen);
}

/// Parse request_id (uint64) from payload at the given offset.
static uint64_t parseRequestId(const std::vector<uint8_t> &payload,
                                size_t offset) {
    if (offset + sizeof(uint64_t) > payload.size()) {
        return 0;
    }
    uint64_t requestId = 0;
    std::memcpy(&requestId, payload.data() + offset, sizeof(requestId));
    return requestId;
}

/// Extract the holder and instance bytes that follow a hold request's fixed
/// part. False if they run past the payload. Their content is judged by
/// PoolManager (-EINVAL), which keeps the connection.
static bool parseHoldNames(const std::vector<uint8_t> &payload, size_t fixedSize,
                           uint32_t holderLen, uint32_t instanceLen,
                           std::string &holder, std::string &instance, size_t &outEnd) {
    const uint64_t end = static_cast<uint64_t>(fixedSize) + holderLen + instanceLen;
    if (end > payload.size()) {
        return false;
    }
    const auto *base = reinterpret_cast<const char *>(payload.data()) + fixedSize;
    holder.assign(base, holderLen);
    instance.assign(base + holderLen, instanceLen);
    outEnd = static_cast<size_t>(end);
    return true;
}

// =============================================================================
// Event loop — epoll-based I/O multiplexing for listen + idle connections
// =============================================================================

void TcpServer::eventLoop() {
    constexpr int kMaxEvents = 64;
    struct epoll_event events[kMaxEvents];

    while (!stop_) {
        int n = epoll_wait(epollFd_, events, kMaxEvents, 500 /* ms timeout */);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;  // epollFd_ closed or fatal error
        }

        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;

            const bool unixSocket = fd == unixListener_.fd();
            if (fd == listenFd_.load() || unixSocket) {
                while (!stop_) {
                    int cfd = ::accept4(fd, nullptr, nullptr, SOCK_CLOEXEC);
                    if (cfd < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        if (errno == EINTR) continue;
                        break;
                    }

                    if (!unixSocket) {
                        int flag = 1;
                        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &flag,
                                   sizeof(flag));

                        setsockopt(cfd, SOL_SOCKET, SO_KEEPALIVE, &flag, sizeof(flag));
                        int idle = 10;
                        setsockopt(cfd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
                        int interval = 5;
                        setsockopt(cfd, IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof(interval));
                        int probeCount = 3;
                        setsockopt(cfd, IPPROTO_TCP, TCP_KEEPCNT, &probeCount, sizeof(probeCount));
                    }

                    const timeval ioTimeout{kClientIoTimeoutSec, 0};
                    setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &ioTimeout, sizeof(ioTimeout));
                    setsockopt(cfd, SOL_SOCKET, SO_SNDTIMEO, &ioTimeout, sizeof(ioTimeout));

                    if (activeClients_.load() >= maxClients_) {
                        logf(LogLevel::Warn,
                             "TcpServer: max clients reached (%d), rejecting",
                             maxClients_);
                        ::close(cfd);
                        continue;
                    }

                    activeClients_.fetch_add(1);
                    logf(LogLevel::Debug, "[CONN] new client fd=%d (active=%d)",
                         cfd, activeClients_.load());
                    {
                        std::lock_guard<std::mutex> lk(fdSetMutex_);
                        connectedFds_.insert(cfd);
                    }

                    // Add to epoll with ONESHOT: fires once, then auto-disarms
                    // until re-armed by the worker after handling a request.
                    struct epoll_event cev{};
                    cev.events = EPOLLIN | EPOLLONESHOT;
                    cev.data.fd = cfd;
                    if (epoll_ctl(epollFd_, EPOLL_CTL_ADD, cfd, &cev) != 0) {
                        removeClient(cfd);
                    }
                }
            } else {
                // Client fd has data ready — dispatch to worker pool.
                // EPOLLONESHOT auto-disarms the fd so no duplicate dispatches.
                {
                    std::lock_guard<std::mutex> lk(queueMutex_);
                    taskQueue_.push(fd);
                }
                queueCv_.notify_one();
            }
        }
    }
}

// =============================================================================
// Worker loop — handles one request per dispatch, then returns fd to epoll
// =============================================================================

void TcpServer::workerLoop() {
    while (true) {
        int cfd = -1;
        {
            std::unique_lock<std::mutex> lk(queueMutex_);
            queueCv_.wait(lk, [this] {
                return stop_ || !taskQueue_.empty();
            });
            if (stop_) {
                if (--runningWorkers_ == 0) queueCv_.notify_all();
                return;
            }
            cfd = taskQueue_.front();
            taskQueue_.pop();
        }

        if (handleOneRequest(cfd)) {
            // Request handled — return fd to epoll for next request
            struct epoll_event ev{};
            ev.events = EPOLLIN | EPOLLONESHOT;
            ev.data.fd = cfd;
            if (epoll_ctl(epollFd_, EPOLL_CTL_MOD, cfd, &ev) != 0) {
                removeClient(cfd);
            }
        } else {
            // EOF or error — close connection
            removeClient(cfd);
        }
    }
}

void TcpServer::removeClient(int fd) {
    // Guard against double-close: only proceed if fd was in connectedFds_.
    // This prevents closing an fd that was already removed (and potentially
    // reassigned to a new connection by the kernel).
    bool removed = false;
    {
        std::lock_guard<std::mutex> lk(fdSetMutex_);
        removed = connectedFds_.erase(fd) > 0;
    }
    if (!removed) {
        return;
    }

    // Notify PoolManager of client disconnect before closing
    {
        std::lock_guard<std::mutex> lk(fdClientMutex_);
        auto it = fdClientMap_.find(fd);
        if (it != fdClientMap_.end()) {
            pm_.clientDisconnected(it->second);
            fdClientMap_.erase(it);
        }
    }

    epoll_ctl(epollFd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    int remaining = activeClients_.fetch_sub(1) - 1;
    logf(LogLevel::Debug, "[CONN] client disconnected fd=%d (active=%d)",
         fd, remaining);
}

bool TcpServer::trackClientId(int fd, const std::string &clientId) {
    if (clientId.empty()) return false;
    std::lock_guard<std::mutex> lk(fdClientMutex_);
    auto [it, inserted] = fdClientMap_.emplace(fd, clientId);
    if (inserted) {
        // First request on this connection — count it for the client and
        // cancel any pending grace period
        pm_.clientConnected(clientId);
        return true;
    }
    // Connection already has a pinned client_id — reject if different
    if (it->second != clientId) {
        logf(LogLevel::Warn,
             "fd=%d client_id mismatch: pinned='%s', received='%s' — rejected",
             fd, it->second.c_str(), clientId.c_str());
        return false;
    }
    return true;
}

// =============================================================================
// Idempotency cache — prevents duplicate alloc/free on client retry
// =============================================================================

// "<type>:<request_id>:<len>:<client_id>[:<len>:<node_id>:<len>:<epoch>]".
// A process restarted with the same hostname:pid may reuse request ids, so a
// node request is also keyed by its run: a new run's request is never
// answered with an earlier run's reply. The lengths keep the key unambiguous.
std::string TcpServer::cacheKey(MsgType type, const std::string &clientId,
                                uint64_t requestId, const std::string &nodeId,
                                const std::string &epoch) {
    auto field = [](const std::string &s) { return std::to_string(s.size()) + ":" + s; };
    std::string key = std::to_string(static_cast<uint16_t>(type)) + ":" +
                      std::to_string(requestId) + ":" + field(clientId);
    if (!nodeId.empty() || !epoch.empty()) key += ":" + field(nodeId) + ":" + field(epoch);
    return key;
}

bool TcpServer::cacheFind(const std::string &key, uint64_t requestId, CachedResponse &out) {
    if (requestId == 0) return false;
    std::lock_guard<std::mutex> lk(cacheMutex_);
    auto it = idempotencyCache_.find(key);
    if (it == idempotencyCache_.end()) return false;
    auto age = std::chrono::duration_cast<std::chrono::seconds>(
        SteadyClock::now() - it->second.insertedAt).count();
    if (age >= kCacheTtlSec) {
        idempotencyCache_.erase(it);
        return false;
    }
    out = it->second;
    return true;
}

static bool passesFds(int fd) {
    int domain = AF_UNSPEC;
    socklen_t size = sizeof(domain);
    return ::getsockopt(fd, SOL_SOCKET, SO_DOMAIN, &domain, &size) == 0 && domain == AF_UNIX;
}

bool TcpServer::cachedClaimSucceeded(const std::string &key, uint64_t requestId) {
    if (requestId == 0) return false;
    std::lock_guard<std::mutex> lk(cacheMutex_);
    auto it = idempotencyCache_.find(key);
    if (it == idempotencyCache_.end() ||
        std::chrono::duration_cast<std::chrono::seconds>(
            SteadyClock::now() - it->second.insertedAt).count() >= kCacheTtlSec)
        return false;
    const auto &payload = it->second.payload;
    if (it->second.type != static_cast<uint16_t>(MsgType::NODE_CLAIM_RESP) ||
        payload.size() < sizeof(NodeClaimResp))
        return false;
    NodeClaimResp resp{};
    std::memcpy(&resp, payload.data(), sizeof(resp));
    return resp.status == 0;
}

void TcpServer::cacheEvictExpired() {
    // Evict expired entries from the front (oldest first).
    // Caller must hold cacheMutex_.
    auto now = SteadyClock::now();
    while (!cacheOrder_.empty()) {
        auto it = idempotencyCache_.find(cacheOrder_.front());
        if (it == idempotencyCache_.end()) {
            cacheOrder_.pop_front();
            continue;
        }
        auto age = std::chrono::duration_cast<std::chrono::seconds>(
            now - it->second.insertedAt).count();
        if (age < kCacheTtlSec) break;  // rest are newer
        idempotencyCache_.erase(it);
        cacheOrder_.pop_front();
    }
}

void TcpServer::cacheInsert(const std::string &key, uint64_t requestId, uint16_t type,
                            const void *payload, size_t payloadSize, bool hasFd) {
    if (requestId == 0) return;
    std::lock_guard<std::mutex> lk(cacheMutex_);
    cacheEvictExpired();
    while (cacheOrder_.size() >= kMaxCacheEntries) {
        idempotencyCache_.erase(cacheOrder_.front());
        cacheOrder_.pop_front();
    }
    auto [it, inserted] = idempotencyCache_.emplace(key, CachedResponse{});
    it->second.type = type;
    it->second.payload.assign(static_cast<const uint8_t *>(payload),
                               static_cast<const uint8_t *>(payload) + payloadSize);
    it->second.insertedAt = SteadyClock::now();
    it->second.hasFd = hasFd;
    if (inserted) {
        cacheOrder_.push_back(key);
    }
}

std::vector<uint8_t> TcpServer::nodeAllocResponse(const NodeAllocReq &req,
                                                const std::string &nodeId,
                                                const std::string &epoch,
                                                const std::string &daxPath,
                                                const std::string &key, uint64_t requestId) {
    return sharedAllocResponse(key, requestId, MsgType::NODE_ALLOC_RESP,
        [&] { return handler_.handleNodeAlloc(req, nodeId, epoch, daxPath); },
        [&] { return handler_.nodeRunStatus(nodeId, epoch); });
}

std::vector<uint8_t> TcpServer::sharedAllocResponse(const std::string &key, uint64_t requestId,
                                                   MsgType replyType,
                                                   const std::function<AllocResult()> &run,
                                                   const std::function<int()> &runStatus) {
    auto allocate = [&] {
        const auto result = run();
        auto response = serializeAllocResp(result.resp, result.devicePath, result.deviceUuid);
        if (result.resp.status != -EAGAIN) {
            cacheInsert(key, requestId, static_cast<uint16_t>(replyType),
                        response.data(), response.size());
        }
        return response;
    };
    if (requestId == 0) return allocate();

    std::shared_ptr<PendingAlloc> pending;
    bool first;
    {
        std::lock_guard<std::mutex> lock(allocMutex_);
        auto [entry, inserted] = pendingAllocs_.try_emplace(key);
        if (inserted) entry->second = std::make_shared<PendingAlloc>();
        pending = entry->second;
        first = inserted;
    }
    if (!first) {
        int retryStatus = runStatus();
        if (retryStatus == 0) {
            const auto &response = pending->reply.get();
            retryStatus = runStatus();
            if (retryStatus == 0) return response;
        }
        AllocResp refusal{};
        refusal.status = retryStatus == -EINVAL ? -EINVAL : -ESTALE;
        return serializeAllocResp(refusal, "", "");
    }

    CachedResponse cached;
    const bool replay = cacheFind(key, requestId, cached) && runStatus() == 0;
    auto response = replay ? std::move(cached.payload) : allocate();
    {
        std::lock_guard<std::mutex> lock(allocMutex_);
        pending->result.set_value(response);
        pendingAllocs_.erase(key);
    }
    return response;
}

// =============================================================================
// Request handling — processes a single request on the connection
// =============================================================================

bool TcpServer::handleOneRequest(int clientFd) {
    MsgHeader hdr{};
    int rc = readFull(clientFd, &hdr, sizeof(hdr));
    if (rc != 0) {
        return false;  // EOF or read error — close connection
    }

    if (hdr.magic != kMagic || hdr.version != kVersion) {
        sendError(clientFd, -EPROTO, "bad header");
        return false;
    }

    constexpr uint32_t maxPayloadLen = 8 * 1024;
    if (hdr.payloadLen > maxPayloadLen) {
        sendError(clientFd, -EMSGSIZE, "payload too large");
        return false;
    }

    std::vector<uint8_t> payload(hdr.payloadLen);
    if (hdr.payloadLen > 0) {
        rc = readFull(clientFd, payload.data(), hdr.payloadLen);
        if (rc != 0) {
            return false;
        }
    }

    MsgType type = static_cast<MsgType>(hdr.type);

    if (type == MsgType::ALLOC_REQ) {
        if (payload.size() < sizeof(AllocReq)) {
            sendError(clientFd, -EPROTO, "bad alloc req");
            return false;
        }
        AllocReq req{};
        std::memcpy(&req, payload.data(), sizeof(req));

        std::string daxPath;
        size_t daxPathEnd = sizeof(AllocReq);
        if (req.daxPathLen > 0) {
            if (req.daxPathLen > PATH_MAX) {
                sendError(clientFd, -EPROTO, "bad alloc req: pool path too long");
                return false;
            }
            if (daxPathEnd + req.daxPathLen > payload.size()) {
                sendError(clientFd, -EPROTO, "bad alloc req: pool path truncated");
                return false;
            }
            daxPath.assign(
                reinterpret_cast<const char*>(payload.data()) + daxPathEnd,
                req.daxPathLen);
            if (std::memchr(payload.data() + daxPathEnd, '\0', req.daxPathLen) != nullptr) {
                sendError(clientFd, -EPROTO, "bad alloc req: pool path contains null byte");
                return false;
            }
        }
        daxPathEnd += req.daxPathLen;

        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, daxPathEnd, cidEnd);
        if (cid.empty()) {
            return sendError(clientFd, -EINVAL, "missing client_id") == 0;
        }
        if (!trackClientId(clientFd, cid)) {
            sendError(clientFd, -EPERM, "client_id mismatch on connection");
            return false;  // close connection
        }
        uint64_t requestId = parseRequestId(payload, cidEnd);

        const bool fdRequired = req.reserved == kFdRequired;
        int status = 0;
        if (req.reserved != 0 && !fdRequired)
            status = -EINVAL;
        else if (fdRequired != pm_.usesChunks() || (fdRequired && !passesFds(clientFd)))
            status = -EOPNOTSUPP;
        else if (fdRequired && !daxPath.empty())
            status = -EINVAL;
        if (status != 0) {
            AllocResp refused{};
            refused.status = status;
            const auto reply = serializeAllocResp(refused, "");
            return sendResp(clientFd, MsgType::ALLOC_RESP, reply.data(), reply.size()) == 0;
        }
        const std::string key = cacheKey(type, cid, requestId);
        if (fdRequired) {
            const auto response = sharedAllocResponse(key, requestId, MsgType::ALLOC_RESP,
                [&] { return handler_.handleAlloc(req, {cid, daxPath}); },
                [] { return 0; });
            return sendResp(clientFd, MsgType::ALLOC_RESP, response.data(), response.size()) == 0;
        }
        CachedResponse cached;
        if (cacheFind(key, requestId, cached)) {
            return sendResp(clientFd, static_cast<MsgType>(cached.type), cached.payload.data(),
                            cached.payload.size()) == 0;
        }

        RequestContext ctx{cid, daxPath};
        auto result = handler_.handleAlloc(req, ctx);

        auto respPayload = serializeAllocResp(result.resp, result.devicePath, result.deviceUuid);
        cacheInsert(key, requestId, static_cast<uint16_t>(MsgType::ALLOC_RESP),
                    respPayload.data(), respPayload.size());
        if (sendResp(clientFd, MsgType::ALLOC_RESP,
                     respPayload.data(), respPayload.size()) != 0) {
            return false;
        }
    } else if (type == MsgType::FREE_REQ) {
        if (payload.size() < sizeof(FreeReq)) {
            sendError(clientFd, -EPROTO, "bad free req");
            return false;
        }
        FreeReq req{};
        std::memcpy(&req, payload.data(), sizeof(req));

        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, sizeof(FreeReq), cidEnd);
        if (cid.empty()) {
            return sendError(clientFd, -EINVAL, "missing client_id") == 0;
        }
        if (!trackClientId(clientFd, cid)) {
            sendError(clientFd, -EPERM, "client_id mismatch on connection");
            return false;  // close connection
        }
        uint64_t requestId = parseRequestId(payload, cidEnd);

        // Check idempotency cache
        const std::string key = cacheKey(type, cid, requestId);
        CachedResponse cached;
        if (cacheFind(key, requestId, cached)) {
            return sendResp(clientFd, static_cast<MsgType>(cached.type), cached.payload.data(),
                            cached.payload.size()) == 0;
        }

        RequestContext ctx{cid, {}};
        auto result = handler_.handleFree(req, ctx);
        if (result.resp.status == -EACCES) {
            return sendError(clientFd, -EACCES, "invalid authToken") == 0;
        }
        cacheInsert(key, requestId, static_cast<uint16_t>(MsgType::FREE_RESP),
                    &result.resp, sizeof(result.resp));
        if (sendResp(clientFd, MsgType::FREE_RESP,
                     &result.resp, sizeof(result.resp)) != 0) {
            return false;
        }
    } else if (type == MsgType::STATS_REQ) {
        if (!payload.empty()) {
            uint32_t options = 0;
            if (payload.size() == sizeof(options))
                std::memcpy(&options, payload.data(), sizeof(options));
            if (options != kStatsIncludeAccessType)
                return sendError(clientFd, -EINVAL, "invalid stats options") == 0;
        }
        auto result = handler_.handleStats(!payload.empty());
        if (sendResp(clientFd, MsgType::STATS_RESP,
                     result.payload.data(), result.payload.size()) != 0) {
            return false;
        }
    } else if (type == MsgType::GET_ACCESS_REQ) {
        if (payload.size() < sizeof(GetAccessReq)) {
            sendError(clientFd, -EPROTO, "bad get_access req");
            return false;
        }
        GetAccessReq req{};
        std::memcpy(&req, payload.data(), sizeof(req));

        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, sizeof(GetAccessReq), cidEnd);
        if (!cid.empty()) {
            if (!trackClientId(clientFd, cid)) {
                sendError(clientFd, -EPERM, "client_id mismatch on connection");
                return false;
            }
        }

        RequestContext ctx{cid, {}};
        auto result = handler_.handleGetAccess(req, ctx);
        if (result.status == -EACCES) {
            return sendError(clientFd, -EACCES, "invalid auth token") == 0;
        }

        auto respPayload = serializeGetAccessResp(
            result.status, result.devicePath, result.offset, result.length,
            result.deviceUuid);
        if (sendResp(clientFd, MsgType::GET_ACCESS_RESP,
                     respPayload.data(), respPayload.size()) != 0) {
            return false;
        }
    } else if (type == MsgType::HOLD_REQ || type == MsgType::UNHOLD_REQ ||
               type == MsgType::RESET_HOLDS_REQ) {
        // Holder and instance follow the fixed part; client_id is optional,
        // as for GET_ACCESS. Holds are idempotent, so no response is cached.
        // RESET_HOLDS carries no handle: the RM trusts its network for it, as
        // for ALLOC.
        size_t fixedSize = sizeof(ResetHoldsReq);
        uint32_t holderLen = 0, instanceLen = 0;
        HoldReq hold{};
        UnholdReq unhold{};
        if (type == MsgType::HOLD_REQ) {
            fixedSize = sizeof(HoldReq);
        } else if (type == MsgType::UNHOLD_REQ) {
            fixedSize = sizeof(UnholdReq);
        }
        if (payload.size() < fixedSize) {
            sendError(clientFd, -EPROTO, "bad hold req");
            return false;
        }
        if (type == MsgType::HOLD_REQ) {
            std::memcpy(&hold, payload.data(), sizeof(hold));
            holderLen = hold.holderLen;
            instanceLen = hold.instanceLen;
        } else if (type == MsgType::UNHOLD_REQ) {
            std::memcpy(&unhold, payload.data(), sizeof(unhold));
            holderLen = unhold.holderLen;
            instanceLen = unhold.instanceLen;
        } else {
            ResetHoldsReq reset{};
            std::memcpy(&reset, payload.data(), sizeof(reset));
            holderLen = reset.holderLen;
            instanceLen = reset.instanceLen;
        }
        std::string holder, instance;
        size_t namesEnd = 0;
        if (!parseHoldNames(payload, fixedSize, holderLen, instanceLen, holder, instance,
                            namesEnd)) {
            sendError(clientFd, -EPROTO, "bad hold req: holder or instance truncated");
            return false;
        }

        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, namesEnd, cidEnd);
        if (!cid.empty() && !trackClientId(clientFd, cid)) {
            sendError(clientFd, -EPERM, "client_id mismatch on connection");
            return false;
        }

        if (type == MsgType::HOLD_REQ) {
            auto result = handler_.handleHold(hold, holder, instance);
            if (result.status == -EACCES) {
                return sendError(clientFd, -EACCES, "invalid auth token") == 0;
            }
            auto respPayload = serializeGetAccessResp(
                result.status, result.devicePath, result.offset, result.length,
                result.deviceUuid);
            if (sendResp(clientFd, MsgType::HOLD_RESP,
                         respPayload.data(), respPayload.size()) != 0) {
                return false;
            }
        } else if (type == MsgType::UNHOLD_REQ) {
            auto resp = handler_.handleUnhold(unhold, holder, instance);
            if (resp.status == -EACCES) {
                return sendError(clientFd, -EACCES, "invalid auth token") == 0;
            }
            if (sendResp(clientFd, MsgType::UNHOLD_RESP, &resp, sizeof(resp)) != 0) {
                return false;
            }
        } else {
            auto resp = handler_.handleResetHolds(holder, instance);
            if (sendResp(clientFd, MsgType::RESET_HOLDS_RESP, &resp, sizeof(resp)) != 0) {
                return false;
            }
        }
    } else if (type == MsgType::MAP_HOLD_REQ) {
        MapHoldReq req{};
        if (payload.size() < sizeof(req)) {
            sendError(clientFd, -EPROTO, "bad map hold req");
            return false;
        }
        std::memcpy(&req, payload.data(), sizeof(req));
        std::string holder, bootId;
        size_t namesEnd = 0;
        if (!parseHoldNames(payload, sizeof(req), req.holderLen, req.bootIdLen, holder, bootId,
                            namesEnd)) {
            sendError(clientFd, -EPROTO, "bad map hold req: holder or boot ID truncated");
            return false;
        }
        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, namesEnd, cidEnd);
        if (cid.empty()) {
            return sendError(clientFd, -EINVAL, "missing client_id") == 0;
        }
        if (!trackClientId(clientFd, cid)) {
            sendError(clientFd, -EPERM, "client_id mismatch on connection");
            return false;
        }
        auto result = handler_.handleMapHold(req, holder, bootId, cid,
                                             req.reserved == kFdRequired && passesFds(clientFd));
        if (result.status == -EACCES) {
            return sendError(clientFd, -EACCES, "invalid auth token") == 0;
        }
        auto respPayload = serializeGetAccessResp(
            result.status, result.devicePath, result.offset, result.length,
            result.deviceUuid);
        if (result.fd.valid())
            return sendRespWithFd(clientFd, MsgType::MAP_HOLD_RESP, respPayload.data(),
                                  respPayload.size(), result.fd.get()) == 0;
        return sendResp(clientFd, MsgType::MAP_HOLD_RESP,
                        respPayload.data(), respPayload.size()) == 0;
    } else if (type == MsgType::NODE_CLAIM_REQ || type == MsgType::NODE_ALLOC_REQ ||
               type == MsgType::NODE_FREE_REQ || type == MsgType::NODE_RENEW_REQ ||
               type == MsgType::NODE_RELEASE_REQ || type == MsgType::NODE_HOLD_REQ ||
               type == MsgType::NODE_HOLDS_REQ) {
        size_t fixedSize = sizeof(NodeReq);
        if (type == MsgType::NODE_ALLOC_REQ) {
            fixedSize = sizeof(NodeAllocReq);
        } else if (type == MsgType::NODE_FREE_REQ) {
            fixedSize = sizeof(NodeFreeReq);
        } else if (type == MsgType::NODE_HOLD_REQ) {
            fixedSize = sizeof(NodeHoldReq);
        }
        if (payload.size() < fixedSize) {
            sendError(clientFd, -EPROTO, "bad node req");
            return false;
        }
        NodeReq nodeReq{};
        NodeAllocReq allocReq{};
        NodeFreeReq freeReq{};
        NodeHoldReq holdReq{};
        uint32_t nodeIdLen = 0, epochLen = 0;
        if (type == MsgType::NODE_HOLD_REQ) {
            std::memcpy(&holdReq, payload.data(), sizeof(holdReq));
            nodeIdLen = holdReq.nodeIdLen;
            epochLen = holdReq.epochLen;
        } else if (type == MsgType::NODE_ALLOC_REQ) {
            std::memcpy(&allocReq, payload.data(), sizeof(allocReq));
            nodeIdLen = allocReq.nodeIdLen;
            epochLen = allocReq.epochLen;
        } else if (type == MsgType::NODE_FREE_REQ) {
            std::memcpy(&freeReq, payload.data(), sizeof(freeReq));
            nodeIdLen = freeReq.nodeIdLen;
            epochLen = freeReq.epochLen;
        } else {
            std::memcpy(&nodeReq, payload.data(), sizeof(nodeReq));
            nodeIdLen = nodeReq.nodeIdLen;
            epochLen = nodeReq.epochLen;
        }
        std::string nodeId, epoch;
        size_t namesEnd = 0;
        if (!parseHoldNames(payload, fixedSize, nodeIdLen, epochLen, nodeId, epoch, namesEnd)) {
            sendError(clientFd, -EPROTO, "bad node req: node ID or epoch truncated");
            return false;
        }
        std::string holder, bootId;
        if (type == MsgType::NODE_HOLD_REQ &&
            !parseHoldNames(payload, namesEnd, holdReq.holderLen, holdReq.bootIdLen, holder,
                            bootId, namesEnd)) {
            sendError(clientFd, -EPROTO, "bad node hold req: holder or boot ID truncated");
            return false;
        }
        std::string daxPath;
        if (type == MsgType::NODE_ALLOC_REQ && allocReq.daxPathLen > 0) {
            if (allocReq.daxPathLen > PATH_MAX || namesEnd + allocReq.daxPathLen > payload.size() ||
                std::memchr(payload.data() + namesEnd, '\0', allocReq.daxPathLen) != nullptr) {
                sendError(clientFd, -EPROTO, "bad node alloc req: pool path");
                return false;
            }
            daxPath.assign(reinterpret_cast<const char *>(payload.data()) + namesEnd,
                           allocReq.daxPathLen);
            namesEnd += allocReq.daxPathLen;
        }

        size_t cidEnd = 0;
        std::string cid = parseClientId(payload, namesEnd, cidEnd);
        if (cid.empty()) {
            return sendError(clientFd, -EINVAL, "missing client_id") == 0;
        }
        if (!trackClientId(clientFd, cid)) {
            sendError(clientFd, -EPERM, "client_id mismatch on connection");
            return false;
        }
        if (type == MsgType::NODE_HOLDS_REQ) {
            auto resp = handler_.handleNodeHolds(nodeId, epoch);
            return sendResp(clientFd, MsgType::NODE_HOLDS_RESP, resp.data(), resp.size()) == 0;
        }
        uint64_t requestId = parseRequestId(payload, cidEnd);
        const std::string key = cacheKey(type, cid, requestId, nodeId, epoch);
        if (type == MsgType::NODE_ALLOC_REQ) {
            const auto response = nodeAllocResponse(allocReq, nodeId, epoch, daxPath,
                                                    key, requestId);
            return sendResp(clientFd, MsgType::NODE_ALLOC_RESP, response.data(),
                            response.size()) == 0;
        }
        const bool current = type == MsgType::NODE_RELEASE_REQ ||
                             handler_.nodeRunStatus(nodeId, epoch) == 0;
        CachedResponse cached;
        bool replayFd = false;
        if (current) {
            if (cacheFind(key, requestId, cached)) {
                if (!cached.hasFd) {
                    return sendResp(clientFd, static_cast<MsgType>(cached.type),
                                    cached.payload.data(), cached.payload.size()) == 0;
                }
                replayFd = true;
            }
        } else if (type == MsgType::NODE_CLAIM_REQ && cachedClaimSucceeded(key, requestId)) {
            auto resp = handler_.refuseNodeClaim();
            return sendResp(clientFd, MsgType::NODE_CLAIM_RESP, resp.data(), resp.size()) == 0;
        }

        MsgType respType = static_cast<MsgType>(hdr.type + 1);
        std::vector<uint8_t> resp;
        UniqueFd attached;
        bool cacheResponse = !replayFd;
        if (type == MsgType::NODE_CLAIM_REQ) {
            resp = handler_.handleNodeClaim(nodeId, epoch, cid);
        } else if (type == MsgType::NODE_FREE_REQ) {
            auto r = handler_.handleNodeFree(freeReq, nodeId, epoch);
            resp.assign(reinterpret_cast<uint8_t *>(&r), reinterpret_cast<uint8_t *>(&r + 1));
        } else if (type == MsgType::NODE_HOLD_REQ) {
            auto r = handler_.handleNodeHold(holdReq, nodeId, epoch, holder, bootId, cid,
                                             passesFds(clientFd), replayFd);
            resp = serializeGetAccessResp(r.status, r.devicePath, r.offset, r.length,
                                          r.deviceUuid);
            attached = std::move(r.fd);
            cacheResponse = !replayFd && r.status == 0;
        } else if (type == MsgType::NODE_RENEW_REQ) {
            auto r = handler_.handleNodeRenew(nodeId, epoch);
            resp.assign(reinterpret_cast<uint8_t *>(&r), reinterpret_cast<uint8_t *>(&r + 1));
        } else {
            auto r = handler_.handleNodeRelease(nodeId, epoch);
            resp.assign(reinterpret_cast<uint8_t *>(&r), reinterpret_cast<uint8_t *>(&r + 1));
        }
        if (cacheResponse) {
            cacheInsert(key, requestId, static_cast<uint16_t>(respType), resp.data(), resp.size(),
                        attached.valid());
        }
        if (attached.valid()) {
            return sendRespWithFd(clientFd, respType, resp.data(), resp.size(),
                                  attached.get()) == 0;
        }
        return sendResp(clientFd, respType, resp.data(), resp.size()) == 0;
    } else {
        sendError(clientFd, -ENOSYS, "unknown request");
        return false;
    }

    return true;  // Connection stays open for next request
}

}  // namespace maru
