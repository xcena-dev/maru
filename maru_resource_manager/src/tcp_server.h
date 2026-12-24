#pragma once

#include <sys/types.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "pool_manager.h"
#include "request_handler.h"
#include "unix_listener.h"

namespace maru {

class TcpServer {
public:
    TcpServer(PoolManager &pm, const std::string &host, uint16_t port,
              int numWorkers = 32, int maxClients = 256, std::string unixPath = "",
              std::optional<gid_t> unixGroup = std::nullopt);
    ~TcpServer();

    int start();
    void stop();
    bool unixSocketFailed() const { return unixFailed_; }

private:
    friend class TcpServerTestPeer;
    /// epoll-based event loop: monitors listen socket + idle client connections.
    /// Dispatches ready connections to the worker pool.
    void eventLoop();
    void workerLoop();
    void waitForWorkers();
    void disconnectBlockedClients(
        std::unordered_map<int, std::chrono::steady_clock::time_point> &blockedSince);
    /// Handle one request on a persistent connection. Returns false on EOF/error.
    bool handleOneRequest(int clientFd);
    /// Remove a client fd from epoll, close it, and update tracking state.
    void removeClient(int fd);

    PoolManager &pm_;
    RequestHandler handler_;
    std::string host_;
    uint16_t port_;
    int numWorkers_;

    std::atomic<bool> stop_{false};
    std::atomic<int> listenFd_{-1};
    int epollFd_{-1};
    std::string unixPath_;
    std::optional<gid_t> unixGroup_;
    UnixListener unixListener_;
    bool unixFailed_{false};

    // Event loop thread (replaces dedicated accept thread)
    std::thread eventTh_;

    // Worker thread pool
    std::vector<std::thread> workers_;
    std::queue<int> taskQueue_;
    std::mutex queueMutex_;
    std::condition_variable queueCv_;
    size_t runningWorkers_{0};

    // Track all connected client fds for graceful shutdown cleanup
    std::mutex fdSetMutex_;
    std::unordered_set<int> connectedFds_;

    // Map fd -> client_id for disconnect notification and identity pinning.
    // Once a connection sends its first client_id, it is pinned — subsequent
    // requests on the same connection must use the same client_id.
    std::mutex fdClientMutex_;
    std::unordered_map<int, std::string> fdClientMap_;
    /// Pin client_id to this fd. Returns false if a different client_id was
    /// already pinned (identity spoofing attempt).
    bool trackClientId(int fd, const std::string &clientId);

    int maxClients_;
    std::atomic<int> activeClients_{0};

    // Idempotency cache for alloc, free and node requests.
    // Maps cacheKey() -> (response MsgType, serialized payload).
    // Prevents duplicate side effects when client retries after response loss.
    using SteadyClock = std::chrono::steady_clock;
    struct CachedResponse {
        uint16_t type;
        std::vector<uint8_t> payload;
        SteadyClock::time_point insertedAt;
        bool hasFd{false};
    };
    // Cache key: the request type, request id and client_id, and for a node
    // request its node ID and epoch (see cacheKey).
    std::mutex cacheMutex_;
    std::unordered_map<std::string, CachedResponse> idempotencyCache_;
    std::deque<std::string> cacheOrder_;  // insertion order for eviction
    static constexpr size_t kMaxCacheEntries = 1024;
    static constexpr int kCacheTtlSec = 60;
    void cacheEvictExpired();

    static std::string cacheKey(MsgType type, const std::string &clientId, uint64_t requestId,
                                const std::string &nodeId = "", const std::string &epoch = "");
    bool cacheFind(const std::string &key, uint64_t requestId, CachedResponse &out);
    // Whether a live successful NODE_CLAIM reply is cached for the key;
    // answers nothing.
    bool cachedClaimSucceeded(const std::string &key, uint64_t requestId);
    void cacheInsert(const std::string &key, uint64_t requestId,
                     uint16_t type, const void *payload, size_t payloadSize, bool hasFd = false);

    struct PendingAlloc {
        std::promise<std::vector<uint8_t>> result;
        std::shared_future<std::vector<uint8_t>> reply = result.get_future().share();
    };
    std::mutex allocMutex_;
    std::unordered_map<std::string, std::shared_ptr<PendingAlloc>> pendingAllocs_;
    std::vector<uint8_t> sharedAllocResponse(const std::string &key, uint64_t requestId,
                                             MsgType replyType,
                                             const std::function<AllocResult()> &run,
                                             const std::function<int()> &runStatus);
    std::vector<uint8_t> nodeAllocResponse(const NodeAllocReq &req, const std::string &nodeId,
                                           const std::string &epoch, const std::string &daxPath,
                                           const std::string &key, uint64_t requestId);
};

}  // namespace maru
