#include "recovery_fixture.h"

#include <pthread.h>
#include <sys/mman.h>
#include <sys/socket.h>

#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <thread>
#include <utility>

#include "chunk_source.h"
#include "ipc_serialize.h"
#include "tcp_server.h"

namespace {

enum class MutexEvent { BeforeLock, AfterUnlock };

struct MutexProbe {
    pthread_mutex_t *mutex{nullptr};
    MutexEvent event{MutexEvent::BeforeLock};
    std::promise<void> *reached{nullptr};
};

thread_local MutexProbe mutexProbe;

void signalMutexEvent(pthread_mutex_t *mutex, MutexEvent event) {
    if (mutexProbe.reached && mutexProbe.mutex == mutex && mutexProbe.event == event) {
        auto *reached = std::exchange(mutexProbe.reached, nullptr);
        reached->set_value();
    }
}

}  // namespace

extern "C" int __real_pthread_mutex_lock(pthread_mutex_t *mutex);
extern "C" int __real_pthread_mutex_unlock(pthread_mutex_t *mutex);

extern "C" int __wrap_pthread_mutex_lock(pthread_mutex_t *mutex) {
    signalMutexEvent(mutex, MutexEvent::BeforeLock);
    return __real_pthread_mutex_lock(mutex);
}

extern "C" int __wrap_pthread_mutex_unlock(pthread_mutex_t *mutex) {
    const int rc = __real_pthread_mutex_unlock(mutex);
    if (rc == 0) signalMutexEvent(mutex, MutexEvent::AfterUnlock);
    return rc;
}

namespace maru {

class TcpServerTestPeer {
public:
    static std::vector<uint8_t> alloc(TcpServer &server, const NodeAllocReq &request) {
        return server.nodeAllocResponse(request, "n1", "e1", "", allocKey(), 1);
    }

    static std::vector<uint8_t> allocFd(TcpServer &server, const AllocReq &request) {
        int pair[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) != 0) {
            ADD_FAILURE() << std::strerror(errno);
            return {};
        }
        UniqueFd client(pair[0]), peer(pair[1]);
        const std::string id = "test:1";
        const uint16_t length = id.size();
        const uint64_t requestId = 1;
        std::string payload(reinterpret_cast<const char *>(&request), sizeof(request));
        payload.append(reinterpret_cast<const char *>(&length), sizeof(length));
        payload.append(id);
        payload.append(reinterpret_cast<const char *>(&requestId), sizeof(requestId));
        EXPECT_EQ(sendResp(client.get(), MsgType::ALLOC_REQ, payload.data(), payload.size()), 0);
        ::shutdown(client.get(), SHUT_WR);
        EXPECT_TRUE(server.handleOneRequest(peer.get()));
        peer.reset();
        MsgHeader header{};
        EXPECT_EQ(readFull(client.get(), &header, sizeof(header)), 0);
        EXPECT_EQ(header.type, static_cast<uint16_t>(MsgType::ALLOC_RESP));
        std::vector<uint8_t> response(sizeof(AllocResp) + sizeof(uint32_t) + sizeof(uint16_t));
        EXPECT_EQ(header.payloadLen, response.size());
        EXPECT_EQ(readFull(client.get(), response.data(), response.size()), 0);
        return response;
    }

    static bool hasAllocRetry(TcpServer &server) {
        std::lock_guard<std::mutex> lock(server.allocMutex_);
        return server.pendingAllocs_.size() == 1 &&
               server.pendingAllocs_.begin()->second.use_count() >= 3;
    }

    static std::unique_lock<std::mutex> lockCache(TcpServer &server) {
        return std::unique_lock<std::mutex>(server.cacheMutex_);
    }

    static std::unique_lock<std::mutex> lockPendingAllocs(TcpServer &server) {
        return std::unique_lock<std::mutex>(server.allocMutex_);
    }

private:
    static std::string allocKey() {
        return TcpServer::cacheKey(MsgType::NODE_ALLOC_REQ, "test:1", 1, "n1", "e1");
    }
};

}  // namespace maru

namespace {
const std::string kBoot = "11111111-1111-4111-8111-111111111111";
constexpr uint64_t kGranule = 2ULL << 20;

template <typename Predicate>
bool waitUntil(Predicate ready) {
    using namespace std::chrono_literals;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!ready()) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

AllocResp allocHeader(const std::vector<uint8_t> &reply) {
    AllocResp header{};
    EXPECT_GE(reply.size(), sizeof(header));
    if (reply.size() >= sizeof(header)) std::memcpy(&header, reply.data(), sizeof(header));
    return header;
}

struct FakeChunks {
    uint64_t nextId{1};
    size_t capacity{SIZE_MAX};
    int failWith{0};
    uint64_t grantSize{kGranule};
    bool omitFd{false};
    std::function<void()> duringAllocate;
    std::vector<uint64_t> granted;
    std::vector<uint64_t> released;
    std::map<uint64_t, ino_t> inodes;
};

class FakeChunkSource : public ChunkSource {
public:
    explicit FakeChunkSource(std::shared_ptr<FakeChunks> chunks) : chunks_(std::move(chunks)) {}
    int allocate(uint64_t size, Chunk &out) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (const auto during = std::exchange(chunks_->duringAllocate, {})) during();
        if (chunks_->failWith) return chunks_->failWith;
        if (chunks_->granted.size() - chunks_->released.size() >= chunks_->capacity) return -ENOMEM;
        if (size > kGranule) return -EINVAL;
        UniqueFd fd(::memfd_create("fake-chunk", MFD_CLOEXEC));
        if (!fd.valid() || ::ftruncate(fd.get(), kGranule) != 0) return -errno;
        struct stat st{};
        ::fstat(fd.get(), &st);
        out.id = chunks_->nextId++;
        out.size = chunks_->grantSize;
        if (!chunks_->omitFd) out.fd = std::move(fd);
        chunks_->granted.push_back(out.id);
        chunks_->inodes[out.id] = st.st_ino;
        return 0;
    }
    void release(uint64_t id) override {
        std::lock_guard<std::mutex> lock(mutex_);
        chunks_->released.push_back(id);
    }
    std::string status() override { return "fake=1\n"; }
    uint64_t maxChunks() override { return 0; }
    const std::string &path() const override { return path_; }

private:
    const std::string path_{"fake"};
    std::shared_ptr<FakeChunks> chunks_;
    std::mutex mutex_;
};

class ChunkRegionTest : public HeaderRecoveryTest {
protected:
    std::string bootFile;
    std::shared_ptr<FakeChunks> chunks = std::make_shared<FakeChunks>();

    void SetUp() override {
        HeaderRecoveryTest::SetUp();
        bootFile = fakeRoot + "/boot_id";
        std::ofstream(bootFile) << kBoot << "\n";
    }
    std::unique_ptr<PoolManager> start(bool withChunks = true, int gracePeriodSec = 30) {
        auto pm = std::make_unique<PoolManager>(
            state, gracePeriodSec, 900, 5, withChunks ? std::make_unique<FakeChunkSource>(chunks) : nullptr);
        PoolManagerTestPeer::setBootIdPath(*pm, bootFile);
        EXPECT_EQ(pm->loadPools(), 0);
        return pm;
    }
    static std::string thisHost() {
        char host[256]{};
        EXPECT_EQ(::gethostname(host, sizeof(host) - 1), 0);
        return host;
    }
    static HoldRecord worker(const std::string &epoch) {
        struct stat st{};
        EXPECT_EQ(::stat("/proc/self/ns/pid", &st), 0);
        HoldRecord w;
        w.nodeEpoch = epoch;
        w.host = thisHost();
        w.bootId = kBoot;
        w.pid = static_cast<uint32_t>(::getpid());
        w.pidStart = getPidStartTime(::getpid());
        w.pidNs = st.st_ino;
        return w;
    }
    static std::string owner() {
        return thisHost() + ":" + std::to_string(::getpid());
    }
    int allocFd(PoolManager &pm, Handle &h, uint64_t size = 1) {
        std::string path, uuid;
        uint64_t requested = 0;
        const int rc = pm.alloc(size, owner(), h, path, uuid, "", requested, true);
        if (rc == 0) {
            EXPECT_EQ(requested, size);
            EXPECT_EQ(h.offset, 0u);
            EXPECT_EQ(h.length, kGranule);
            EXPECT_TRUE(path.empty());
            EXPECT_TRUE(uuid.empty());
        }
        return rc;
    }
    std::vector<PoolManager::NodeRegion> claim(PoolManager &pm, const std::string &epoch) {
        std::vector<PoolManager::NodeRegion> regions;
        EXPECT_EQ(pm.nodeClaim("n1", epoch, thisHost(), regions), 0);
        return regions;
    }
    PoolManager::NodeRegion alloc(PoolManager &pm, const std::string &epoch,
                                  uint64_t size = kGranule / 2) {
        PoolManager::NodeRegion r{};
        EXPECT_EQ(pm.nodeAlloc("n1", epoch, size, "", r), 0);
        return r;
    }
    int hold(PoolManager &pm, const Handle &h, const std::string &holder, bool fdTransport,
             UniqueFd &fd, const std::string &epoch = "e1", bool replay = false,
             const std::string &node = "n1") {
        std::string path;
        const int rc = pm.nodeHold(h, node, holder, worker(epoch), fdTransport, path, fd, replay);
        EXPECT_EQ(path, "");
        return rc;
    }
    static ino_t inodeOf(const UniqueFd &fd) {
        struct stat st{};
        EXPECT_EQ(::fstat(fd.get(), &st), 0);
        return st.st_ino;
    }
    static void *map(const UniqueFd &fd) {
        void *p = ::mmap(nullptr, kGranule, PROT_READ | PROT_WRITE, MAP_SHARED, fd.get(), 0);
        EXPECT_NE(p, MAP_FAILED);
        return p;
    }
    void expectSharedGrant(TcpServer &server, const std::function<std::vector<uint8_t>()> &allocate);
    void expectStaleAllocRetry(bool joinsBeforeTakeover);
};
}  // namespace

TEST_F(ChunkRegionTest, OrdinaryGrantsAreCheckedAndReturnedOnFailure) {
    auto pm = start();
    Handle h{};
    EXPECT_EQ(allocFd(*pm, h, 0), -EINVAL);
    EXPECT_EQ(allocFd(*pm, h, (1ULL << 48) + 1), -EINVAL);
    EXPECT_TRUE(chunks->granted.empty());
    chunks->failWith = -EAGAIN;
    EXPECT_EQ(allocFd(*pm, h, 1ULL << 48), -EAGAIN);
    chunks->failWith = 0;
    chunks->omitFd = true;
    EXPECT_EQ(allocFd(*pm, h), -EIO);
    chunks->omitFd = false;
    chunks->grantSize = 1;
    EXPECT_EQ(allocFd(*pm, h, 2), -EIO);
    chunks->grantSize = (1ULL << 48) + 1;
    EXPECT_EQ(allocFd(*pm, h), -EIO);
    chunks->grantSize = kGranule;
    checkpoint_fault::arm(state + "/maru-resource-manager.wal",
                          checkpoint_fault::Operation::Write, ENOSPC);
    EXPECT_EQ(allocFd(*pm, h), -ENOSPC);
    checkpoint_fault::clear();
    EXPECT_EQ(pm->allocationCount(), 0u);
    EXPECT_EQ(chunks->released, (std::vector<uint64_t>{1, 2, 3, 4}));
    ASSERT_EQ(allocFd(*pm, h), 0);
    EXPECT_EQ(pm->verifyAndFree(h, "other:123"), -EPERM);
    EXPECT_EQ(pm->verifyAndFree(h, owner()), 0);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, chunks->granted);
}

TEST_F(ChunkRegionTest, OrdinaryMapRequiresADurableHoldAndADuplicate) {
    auto pm = start();
    Handle h{};
    ASSERT_EQ(allocFd(*pm, h), 0);
    std::string path;
    UniqueFd fd;
    auto mapFd = [&] { return pm->mapHold(h, "p", worker(""), path, &fd); };
    checkpoint_fault::arm(state + "/holds.tmp", checkpoint_fault::Operation::Fsync, EIO);
    EXPECT_EQ(mapFd(), -EIO);
    EXPECT_FALSE(fd.valid());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, h.regionId).empty());
    checkpoint_fault::arm(state, checkpoint_fault::Operation::Fsync, EIO);
    EXPECT_EQ(mapFd(), -EIO);
    EXPECT_FALSE(fd.valid());
    EXPECT_EQ(mapFd(), -EIO);
    EXPECT_FALSE(fd.valid());
    checkpoint_fault::clear();
    ASSERT_EQ(mapFd(), 0);
    EXPECT_EQ(inodeOf(fd), chunks->inodes.at(1));
    EXPECT_EQ(PoolManagerTestPeer::holders(*pm, h.regionId), std::vector<std::string>{"p"});
    fd.reset();
    ASSERT_EQ(pm->unhold(h, "p", "p"), 0);
    PoolManagerTestPeer::closeChunkFd(*pm, h.regionId);
    EXPECT_EQ(mapFd(), -ENOENT);
    EXPECT_FALSE(fd.valid());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, h.regionId).empty());
}

TEST_F(ChunkRegionTest, OrdinaryAndNodeMappingsCannotExchangeOwners) {
    auto pm = start();
    claim(*pm, "e1");
    const auto node = alloc(*pm, "e1");
    Handle h{};
    ASSERT_EQ(allocFd(*pm, h), 0);
    UniqueFd fd;
    std::string path;
    EXPECT_EQ(pm->mapHold(node.handle, "p", worker(""), path, &fd), -EOPNOTSUPP);
    EXPECT_EQ(hold(*pm, h, "w", true, fd), -EPERM);
    EXPECT_EQ(pm->nodeFree(h, "n1", "e1"), -EPERM);
    EXPECT_EQ(pm->verifyAndFree(node.handle, "@node:n1"), -EPERM);
    EXPECT_FALSE(fd.valid());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, h.regionId).empty());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, node.handle.regionId).empty());
}

TEST_F(ChunkRegionTest, ReusedOwnerPidDrainsOnlyOrdinaryChunks) {
    auto pm = start();
    claim(*pm, "e1");
    const auto node = alloc(*pm, "e1");
    Handle h{};
    ASSERT_EQ(allocFd(*pm, h), 0);
    std::string path;
    UniqueFd fd;
    ASSERT_EQ(pm->mapHold(h, "p", worker(""), path, &fd), 0);
    const auto startTime = getPidStartTime(::getpid());
    ASSERT_NE(startTime, 0u);
    ASSERT_EQ(PoolManagerTestPeer::ownerStartTime(*pm, h.regionId), startTime);
    ASSERT_EQ(PoolManagerTestPeer::ownerStartTimeCount(*pm), 1u);
    PoolManagerTestPeer::setOwnerStartTime(*pm, h.regionId, startTime + 1);
    uint64_t reaped = 0;
    pm->reapExpired(reaped);
    EXPECT_EQ(reaped, 1u);
    EXPECT_EQ(PoolManagerTestPeer::ownerStartTimeCount(*pm), 0u);
    EXPECT_EQ(pm->allocationCount(), 2u);
    UniqueFd other;
    EXPECT_EQ(pm->mapHold(h, "late", worker(""), path, &other), -ENOENT);
    fd.reset();
    ASSERT_EQ(pm->unhold(h, "p", "p"), 0);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, std::vector<uint64_t>{2});
    EXPECT_EQ(hold(*pm, node.handle, "w", true, other), 0);
}

TEST_F(ChunkRegionTest, ReusedPidKeepsNewFdRegionBeforeReaperRuns) {
    auto pm = start();
    Handle old{}, current{};
    std::string path;
    UniqueFd oldFd, currentFd, refused;
    ASSERT_EQ(allocFd(*pm, old), 0);
    ASSERT_EQ(pm->mapHold(old, "p", worker(""), path, &oldFd), 0);
    pretendEarlierProcessOwns(*pm, old);
    ASSERT_EQ(allocFd(*pm, current), 0);
    uint64_t reaped = 0;
    pm->reapExpired(reaped);
    EXPECT_EQ(reaped, 1u);
    EXPECT_EQ(pm->mapHold(old, "late", worker(""), path, &refused), -ENOENT);
    ASSERT_EQ(pm->mapHold(current, "p", worker(""), path, &currentFd), 0);
    EXPECT_EQ(inodeOf(currentFd), chunks->inodes.at(2));
    pm->releaseRetiredChunks();
    EXPECT_TRUE(chunks->released.empty());

    ASSERT_EQ(pm->unhold(old, "p", "p"), 0);
    pm->reapExpired(reaped);
    EXPECT_EQ(reaped, 0u);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, std::vector<uint64_t>{1});
    EXPECT_EQ(pm->allocationCount(), 1u);

    ASSERT_EQ(pm->unhold(current, "p", "p"), 0);
    pretendEarlierProcessOwns(*pm, current);
    pm->reapExpired(reaped);
    EXPECT_EQ(reaped, 1u);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, (std::vector<uint64_t>{1, 2}));
    EXPECT_EQ(PoolManagerTestPeer::ownerStartTimeCount(*pm), 0u);
}

TEST_F(ChunkRegionTest, PidReusedDuringFdAllocationKeepsOnlyTheNewOwnersRegion) {
    auto pm = start();
    const pid_t pid = ::getpid();
    Handle first{}, pending{}, current{};
    setProcessStartTime(pid, 100);
    ASSERT_EQ(allocFd(*pm, first), 0);
    chunks->duringAllocate = [&] { setProcessStartTime(pid, 200); };
    ASSERT_EQ(allocFd(*pm, pending), 0);
    ASSERT_EQ(getPidStartTime(pid), 200u);
    ASSERT_EQ(allocFd(*pm, current), 0);
    uint64_t reaped = 0;
    pm->reapExpired(reaped);
    EXPECT_EQ(reaped, 2u);
    std::string path;
    UniqueFd fd;
    EXPECT_EQ(pm->mapHold(first, "p", worker(""), path, &fd), -ENOENT);
    EXPECT_EQ(pm->mapHold(pending, "p", worker(""), path, &fd), -ENOENT);
    EXPECT_EQ(pm->mapHold(current, "p", worker(""), path, &fd), 0);
}

TEST_F(ChunkRegionTest, DisconnectOfEarlierOwnerKeepsNewFdRegion) {
    auto pm = start(true, 0);
    expectNewOwnerSurvivesEarlierDisconnect(
        *pm, owner(), [&](Handle &h) { return allocFd(*pm, h); },
        [&](const Handle &h) {
            std::string path;
            UniqueFd fd;
            const int rc = pm->mapHold(h, "p", worker(""), path, &fd);
            if (rc == 0) {
                EXPECT_EQ(pm->unhold(h, "p", "p"), 0);
            }
            return rc;
        });
}

TEST_F(ChunkRegionTest, NodeAllocGivesAChunkRegionWithoutAPath) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    EXPECT_TRUE(r.fdAccess);
    EXPECT_EQ(r.devPath, "");
    EXPECT_EQ(r.handle.offset, 0u);
    EXPECT_EQ(r.handle.length, kGranule);
    EXPECT_EQ(r.requestedSize, kGranule / 2);
    EXPECT_EQ(chunks->granted, std::vector<uint64_t>{1});

    PoolManager::NodeRegion none{};
    EXPECT_EQ(pm->nodeAlloc("n1", "e1", 0, "", none), -EINVAL);
    EXPECT_EQ(pm->nodeAlloc("n1", "e1", kGranule + 1, "", none), -EINVAL);
    EXPECT_EQ(pm->nodeAlloc("n1", "e0", kGranule, "", none), -ESTALE);
    EXPECT_EQ(chunks->granted.size(), 1u);

    const auto listed = claim(*pm, "e1");
    ASSERT_EQ(listed.size(), 1u);
    EXPECT_TRUE(listed[0].fdAccess);
    EXPECT_EQ(listed[0].handle.regionId, r.handle.regionId);
}

TEST_F(ChunkRegionTest, HoldGivesEachHolderItsOwnFdOfTheChunk) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    UniqueFd first, second;
    ASSERT_EQ(hold(*pm, r.handle, "w1", true, first), 0);
    ASSERT_TRUE(first.valid());
    EXPECT_EQ(inodeOf(first), chunks->inodes.at(1));

    auto *bytes = static_cast<char *>(map(first));
    std::strcpy(bytes, "written by w1");
    first.reset();
    ASSERT_EQ(hold(*pm, r.handle, "w2", true, second), 0);
    auto *seen = static_cast<char *>(map(second));
    EXPECT_STREQ(seen, "written by w1");
    ::munmap(bytes, kGranule);
    ::munmap(seen, kGranule);

    UniqueFd replay;
    EXPECT_EQ(hold(*pm, r.handle, "w2", true, replay, "e1", true), 0);
    EXPECT_EQ(inodeOf(replay), chunks->inodes.at(1));
    UniqueFd refused;
    EXPECT_EQ(hold(*pm, r.handle, "w9", true, refused, "e1", true), -ENOENT);
    Handle forged = r.handle;
    forged.authToken ^= 1;
    EXPECT_EQ(hold(*pm, forged, "w2", true, refused, "e1", true), -EACCES);
    EXPECT_EQ(hold(*pm, r.handle, "w2", true, refused, "e1", true, "n2"), -EPERM);
    EXPECT_FALSE(refused.valid());
}

TEST_F(ChunkRegionTest, HoldWithoutFdPassingIsRefusedAndRecordsNothing) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    UniqueFd fd;
    EXPECT_EQ(hold(*pm, r.handle, "w1", false, fd), -EOPNOTSUPP);
    EXPECT_FALSE(fd.valid());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, r.handle.regionId).empty());

    std::string path;
    EXPECT_EQ(pm->nodeHold(r.handle, "n1", "w1", worker("e1"), path), -EOPNOTSUPP);
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, r.handle.regionId).empty());
}

TEST_F(ChunkRegionTest, AHoldWhoseFdCannotBeCopiedRecordsNothing) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    PoolManagerTestPeer::closeChunkFd(*pm, r.handle.regionId);
    UniqueFd fd;
    EXPECT_EQ(hold(*pm, r.handle, "w1", true, fd), -ENOENT);
    EXPECT_FALSE(fd.valid());
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, r.handle.regionId).empty());
}

TEST_F(ChunkRegionTest, PathRequestsAreRefused) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    std::string path;
    EXPECT_EQ(pm->verifyAndGetPath(r.handle, path), -EOPNOTSUPP);
    EXPECT_EQ(pm->hold(r.handle, "agent", "i1", path), -EOPNOTSUPP);
    HoldRecord process = worker("e1");
    process.nodeEpoch.clear();
    EXPECT_EQ(pm->mapHold(r.handle, "p1", process, path), -EOPNOTSUPP);
    EXPECT_EQ(path, "");
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, r.handle.regionId).empty());

    Handle forged = r.handle;
    forged.authToken ^= 1;
    EXPECT_EQ(pm->verifyAndGetPath(forged, path), -EACCES);
}

TEST_F(ChunkRegionTest, ARunEndedDuringAllocateGetsNoRegionAndTheChunkGoesBack) {
    auto pm = start();
    claim(*pm, "e1");
    chunks->duringAllocate = [&] {
        claim(*pm, "e2");
    };
    PoolManager::NodeRegion r{};
    EXPECT_EQ(pm->nodeAlloc("n1", "e1", kGranule, "", r), -ESTALE);
    EXPECT_EQ(chunks->released, std::vector<uint64_t>{1});
    EXPECT_TRUE(claim(*pm, "e2").empty());
}

TEST_F(ChunkRegionTest, SourceRefusalsReachTheCaller) {
    auto pm = start();
    claim(*pm, "e1");
    for (int error : {-EAGAIN, -ENOMEM, -EINVAL, -ENODEV, -EIO}) {
        chunks->failWith = error;
        PoolManager::NodeRegion r{};
        EXPECT_EQ(pm->nodeAlloc("n1", "e1", kGranule, "", r), error);
    }
    EXPECT_TRUE(claim(*pm, "e1").empty());
}

TEST_F(ChunkRegionTest, AFreedChunkGoesBackOnceItsLastHoldIsDropped) {
    auto pm = start();
    claim(*pm, "e1");
    const auto r = alloc(*pm, "e1");
    UniqueFd fd;
    ASSERT_EQ(hold(*pm, r.handle, "w1", true, fd), 0);
    ASSERT_EQ(pm->nodeFree(r.handle, "n1", "e1"), 0);
    pm->releaseRetiredChunks();
    EXPECT_TRUE(chunks->released.empty());
    UniqueFd again;
    EXPECT_EQ(hold(*pm, r.handle, "w2", true, again), -ENOENT);

    std::string out;
    ASSERT_EQ(pm->adminDropHolds("w1", true, out), 0) << out;
    EXPECT_EQ(hold(*pm, r.handle, "w1", true, again, "e1", true), -ENOENT);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, std::vector<uint64_t>{1});
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released.size(), 1u);
}

TEST_F(ChunkRegionTest, CanAllocateImmediatelyAfterFreeAtCapacity) {
    chunks->capacity = 1;
    auto pm = start();
    claim(*pm, "e1");
    const auto first = alloc(*pm, "e1");
    PoolManager::NodeRegion next{};
    ASSERT_EQ(pm->nodeAlloc("n1", "e1", kGranule, "", next), -ENOMEM);
    ASSERT_EQ(pm->nodeFree(first.handle, "n1", "e1"), 0);
    ASSERT_EQ(pm->nodeAlloc("n1", "e1", kGranule, "", next), 0);
    EXPECT_GT(next.handle.regionId, first.handle.regionId);
}

TEST_F(ChunkRegionTest, NodeReleaseGivesItsChunksBack) {
    auto pm = start();
    claim(*pm, "e1");
    alloc(*pm, "e1");
    alloc(*pm, "e1");
    uint32_t released = 0;
    ASSERT_EQ(pm->nodeRelease("n1", "e1", released), 0);
    EXPECT_EQ(released, 2u);
    pm->releaseRetiredChunks();
    EXPECT_EQ(chunks->released, (std::vector<uint64_t>{1, 2}));
}

TEST_F(ChunkRegionTest, ARestartEndsTheRunAndNeverReusesItsRegionIds) {
    for (bool checkpoint : {false, true}) {
        for (bool chunksAfter : {true, false}) {
            SCOPED_TRACE(std::string(checkpoint ? "checkpoint" : "wal") +
                         (chunksAfter ? ", plugin" : ", DAX"));
            TearDown();
            SetUp();
            uint64_t last = 0;
            {
                auto pm = start();
                claim(*pm, "e1");
                alloc(*pm, "e1");
                const Handle h = alloc(*pm, "e1").handle;
                last = h.regionId;
                UniqueFd fd;
                ASSERT_EQ(hold(*pm, h, "w1", true, fd), 0);
                if (checkpoint) {
                    ASSERT_EQ(pm->checkpoint(), 0);
                }
            }
            auto pm = start(chunksAfter);
            EXPECT_EQ(pm->nodeRenew("n1", "e1"), -EKEYEXPIRED);
            EXPECT_EQ(pm->nodeRunStatus("n1", "e1"), -EKEYEXPIRED);
            EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, last).empty());
            EXPECT_TRUE(claim(*pm, "e2").empty());
            if (chunksAfter) {
                EXPECT_GT(alloc(*pm, "e2").handle.regionId, last);
            }
            ASSERT_EQ(pm->checkpoint(), 0);
        }
    }
}

TEST_F(ChunkRegionTest, ARestartKeepsTheRunThatDidNotOwnTheDrainingChunk) {
    auto pm = start();
    ASSERT_TRUE(claim(*pm, "e1").empty());
    const auto handle = alloc(*pm, "e1").handle;
    UniqueFd fd;
    ASSERT_EQ(hold(*pm, handle, "old-worker", true, fd), 0);
    ASSERT_EQ(pm->nodeFree(handle, "n1", "e1"), 0);
    ASSERT_TRUE(claim(*pm, "e2").empty());
    EXPECT_EQ(PoolManagerTestPeer::holders(*pm, handle.regionId),
              std::vector<std::string>{"old-worker"});
    pm.reset();

    pm = start();
    EXPECT_EQ(pm->nodeRenew("n1", "e2"), 0);
    EXPECT_TRUE(PoolManagerTestPeer::holders(*pm, handle.regionId).empty());
    EXPECT_GT(alloc(*pm, "e2").handle.regionId, handle.regionId);
}

void ChunkRegionTest::expectSharedGrant(TcpServer &server,
                                        const std::function<std::vector<uint8_t>()> &allocate) {
    using namespace std::chrono_literals;

    std::promise<void> entered;
    std::promise<void> resume;
    auto resumeAlloc = resume.get_future();
    chunks->duringAllocate = [&] {
        entered.set_value();
        resumeAlloc.wait();
    };

    auto original = std::async(std::launch::async, allocate);
    const auto started = entered.get_future().wait_for(5s);
    auto retry = std::async(std::launch::async, allocate);
    const bool shared = waitUntil([&] { return TcpServerTestPeer::hasAllocRetry(server); });
    resume.set_value();

    ASSERT_EQ(started, std::future_status::ready);
    const auto firstReply = original.get();
    EXPECT_EQ(retry.get(), firstReply);
    EXPECT_TRUE(shared);
    const auto header = allocHeader(firstReply);
    EXPECT_EQ(header.status, 0);
    EXPECT_NE(header.handle.regionId, 0u);
    EXPECT_EQ(chunks->granted, std::vector<uint64_t>{1});
}

TEST_F(ChunkRegionTest, OverlappingFdAllocOnTwoConnectionsUsesTheFirstGrant) {
    auto pm = start();
    TcpServer server(*pm, "127.0.0.1", 0);
    const AllocReq request{kGranule, 0, kFdRequired};
    expectSharedGrant(server, [&] { return TcpServerTestPeer::allocFd(server, request); });
}

TEST_F(ChunkRegionTest, OverlappingNodeAllocRetryUsesTheFirstGrant) {
    auto pm = start();
    ASSERT_TRUE(claim(*pm, "e1").empty());
    TcpServer server(*pm, "127.0.0.1", 0);
    NodeAllocReq request{};
    request.size = kGranule;
    expectSharedGrant(server, [&] { return TcpServerTestPeer::alloc(server, request); });
}

void ChunkRegionTest::expectStaleAllocRetry(bool joinsBeforeTakeover) {
    using namespace std::chrono_literals;

    auto pm = start();
    ASSERT_TRUE(claim(*pm, "e1").empty());
    TcpServer server(*pm, "127.0.0.1", 0);
    NodeAllocReq request{};
    request.size = kGranule;
    std::promise<void> entered;
    std::promise<void> resume;
    auto resumeAlloc = resume.get_future();
    chunks->duringAllocate = [&] {
        entered.set_value();
        resumeAlloc.wait();
    };

    auto allocate = [&] { return TcpServerTestPeer::alloc(server, request); };
    auto original = std::async(std::launch::async, allocate);
    const auto started = entered.get_future().wait_for(5s);
    auto cacheLock = TcpServerTestPeer::lockCache(server);
    resume.set_value();

    EXPECT_EQ(started, std::future_status::ready);
    EXPECT_TRUE(waitUntil([&] { return pm->allocationCount() == 1; }));
    std::promise<void> runStatusRead;
    std::future<std::vector<uint8_t>> retry;
    if (joinsBeforeTakeover) {
        auto read = runStatusRead.get_future();
        retry = std::async(std::launch::async, [&] {
            mutexProbe = {PoolManagerTestPeer::stateMutex(*pm), MutexEvent::AfterUnlock,
                          &runStatusRead};
            return allocate();
        });
        EXPECT_EQ(read.wait_for(5s), std::future_status::ready);
    }
    EXPECT_EQ(claim(*pm, "e2").size(), 1u);
    if (!joinsBeforeTakeover) {
        retry = std::async(std::launch::async, allocate);
        EXPECT_EQ(retry.wait_for(5s), std::future_status::ready);
    }
    cacheLock.unlock();

    EXPECT_EQ(allocHeader(original.get()).status, 0);
    EXPECT_EQ(allocHeader(retry.get()).status, -ESTALE);
    EXPECT_EQ(chunks->granted, std::vector<uint64_t>{1});
}

TEST_F(ChunkRegionTest, AnOldRunCannotJoinAnUnpublishedAllocationReply) {
    expectStaleAllocRetry(false);
}

TEST_F(ChunkRegionTest, AWaitingRetryCannotGetAnAllocationAfterItsRunEnds) {
    expectStaleAllocRetry(true);
}

TEST_F(ChunkRegionTest, ARetryChecksItsRunAfterLookingUpThePendingAllocation) {
    using namespace std::chrono_literals;

    auto pm = start();
    ASSERT_TRUE(claim(*pm, "e1").empty());
    TcpServer server(*pm, "127.0.0.1", 0);
    NodeAllocReq request{};
    request.size = kGranule;
    std::promise<void> pluginEntered;
    std::promise<void> pluginResume;
    auto resumeAlloc = pluginResume.get_future();
    chunks->duringAllocate = [&] {
        pluginEntered.set_value();
        resumeAlloc.wait();
    };

    auto allocate = [&] { return TcpServerTestPeer::alloc(server, request); };
    auto original = std::async(std::launch::async, allocate);
    const auto pluginStarted = pluginEntered.get_future().wait_for(5s);
    auto pendingLock = TcpServerTestPeer::lockPendingAllocs(server);
    auto *pendingMutex = pendingLock.mutex()->native_handle();
    std::promise<void> pendingLookupStarted;
    auto lookupStarted = pendingLookupStarted.get_future();
    auto retry = std::async(std::launch::async, [&] {
        mutexProbe = {pendingMutex, MutexEvent::BeforeLock, &pendingLookupStarted};
        return allocate();
    });
    EXPECT_EQ(lookupStarted.wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(claim(*pm, "e2").empty());
    pendingLock.unlock();
    const auto retryFinished = retry.wait_for(5s);
    pluginResume.set_value();

    EXPECT_EQ(pluginStarted, std::future_status::ready);
    EXPECT_EQ(retryFinished, std::future_status::ready);
    EXPECT_EQ(allocHeader(retry.get()).status, -ESTALE);
    EXPECT_EQ(allocHeader(original.get()).status, -ESTALE);
    EXPECT_EQ(chunks->granted, std::vector<uint64_t>{1});
    EXPECT_EQ(chunks->released, std::vector<uint64_t>{1});
}
