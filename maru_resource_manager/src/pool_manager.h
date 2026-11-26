#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "chunk_source.h"
#include "log.h"
#include "node_owners.h"
#include "region_holds.h"
#include "types.h"
#include "unique_fd.h"

namespace maru
{

struct Extent
{
    uint64_t offset;
    uint64_t length;
};

/// Max client_id length for fixed-size serialization (hostname:pid).
static constexpr size_t kMaxClientIdLen = 128;

static constexpr uint32_t kChunkPoolId = UINT32_MAX;

struct Allocation
{
    Handle handle;
    char clientId[kMaxClientIdLen];  // "hostname:pid" or "@node:<id>" — null-terminated
    uint64_t requestedSize;
    uint64_t allocLength;
    uint64_t nonce;       // Server-side nonce for auth token computation
    uint32_t poolId;      // Internal: pool reference for resource manager use
    uint64_t realOffset;  // Internal: actual offset within pool
};

struct PoolState
{
    uint32_t poolId;
    std::string devPath;
    std::string deviceUuid;  // UUID from device header (DEV_DAX only, empty for FS_DAX)
    uint64_t totalSize;
    uint64_t freeSize;
    uint64_t alignBytes;
    DaxType type;
    std::vector<Extent> freeList;
    // Runtime bounds from the device, never trusted from checkpoint metadata.
    uint64_t dataBegin{0};
    uint64_t dataEnd{0};
};

class MetadataStore;
class WalStore;
struct Ledger;
struct PoolRecord;
struct DeviceProbe;
struct DevicePlan;
class DeviceSlots;

/// Extract the dax_region index from a dev_dax device name ("dax3.7" -> 3).
///
/// The kernel names every dev_dax "dax<dax_region id>.<dev_dax id>", so this is
/// authoritative for every provider (pmem, CXL region, hmem) and, unlike parsing
/// the sysfs link target, does not depend on the device hierarchy layout.
/// Exposed for testing.
bool parseRegionIndexFromDaxName(const std::string &devName, uint32_t &outIndex);

/// True only for a sysfs DAX device bound to device_dax (not kmem/unbound).
bool isDeviceDaxBound(const std::string &sysfsDevicePath);

class PoolManager
{
    using SteadyClock = std::chrono::steady_clock;
    using SteadyClockPoint = SteadyClock::time_point;

public:
    explicit PoolManager(const std::string &stateDir, int gracePeriodSec = 30,
                         int nodeLeaseSec = 900, int holdGraceSec = 5);
    ~PoolManager();

    const std::string &stateDir() const { return stateDir_; }
    int gracePeriodSec() const { return gracePeriodSec_; }
    uint64_t nodeLeaseMs() const;
    /// The RM's own ID (rm_domain), set by loadPools.
    std::string rmId() const;
    uint32_t allocationCount() const;

    void setChunkSource(std::unique_ptr<ChunkSource> source);
    bool servesChunks() const { return chunkSource_ != nullptr; }
    void releaseRetiredChunks();
    int holdFd(const Handle &handle, const std::string &nodeId, const std::string &holder,
               UniqueFd &out);

    int loadPools();
    int rescanDevices();
    int alloc(uint64_t size, const std::string &clientId, Handle &out,
              std::string &devPath, std::string &deviceUuid,
              const std::string &daxPath, uint64_t &requestedSizeOut);

    /// Atomically verify auth token and free. Returns -EACCES on bad token.
    int verifyAndFree(const Handle &handle, const std::string &clientId);
    /// Atomically verify auth token and get device path. Returns -EACCES on bad token.
    int verifyAndGetPath(const Handle &handle, std::string &outPath);

    /// Region holds of remote agents (holder = node ID, instance = the agent
    /// process's epoch) and of processes that map a region (mapHold,
    /// nodeHold). A region freed while held drains: it stays out of the free
    /// list, and reads as freed, until its last hold is dropped.
    ///
    /// Verify the token as verifyAndGetPath, record the hold (replacing an
    /// older instance of the holder) and return the device path. -ENOENT if
    /// the region is absent or draining, -EINVAL for a bad name.
    int hold(const Handle &handle, const std::string &holder, const std::string &instance,
             std::string &outPath);
    /// Drop the holder's hold if it is this instance's. The token is verified
    /// as by hold (-EACCES); 0 if the region or the hold is gone.
    int unhold(const Handle &handle, const std::string &holder, const std::string &instance);
    /// Drop every hold of the holder made by another instance (that process
    /// and its registrations are gone).
    int resetHolds(const std::string &holder, const std::string &instance, uint32_t &dropped);
    /// A process (holder: a name of its own, unique to it) maps the region:
    /// verify the token and hold as `hold` does, recording the process's
    /// identity in `who` (host, boot, pid, start time, pid namespace; no node
    /// epoch), so that the reaper drops the hold once it sees that process
    /// gone. UNHOLD with instance = holder drops it. The path is returned
    /// only once the hold is durable.
    int mapHold(const Handle &handle, const std::string &holder, const HoldRecord &who,
                std::string &outPath);

    /// Node ownership (pool_nodes.cpp): a StorageService owns regions as its
    /// node, never reaped by the PID check or the grace period. Each request
    /// whose epoch is not the node's current run is -ESTALE (NODE_RENEW:
    /// -EKEYEXPIRED, lease expired, when the run is fenced or the node record
    /// is gone and no other run claimed the node since).
    struct NodeRegion
    {
        Handle handle;
        uint64_t requestedSize;
        std::string devPath;     // "" while the region's pool is not served
        std::string deviceUuid;
        std::vector<std::pair<std::string, HoldRecord>> holders;  // NODE_CLAIM, NODE_HOLDS
        bool fdAccess{false};
    };
    /// Make `epoch` the node's current run and list its regions. -ESTALE if
    /// the run has ended, -EEXIST if the node is bound to another host. A
    /// release still freeing the node's regions is finished first.
    int nodeClaim(const std::string &nodeId, const std::string &epoch, const std::string &host,
                  std::vector<NodeRegion> &regions);
    int nodeAlloc(const std::string &nodeId, const std::string &epoch, uint64_t size,
                  const std::string &daxPath, NodeRegion &out);
    int nodeFree(const Handle &handle, const std::string &nodeId, const std::string &epoch);
    int nodeRenew(const std::string &nodeId, const std::string &epoch);
    /// What NODE_RENEW would answer for this run (0, -ESTALE, -EKEYEXPIRED),
    /// without renewing the lease.
    int nodeRunStatus(const std::string &nodeId, const std::string &epoch);
    /// The node's regions with their holds, as NODE_CLAIM lists them. Read
    /// only: the lease is not renewed.
    int nodeHolds(const std::string &nodeId, const std::string &epoch,
                  std::vector<NodeRegion> &regions);
    /// Free every region of the node and forget it.
    int nodeRelease(const std::string &nodeId, const std::string &epoch, uint32_t &released);
    /// A process (holder: its name in this run, e.g. a worker incarnation)
    /// maps the node's region: hold it as HOLD does, recording who.nodeEpoch
    /// (the node's current run) and the process's identity. UNHOLD with
    /// instance = holder drops it.
    int nodeHold(const Handle &handle, const std::string &nodeId, const std::string &holder,
                 const HoldRecord &who, std::string &outPath);
    int nodeHold(const Handle &handle, const std::string &nodeId, const std::string &holder,
                 const HoldRecord &who, bool fdTransport, std::string &outPath,
                 UniqueFd &outFd);

    void getStats(std::vector<PoolState> &out);
    /// Lightweight check: returns true if at least one pool is loaded.
    bool hasPools() const;
    int getPathForHandle(const Handle &handle, std::string &outPath);
    bool hasExistingAllocations();

    /// Get device UUID for a given region. Returns empty string if not found.
    std::string getDeviceUuidForRegion(uint64_t regionId);

    void reapExpired(uint64_t &reapedCount);
    int checkpoint();

    /// Notify that a connection bound itself to this client_id (its first
    /// request that names one). Cancels the grace period timer.
    void clientConnected(const std::string &clientId);
    /// Notify that a connection bound to this client_id closed. The grace
    /// period timer starts only when it was the client's last one: a process
    /// shares one client_id across its connections, and it is still there
    /// while any of them is open.
    void clientDisconnected(const std::string &clientId);

    /// maru-rm-ctl commands. Each returns 0 or -errno and fills `out` with
    /// key=value lines, or with the reason on failure.
    int adminStatus(std::string &out);
    int adminAllocations(const std::string &device, std::string &out);
    /// Returned by adminExclude when the device is excluded (the RM no longer
    /// uses it) but the list is not on disk yet, so a power loss could undo it.
    static constexpr int kAdminIncomplete = 1;
    /// Stop using a device for good (e.g. to hand it to ROOF). Refused while
    /// any allocation on it is live. kAdminIncomplete until the list is on
    /// disk; calling it again retries the sync.
    int adminExclude(const std::string &device, std::string &out);
    /// How `include` may treat the device's identity.
    enum class IncludeMode
    {
        Judge,          // The normal rules (an excluded pool must have a record)
        Adopt,          // Accept the Maru header of an excluded device without a record
        Reinit,         // Start the pool over with a new UUID, even over a foreign header
        RestoreHeader,  // Write the recorded UUID back when the identity tags match
    };
    /// Use an excluded, refused or skipped device again.
    int adminInclude(const std::string &device, IncludeMode mode, std::string &out);
    /// Return one allocation whose owner the caller verified has exited.
    /// `force` skips the running-owner check (a PID reused after a reboot).
    int adminRelease(uint64_t regionId, bool confirmed, bool force, std::string &out);
    /// Return every allocation of a device's pool, without opening the device.
    int adminDiscard(const std::string &device, bool confirmed, bool force,
                     std::string &out);
    /// List a holder's holds; once the operator confirmed that node's agent
    /// is gone for good, drop them.
    int adminDropHolds(const std::string &holder, bool confirmed, std::string &out);
    /// List a node's regions; once the operator confirmed that its
    /// StorageService and workers no longer map them, free them and forget
    /// the node.
    int adminReleaseNode(const std::string &nodeId, bool confirmed, std::string &out);
    /// Zero all of an excluded device, header included. Runs without holding
    /// the pool lock; stops between chunks once `cancel` is set.
    int adminWipe(const std::string &device, bool confirmed, std::string &out,
                  const std::function<bool()> &cancelled = {});

private:
    friend class PoolManagerTestPeer;
    struct DeviceInfo
    {
        uint32_t poolId;
        std::string devPath;
        DaxType type;
    };

    int scanDevices(std::vector<DeviceInfo> &outDevices);
    // Read-only facts about one device (sysfs, header, identity tags). Runs
    // without mu_; failures are logged once per change of reason.
    int probeDevice(const DeviceInfo &dev, DeviceProbe &out);
    // Log a probe failure once per change, or the device's recovery.
    int reportProbe(const DeviceProbe &probe);
    int poolBuildFailed(const std::string &path, const char *stage, int error);
    // Suppress only identical failures; every scan still retries the device.
    std::map<std::string, std::pair<std::string, int>> failedDevices_;
    int getDeviceSize(const std::string &path, uint64_t &sizeOut);
    int loadPoolsLocked(std::unique_lock<std::mutex> &lock);

    // Recovery (pool_recovery.cpp)
    struct DecideContext;
    void decide(const DeviceProbe &probe, const PoolRecord &record,
                const DecideContext &ctx, DevicePlan &plan) const;
    // A local owner whose process is gone (or ran in an earlier boot).
    bool ownerGone(const Allocation &a) const;
    std::vector<Allocation> poolAllocations(uint32_t poolId) const;
    // Probe devices that are neither served nor excluded and decide what to
    // do with each. With a `target` (include), `mode` and `wasExcluded` apply
    // to it alone, and the caller acts only on its plan. Device and
    // state-file reads run with `lock` released.
    std::vector<DevicePlan> probeAndDecide(std::unique_lock<std::mutex> &lock,
                                           const std::vector<DeviceInfo> &devices,
                                           IncludeMode mode, bool wasExcluded, bool startup,
                                           const std::string &target = "");
    // Carry out plans: ledger, record and device writes, then publish. Device
    // writes run with `lock` released. Returns the first write error.
    int executePlans(std::unique_lock<std::mutex> &lock, std::vector<DevicePlan> &plans);
    void publishPlan(DevicePlan &plan);
    void markUnserved(const DevicePlan &plan);
    // Free list = data range minus the pool's allocations in the ledger.
    void rebuildFreeList(PoolState &pool) const;
    void loadBootMarker();
    int finishBootMarker();
    void recountClients();

    int checkpointLocked();
    void setCheckpointBlock(std::string reason);
    void removeOrphanFsDaxFiles(const PoolState &pool);
    bool isExcluded(const std::string &devPath) const;
    int checkExcludedFileLocked(std::string &out);

    void insertExtentSorted(PoolState &pool, uint64_t offset, uint64_t length);
    bool allocateFromPool(PoolState &pool, uint64_t size, Allocation &outAlloc);
    PoolState *findPoolById(uint32_t poolId);
    PoolState *findPoolByPath(const std::string &devPath);
    PoolState *findPoolForRegion(uint64_t regionId);
    // The path a client opens for the region (FS_DAX: its file).
    std::string regionPath(const PoolState &pool, uint64_t regionId) const;
    int allocLocked(uint64_t size, const std::string &owner, Handle &out, std::string &devPath,
                    std::string &deviceUuid, const std::string &daxPath,
                    uint64_t &requestedSizeOut);
    /// Free without auth token verification (internal use only).
    int free(const Handle &handle, const std::string &clientId);
    /// Core deallocation logic shared by free/verifyAndFree/reapExpired.
    /// A held region drains instead. Caller MUST hold mu_.
    int doFreeAllocation(uint64_t regionId);
    /// Log the free and return the range. Caller MUST hold mu_.
    int releaseAllocation(uint64_t regionId);
    void dropClientRef(const char *clientId);

    int verifyAndGetPathLocked(const Handle &handle, std::string &outPath);

    // Region holds (pool_holds.cpp). Caller MUST hold mu_.
    bool isHeld(uint64_t regionId) const { return holds_.count(regionId) != 0; }
    bool isDraining(uint64_t regionId) const { return draining_.count(regionId) != 0; }
    // " held_by=a,b draining" for maru-rm-ctl; "" for a plain allocation.
    std::string holdState(uint64_t regionId) const;
    // Rewrite the holds file. Nonzero: the file is unchanged, so the caller
    // undoes its change. Zero: the file has the new state, so memory keeps it
    // even if `syncRc` says the directory sync failed; a change that adds
    // protection then reports syncRc, one that removes it succeeds (a power
    // loss brings back the older file, which only holds more).
    int saveHoldsLocked(int &syncRc);
    // Record `hold` as the holder's hold of the region (replacing its earlier
    // one) and save. 0 once it is durable; -errno of the save with nothing
    // changed, or of the directory sync with the hold kept: the caller's
    // holder must not rely on it yet, and retries.
    int recordHoldLocked(uint64_t regionId, const std::string &holder, const HoldRecord &hold);
    // 0 once the holds file last renamed into place is known durable; else
    // sync the directory again and return the result. An idempotent request
    // (a retried HOLD or FREE) must not report success before this does.
    int confirmHoldsDurableLocked();
    // Read the holds file and drop records of regions not in the ledger,
    // counted in `stale`.
    int loadHoldsLocked(size_t &stale);
    // Free draining regions without holds; save the file if anything changed
    // or `save` is set. Returns the number freed.
    size_t finishDrainingLocked(bool save);
    // Drop the holds of processes known to be gone: on this host, in this boot
    // and pid namespace, process gone for holdGrace_ (or an earlier boot).
    void reapDeadHoldersLocked();
    enum class HolderFate { Unknown, Alive, Gone, EarlierBoot };
    HolderFate holderFate(const HoldRecord &hold) const;

    // Node ownership (pool_nodes.cpp). Caller MUST hold mu_.
    struct NodeState
    {
        std::string epoch;  // "" until claimed (regions found without a record)
        std::string host;   // "" until claimed: any host may claim
        SteadyClockPoint seen;
        bool fenced{false};     // No current run: its regions are being freed
        bool releasing{false};  // The run (epoch) has ended on disk too
    };
    // The node whose current run is `epoch`, or null.
    NodeState *currentNode(const std::string &nodeId, const std::string &epoch);
    // 0 for the node's current run, else -EKEYEXPIRED or -ESTALE (nodeRenew).
    int runStatusLocked(const std::string &nodeId, const std::string &epoch);
    // The node's regions (not draining) with their holds.
    std::vector<NodeRegion> nodeRegionsLocked(const std::string &nodeId);
    bool nodeOnThisHost(const char *clientId) const;
    // Save the node table (claimed nodes and ended runs); syncRc as
    // saveHoldsLocked.
    int saveNodesLocked(int &syncRc);
    // 0 once the table last renamed into place is durable, else sync again.
    int confirmNodesDurableLocked();
    // Read the table, then give in-memory records to node-owned regions
    // without one so that their lease frees them. A release the table shows
    // unfinished is finished by finishReleasesLocked.
    int loadNodesLocked();
    // Finish the releases the table shows unfinished; a failed one is left
    // to the reaper.
    void finishReleasesLocked();
    // End the node's run durably ("releasing"), then free (held: drain)
    // every region of the node and forget it. Stops at the first failure,
    // leaving the node releasing for a retry.
    int releaseNodeLocked(const std::string &nodeId, uint32_t &released);
    void expireNodeLeasesLocked();
    // Record `epoch` among the node's ended runs.
    void endRunLocked(const std::string &nodeId, const std::string &epoch);
    bool runEndedLocked(const std::string &nodeId, const std::string &epoch) const;
    // The node's ended runs, to put back with restoreEndedLocked.
    std::vector<std::string> endedRunsOf(const std::string &nodeId) const;
    void restoreEndedLocked(const std::string &nodeId, std::vector<std::string> runs);

    int nodeAllocChunk(const std::string &nodeId, const std::string &epoch, uint64_t size,
                       NodeRegion &out);
    int addChunkRegionLocked(const std::string &nodeId, const std::string &epoch,
                             uint64_t size, CxlChunk &chunk, NodeRegion &out);
    int dupChunkFdLocked(uint64_t regionId, UniqueFd &out);
    void retireChunkLocked(uint64_t regionId);
    std::set<std::string> dropChunkRegionsLocked();
    int endRunsLocked(const std::set<std::string> &nodeIds);

    mutable std::mutex mu_;
    std::string stateDir_;
    int gracePeriodSec_;
    std::vector<PoolState> pools_;
    uint64_t opCount_{0};
    uint64_t checkpointInterval_{100};
    // Empty when checkpoints are allowed; set until recovery completes.
    std::string checkpointBlock_{"recovery has not completed"};
    std::chrono::steady_clock::time_point nextSkippedCheckpointLog_{};

    // Devices that are present but not served, with the reason (status).
    enum class DeviceState { Refused, Skipped, Busy };
    struct UnservedDevice
    {
        uint32_t poolId;
        DaxType type;
        DeviceState state;
        std::string reason;
        size_t live{0};
        size_t ownersAlive{0};
    };
    std::map<std::string, UnservedDevice> unserved_;
    // One operation per device at a time; shared with detached I/O threads.
    std::shared_ptr<DeviceSlots> slots_;
    // Local owners recorded in an earlier boot are gone (startup only).
    bool previousBoot_{false};
    // Write retries after a failed device or record write.
    std::map<std::string, std::pair<SteadyClockPoint, int>> retryAfter_;
    // Resets that wrote an archive copy in this run (no copy on retry).
    std::set<uint32_t> archivedResets_;
    std::string bootIdPath_{"/proc/sys/kernel/random/boot_id"};
    std::string bootIdNow_;
    int deviceIoTimeoutMs_{10000};
    // Devices handed to another owner (daxN.M): never opened or registered.
    std::set<std::string> excluded_;
    // -errno while the last list renamed into place has not been synced: a
    // power loss could bring the previous list back, so no excluded device
    // may be handed over yet. 0 once the list is durable.
    int excludedSyncRc_{0};

    std::unique_ptr<MetadataStore> metadata_;
    std::unique_ptr<WalStore> wal_;
    uint64_t alignBytes_{2ULL << 20};  // 2 MiB

    // Global allocation tracking by regionId
    std::map<uint64_t, Allocation> allocations_;
    // Holds of remote agents and of mapping processes: region -> holder ->
    // hold. Every region here is in allocations_.
    RegionHolds holds_;
    // Freed while held: still in allocations_, so its range stays out of the
    // free list and survives a restart, but freed for everyone else.
    std::set<uint64_t> draining_;
    // -errno while the last holds file renamed into place is not synced.
    int holdsSyncRc_{0};
    // (region, holder) -> when its process was first seen gone.
    std::map<std::pair<uint64_t, std::string>, SteadyClockPoint> holdGoneSince_;
    std::chrono::milliseconds holdGrace_;
    uint64_t ownPidNs_{0};
    std::map<std::string, NodeState> nodes_;
    EndedRuns endedRuns_;
    int nodesSyncRc_{0};
    std::chrono::milliseconds nodeLease_;
    std::string rmId_;
    std::unique_ptr<ChunkSource> chunkSource_;
    std::map<uint64_t, CxlChunk> chunks_;
    std::vector<CxlChunk> retiredChunks_;
    uint64_t nextRegionId_{1};

    // client_id → {pid, start_time} for reaper PID-reuse detection (in-memory only)
    // Only tracked for local clients (same hostname)
    std::map<pid_t, uint64_t> pidStartTimes_;
    // client_id allocation refcount for O(1) reaper cleanup
    std::map<std::string, uint32_t> clientAllocCounts_;

    // Open connections per client_id (in-memory only). A client is
    // disconnected once this reaches zero, not when any one of them closes.
    std::map<std::string, uint32_t> clientConnections_;
    // Disconnected clients pending reap after grace period.
    // Maps client_id -> time its last connection closed.
    std::map<std::string, SteadyClock::time_point> disconnectedClients_;
    // Expired clients whose free could not be logged; retried every pass.
    std::set<std::string> reapRetries_;

    // Rate-limited: the reaper retries failed frees every second.
    void logWalAppendFailure(const char *operation, int error);
    SteadyClock::time_point nextWalFailureLog_{};

};

}  // namespace maru
