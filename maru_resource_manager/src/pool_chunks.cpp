#include <fcntl.h>

#include <cerrno>
#include <cstdio>
#include <cstring>

#include "log.h"
#include "node_owners.h"
#include "pool_manager.h"
#include "util.h"
#include "wal.h"

namespace maru
{

static constexpr uint64_t kMaxChunkRegionBytes = 1ULL << 48;

int PoolManager::allocChunk(const std::string &owner, uint64_t ownerStartTime,
                            const std::string &epoch, uint64_t size, Handle &out)
{
    if (size == 0 || size > kMaxChunkRegionBytes)
    {
        return -EINVAL;
    }
    const std::string nodeId = nodeIdOfOwner(owner.c_str());
    if (!nodeId.empty())
    {
        std::lock_guard<std::mutex> lock(mu_);
        NodeState *node = currentNode(nodeId, epoch);
        if (!node)
        {
            return -ESTALE;
        }
        node->seen = SteadyClock::now();
    }
    releaseRetiredChunks();
    Chunk chunk;
    int rc = chunkSource_->allocate(size, chunk);
    if (rc != 0)
    {
        return rc;
    }
    if (!chunk.fd.valid() || chunk.size < size || chunk.size > kMaxChunkRegionBytes)
    {
        logf(LogLevel::Error, "plugin granted chunk %llu with %llu bytes for %llu",
             static_cast<unsigned long long>(chunk.id),
             static_cast<unsigned long long>(chunk.size), static_cast<unsigned long long>(size));
        rc = -EIO;
    }
    else
    {
        std::lock_guard<std::mutex> lock(mu_);
        NodeState *node = nodeId.empty() ? nullptr : currentNode(nodeId, epoch);
        rc = !nodeId.empty() && !node
                 ? -ESTALE
                 : addChunkRegionLocked(owner, ownerStartTime, node, size, chunk, out);
    }
    if (rc != 0)
    {
        chunk.fd.reset();
        chunkSource_->release(chunk.id);
    }
    return rc;
}

int PoolManager::addChunkRegionLocked(const std::string &owner, uint64_t ownerStartTime,
                                      NodeState *node, uint64_t size, Chunk &chunk, Handle &out)
{
    if (nextRegionId_ == UINT64_MAX)
    {
        return -ENOMEM;
    }
    if (wal_->appendsDisabled())
    {
        checkpointLocked();
    }
    Allocation a{};
    a.handle.regionId = nextRegionId_++;
    a.handle.offset = 0;
    a.handle.length = chunk.size;
    a.requestedSize = size;
    a.allocLength = chunk.size;
    a.nonce = generateNonce();
    a.poolId = kChunkPoolId;
    std::snprintf(a.clientId, sizeof(a.clientId), "%s", owner.c_str());
    a.handle.authToken = computeAuthToken(a.handle, a.nonce, owner);
    const int rc = wal_->appendAlloc(a);
    if (rc != 0)
    {
        logWalAppendFailure("allocation", rc);
        return rc;
    }
    const std::string label = node ? "node " + nodeIdOfOwner(a.clientId) : "client " + owner;
    logf(LogLevel::Info, "%s: region %llu is plugin chunk %llu (%llu bytes)",
         label.c_str(), static_cast<unsigned long long>(a.handle.regionId),
         static_cast<unsigned long long>(chunk.id), static_cast<unsigned long long>(chunk.size));
    allocations_[a.handle.regionId] = a;
    chunks_.emplace(a.handle.regionId, std::move(chunk));
    if (node) node->seen = SteadyClock::now();
    else addClientRefLocked(a.handle.regionId, owner, ownerStartTime);
    out = a.handle;
    if (++opCount_ % checkpointInterval_ == 0)
    {
        checkpointLocked();
    }
    return 0;
}

int PoolManager::dupChunkFdLocked(uint64_t regionId, UniqueFd &out)
{
    auto it = chunks_.find(regionId);
    if (it == chunks_.end() || !it->second.fd.valid())
    {
        return -ENOENT;
    }
    const int fd = ::fcntl(it->second.fd.get(), F_DUPFD_CLOEXEC, 0);
    if (fd < 0)
    {
        return -errno;
    }
    out.reset(fd);
    return 0;
}

void PoolManager::retireChunkLocked(uint64_t regionId)
{
    auto it = chunks_.find(regionId);
    if (it == chunks_.end())
    {
        return;
    }
    retiredChunks_.push_back(std::move(it->second));
    chunks_.erase(it);
}

void PoolManager::releaseRetiredChunks()
{
    std::lock_guard<std::mutex> releaseLock(retiredChunkReleaseMutex_);
    std::vector<Chunk> retired;
    {
        std::lock_guard<std::mutex> lock(mu_);
        retired.swap(retiredChunks_);
    }
    for (auto &chunk : retired)
    {
        chunk.fd.reset();
        chunkSource_->release(chunk.id);
    }
}

int PoolManager::dropChunkRegionsLocked(bool &dropped)
{
    bool endedRun = false;
    std::vector<uint64_t> lost;
    for (const auto &[id, allocation] : allocations_)
    {
        if (allocation.poolId != kChunkPoolId) continue;
        lost.push_back(id);
        if (isDraining(id)) continue;
        const std::string nodeId = nodeIdOfOwner(allocation.clientId);
        if (nodeId.empty()) continue;
        auto it = nodes_.find(nodeId);
        if (it == nodes_.end() || it->second.epoch.empty() || it->second.releasing) continue;
        endRunLocked(nodeId, it->second.epoch);
        it->second.fenced = it->second.releasing = true;
        endedRun = true;
        logf(LogLevel::Warn, "node %s: run %s ended, its plugin regions are gone",
             nodeId.c_str(), it->second.epoch.c_str());
    }
    if (endedRun)
    {
        int syncRc = 0;
        const int rc = saveNodesLocked(syncRc);
        if (rc != 0 || syncRc != 0) return rc != 0 ? rc : syncRc;
    }
    for (uint64_t id : lost)
    {
        allocations_.erase(id);
        holds_.erase(id);
        draining_.erase(id);
    }
    dropped = !lost.empty();
    return 0;
}

}  // namespace maru
