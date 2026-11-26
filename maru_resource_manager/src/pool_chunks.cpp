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

void PoolManager::setChunkSource(std::unique_ptr<ChunkSource> source)
{
    chunkSource_ = std::move(source);
}

int PoolManager::nodeAllocChunk(const std::string &nodeId, const std::string &epoch,
                                uint64_t size, NodeRegion &out)
{
    if (size == 0 || size > kMaxChunkRegionBytes)
    {
        return -EINVAL;
    }
    {
        std::lock_guard<std::mutex> lock(mu_);
        NodeState *node = currentNode(nodeId, epoch);
        if (!node)
        {
            return -ESTALE;
        }
        node->seen = SteadyClock::now();
    }
    CxlChunk chunk;
    int rc = chunkSource_->allocate(size, chunk);
    if (rc != 0)
    {
        return rc;
    }
    if (!chunk.fd.valid() || chunk.size < size || chunk.size > kMaxChunkRegionBytes)
    {
        logf(LogLevel::Error, "cxlmemd granted chunk %llu of pool %llu with %llu bytes for %llu",
             static_cast<unsigned long long>(chunk.allocId),
             static_cast<unsigned long long>(chunk.poolId),
             static_cast<unsigned long long>(chunk.size), static_cast<unsigned long long>(size));
        rc = -EIO;
    }
    else
    {
        std::lock_guard<std::mutex> lock(mu_);
        rc = addChunkRegionLocked(nodeId, epoch, size, chunk, out);
    }
    if (rc != 0)
    {
        chunkSource_->release(std::move(chunk));
    }
    return rc;
}

int PoolManager::addChunkRegionLocked(const std::string &nodeId, const std::string &epoch,
                                      uint64_t size, CxlChunk &chunk, NodeRegion &out)
{
    NodeState *node = currentNode(nodeId, epoch);
    if (!node)
    {
        return -ESTALE;
    }
    if (nextRegionId_ == UINT64_MAX)
    {
        return -ENOMEM;
    }
    if (wal_->appendsDisabled())
    {
        checkpointLocked();
    }
    const std::string owner = nodeOwnerId(nodeId);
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
    logf(LogLevel::Info, "node %s: region %llu is cxlmemd chunk %llu of pool %llu (%llu bytes)",
         nodeId.c_str(), static_cast<unsigned long long>(a.handle.regionId),
         static_cast<unsigned long long>(chunk.allocId),
         static_cast<unsigned long long>(chunk.poolId), static_cast<unsigned long long>(chunk.size));
    allocations_[a.handle.regionId] = a;
    chunks_.emplace(a.handle.regionId, std::move(chunk));
    node->seen = SteadyClock::now();
    out = NodeRegion{a.handle, size, "", "", {}, true};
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

int PoolManager::holdFd(const Handle &handle, const std::string &nodeId,
                        const std::string &holder, UniqueFd &out)
{
    std::lock_guard<std::mutex> lock(mu_);
    auto it = allocations_.find(handle.regionId);
    if (it == allocations_.end())
    {
        return -ENOENT;
    }
    const Allocation &a = it->second;
    if (handle.authToken != computeAuthToken(handle, a.nonce, std::string(a.clientId)))
    {
        return -EACCES;
    }
    if (nodeOwnerId(nodeId) != a.clientId)
    {
        return -EPERM;
    }
    auto held = holds_.find(handle.regionId);
    if (held == holds_.end() || held->second.count(holder) == 0)
    {
        return -ENOENT;
    }
    return dupChunkFdLocked(handle.regionId, out);
}

void PoolManager::retireChunkLocked(uint64_t regionId)
{
    auto it = chunks_.find(regionId);
    if (it == chunks_.end())
    {
        return;
    }
    it->second.fd.reset();
    retiredChunks_.push_back(std::move(it->second));
    chunks_.erase(it);
}

void PoolManager::releaseRetiredChunks()
{
    std::vector<CxlChunk> retired;
    {
        std::lock_guard<std::mutex> lock(mu_);
        retired.swap(retiredChunks_);
    }
    for (auto &chunk : retired)
    {
        chunkSource_->release(std::move(chunk));
    }
}

std::set<std::string> PoolManager::dropChunkRegionsLocked()
{
    std::set<std::string> nodeIds;
    size_t dropped = 0;
    for (auto it = allocations_.begin(); it != allocations_.end();)
    {
        if (it->second.poolId != kChunkPoolId)
        {
            ++it;
            continue;
        }
        const std::string nodeId = nodeIdOfOwner(it->second.clientId);
        if (!nodeId.empty()) nodeIds.insert(nodeId);
        it = allocations_.erase(it);
        ++dropped;
    }
    if (dropped)
        logf(LogLevel::Warn,
             "%zu cxlmemd chunk region(s) of %zu node(s) are gone: cxlmemd takes chunks back "
             "when the RM's connection closes",
             dropped, nodeIds.size());
    return nodeIds;
}

int PoolManager::endRunsLocked(const std::set<std::string> &nodeIds)
{
    for (const auto &nodeId : nodeIds)
    {
        auto it = nodes_.find(nodeId);
        if (it == nodes_.end() || it->second.epoch.empty() || it->second.releasing) continue;
        const NodeState before = it->second;
        std::vector<std::string> endedBefore = endedRunsOf(nodeId);
        endRunLocked(nodeId, before.epoch);
        it->second.fenced = it->second.releasing = true;
        int syncRc = 0;
        const int rc = saveNodesLocked(syncRc);
        if (rc != 0)
        {
            it->second = before;
            restoreEndedLocked(nodeId, std::move(endedBefore));
            return rc;
        }
        logf(LogLevel::Warn, "node %s: run %s ended, its cxlmemd regions are gone",
             nodeId.c_str(), before.epoch.c_str());
    }
    return 0;
}

}  // namespace maru
