#include "cxlmem_chunk_source.h"

#include <cxlmem/cxlmem.h>

#include <cerrno>
#include <vector>

#include "log.h"

namespace maru {

namespace {

std::vector<cxlmem_pool_info> listPools(cxlmem_client *client, cxlmem_status_t &status) {
    std::vector<cxlmem_pool_info> pools(CXLMEM_MAX_POOLS);
    uint32_t count = 0;
    status = cxlmem_pool_list(client, pools.data(), static_cast<uint32_t>(pools.size()), &count);
    pools.resize(status == CXLMEM_STATUS_OK ? count : 0);
    return pools;
}

int errnoOf(cxlmem_status_t status) {
    switch (status) {
    case CXLMEM_STATUS_OK: return 0;
    case CXLMEM_STATUS_BUSY: return -EAGAIN;
    case CXLMEM_STATUS_OUT_OF_CAPACITY:
    case CXLMEM_STATUS_QUOTA_EXCEEDED: return -ENOMEM;
    case CXLMEM_STATUS_INVALID_ARGUMENT:
    case CXLMEM_STATUS_UNSUPPORTED: return -EINVAL;
    default: return -EIO;
    }
}

}  // namespace

CxlmemChunkSource::CxlmemChunkSource(std::string socketPath, std::optional<uint64_t> poolId)
    : socketPath_(std::move(socketPath)), poolId_(poolId) {}

CxlmemChunkSource::~CxlmemChunkSource() {
    std::lock_guard<std::mutex> lock(mu_);
    if (client_) cxlmem_close(client_);
}

int CxlmemChunkSource::connectLocked() {
    if (client_) return 0;
    cxlmem_client *client = nullptr;
    const cxlmem_status_t status = cxlmem_connect(socketPath_.c_str(), &client);
    if (status != CXLMEM_STATUS_OK) {
        logf(LogLevel::Warn, "cannot connect to cxlmemd at %s: %s", socketPath_.c_str(),
             cxlmem_status_name(status));
        return -EAGAIN;
    }
    client_ = client;
    ++session_;
    logf(LogLevel::Info, "connected to cxlmemd at %s (session %llu, %s)", socketPath_.c_str(),
         static_cast<unsigned long long>(session_),
         cxlmem_role(client_) == CXLMEM_ROLE_PROVIDER ? "provider" : "consumer");
    return 0;
}

void CxlmemChunkSource::disconnectLocked(const char *why) {
    if (!client_) return;
    logf(LogLevel::Error,
         "cxlmemd session %llu broke (%s): its chunks go back to cxlmemd once unmapped; "
         "their regions stay until freed",
         static_cast<unsigned long long>(session_), why);
    cxlmem_close(client_);
    client_ = nullptr;
}

void CxlmemChunkSource::connectAndLog() {
    std::string lines = status();
    while (!lines.empty() && lines.back() == '\n') lines.pop_back();
    logf(LogLevel::Info, "cxlmemd: %s", lines.c_str());
}

int CxlmemChunkSource::allocateOnceLocked(uint64_t size, CxlChunk &out, bool &broken) {
    broken = false;
    if (connectLocked() != 0) return -EAGAIN;
    cxlmem_status_t status = CXLMEM_STATUS_OK;
    const auto pools = listPools(client_, status);
    if (status == CXLMEM_STATUS_NOT_READY) {
        broken = true;
        return -EAGAIN;
    }
    if (status != CXLMEM_STATUS_OK) {
        logf(LogLevel::Warn, "cxlmemd pool list failed: %s", cxlmem_status_name(status));
        return errnoOf(status);
    }
    int result = -ENODEV;
    bool sawBusy = false, sawFull = false;
    for (const auto &pool : pools) {
        if (poolId_ && pool.pool_id != *poolId_) continue;
        if ((pool.capabilities & CXLMEM_CAP_CPU_MAPPABLE) == 0 || pool.granule < size) {
            result = -EINVAL;
            continue;
        }
        cxlmem_allocation a{};
        status = cxlmem_allocate(client_, pool.pool_id, pool.granule, 0, CXLMEM_CAP_CPU_MAPPABLE,
                                 &a);
        if (status == CXLMEM_STATUS_OK) {
            out.poolId = pool.pool_id;
            out.allocId = a.ref.id;
            out.generation = a.ref.generation;
            out.size = a.reserved_bytes;
            out.session = session_;
            out.fd.reset(a.map_fd);
            return 0;
        }
        if (status == CXLMEM_STATUS_NOT_READY) {
            broken = true;
            return -EAGAIN;
        }
        sawBusy |= status == CXLMEM_STATUS_BUSY;
        sawFull |= errnoOf(status) == -ENOMEM;
        result = errnoOf(status);
        logf(LogLevel::Debug, "cxlmemd pool %llu: allocate refused: %s",
             static_cast<unsigned long long>(pool.pool_id), cxlmem_status_name(status));
    }
    if (sawBusy) return -EAGAIN;
    if (sawFull) return -ENOMEM;
    return result;
}

int CxlmemChunkSource::allocate(uint64_t size, CxlChunk &out) {
    std::lock_guard<std::mutex> lock(mu_);
    for (int attempt = 0; attempt < 2; ++attempt) {
        bool broken = false;
        const int rc = allocateOnceLocked(size, out, broken);
        if (!broken) return rc;
        disconnectLocked("allocate");
    }
    return -EAGAIN;
}

void CxlmemChunkSource::release(CxlChunk chunk) {
    chunk.fd.reset();
    std::lock_guard<std::mutex> lock(mu_);
    if (!client_ || chunk.session != session_) {
        logf(LogLevel::Info,
             "cxlmemd chunk %llu of pool %llu belongs to ended session %llu: fd closed only",
             static_cast<unsigned long long>(chunk.allocId),
             static_cast<unsigned long long>(chunk.poolId),
             static_cast<unsigned long long>(chunk.session));
        return;
    }
    const cxlmem_status_t status =
        cxlmem_release(client_, cxlmem_allocation_ref{chunk.allocId, chunk.generation, 0});
    if (status == CXLMEM_STATUS_OK) return;
    if (status == CXLMEM_STATUS_PENDING) {
        logf(LogLevel::Info,
             "cxlmemd chunk %llu of pool %llu is still mapped; cxlmemd frees it once unmapped",
             static_cast<unsigned long long>(chunk.allocId),
             static_cast<unsigned long long>(chunk.poolId));
        return;
    }
    logf(LogLevel::Warn, "cxlmemd release of chunk %llu of pool %llu: %s",
         static_cast<unsigned long long>(chunk.allocId),
         static_cast<unsigned long long>(chunk.poolId), cxlmem_status_name(status));
    if (status == CXLMEM_STATUS_NOT_READY) disconnectLocked("release");
}

std::optional<uint64_t> CxlmemChunkSource::maxChunks() {
    std::lock_guard<std::mutex> lock(mu_);
    if (connectLocked() != 0) return std::nullopt;
    cxlmem_status_t status = CXLMEM_STATUS_OK;
    const auto pools = listPools(client_, status);
    if (status != CXLMEM_STATUS_OK) {
        if (status == CXLMEM_STATUS_NOT_READY) disconnectLocked("pool list");
        return std::nullopt;
    }
    uint64_t chunks = 0;
    for (const auto &pool : pools) {
        if (poolId_ && pool.pool_id != *poolId_) continue;
        if ((pool.capabilities & CXLMEM_CAP_CPU_MAPPABLE) == 0 || pool.granule == 0) continue;
        chunks += pool.capacity / pool.granule;
    }
    return chunks;
}

std::string CxlmemChunkSource::status() {
    std::lock_guard<std::mutex> lock(mu_);
    std::string out = "cxlmemd=" + socketPath_;
    if (connectLocked() != 0) return out + " state=down\n";
    cxlmem_status_t status = CXLMEM_STATUS_OK;
    const auto pools = listPools(client_, status);
    if (status != CXLMEM_STATUS_OK) {
        if (status == CXLMEM_STATUS_NOT_READY) disconnectLocked("pool list");
        return out + " state=error reason=" + cxlmem_status_name(status) + "\n";
    }
    out += " state=connected session=" + std::to_string(session_) + "\n";
    for (const auto &p : pools)
        out += "cxlmemd_pool=" + std::to_string(p.pool_id) +
               " granule=" + std::to_string(p.granule) +
               " capacity=" + std::to_string(p.capacity) +
               " free=" + std::to_string(p.free_bytes) +
               " pending=" + std::to_string(p.pending_bytes) +
               " quarantined=" + std::to_string(p.quarantined_bytes) +
               (poolId_ && p.pool_id != *poolId_ ? " unused" : "") + "\n";
    return out;
}

}  // namespace maru
