#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

#include "chunk_source.h"

struct cxlmem_client;

namespace maru {

class CxlmemChunkSource final : public ChunkSource {
public:
    CxlmemChunkSource(std::string socketPath, std::optional<uint64_t> poolId);
    ~CxlmemChunkSource() override;
    CxlmemChunkSource(const CxlmemChunkSource &) = delete;
    CxlmemChunkSource &operator=(const CxlmemChunkSource &) = delete;

    void connectAndLog();
    int allocate(uint64_t size, CxlChunk &out) override;
    void release(CxlChunk chunk) override;
    std::string status() override;
    std::optional<uint64_t> maxChunks();

private:
    int connectLocked();
    void disconnectLocked(const char *why);
    int allocateOnceLocked(uint64_t size, CxlChunk &out, bool &broken);

    std::mutex mu_;
    const std::string socketPath_;
    const std::optional<uint64_t> poolId_;
    cxlmem_client *client_{nullptr};
    uint64_t session_{0};
};

}  // namespace maru
