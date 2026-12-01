#pragma once

#include <memory>
#include <mutex>

#include "chunk_source.h"
#include "maru/chunk_provider.h"

namespace maru {

class PluginChunkSource final : public ChunkSource {
public:
    static std::unique_ptr<PluginChunkSource> load(const std::string &path,
                                                   const std::string &config);
    ~PluginChunkSource() override;

    int allocate(uint64_t size, Chunk &out) override;
    void release(uint64_t id) override;
    std::string status() override;
    uint64_t maxChunks() override;
    const std::string &path() const override { return path_; }

private:
    explicit PluginChunkSource(const std::string &path) : path_(path) {}

    const std::string path_;
    UniqueFd file_;
    void *library_{nullptr};
    const maru_chunk_provider_ops *ops_{nullptr};
    void *context_{nullptr};
    std::mutex mutex_;
};

}  // namespace maru
