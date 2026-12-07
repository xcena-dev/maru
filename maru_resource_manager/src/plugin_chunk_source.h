#pragma once

#include <memory>
#include <mutex>
#include <string_view>

#include "chunk_source.h"
#include "maru/allocator_plugin.h"

namespace maru {

class PluginChunkSource final : public ChunkSource {
public:
    static int select(const std::string &root, std::string_view directory, const std::string &name,
                      const std::string &config, std::unique_ptr<ChunkSource> &out);
    ~PluginChunkSource() override;

    int allocate(uint64_t size, Chunk &out) override;
    void release(uint64_t id) override;
    std::string status() override;
    uint64_t maxChunks() override;
    const std::string &path() const override { return path_; }

private:
    explicit PluginChunkSource(const std::string &path) : path_(path) {}
    static std::unique_ptr<PluginChunkSource> load(int directoryFd,
                                                   const std::string &directory,
                                                   const std::string &fileName);

    const std::string path_;
    UniqueFd file_;
    void *library_{nullptr};
    const maru_allocator_plugin_ops *ops_{nullptr};
    void *context_{nullptr};
    bool opened_{false};
    std::mutex mutex_;
};

}  // namespace maru
