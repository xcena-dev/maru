#pragma once

#include <cstdint>
#include <string>

#include "unique_fd.h"

namespace maru {

struct Chunk {
    uint64_t id{0};
    uint64_t size{0};
    UniqueFd fd;
};

class ChunkSource {
public:
    virtual ~ChunkSource() = default;

    virtual int allocate(uint64_t size, Chunk &out) = 0;
    virtual void release(uint64_t id) = 0;
    virtual std::string status() = 0;
    virtual uint64_t maxChunks() = 0;
    virtual const std::string &path() const = 0;
};

}  // namespace maru
