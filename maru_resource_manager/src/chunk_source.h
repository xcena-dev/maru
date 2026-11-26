#pragma once

#include <cstdint>
#include <string>

#include "unique_fd.h"

namespace maru {

struct CxlChunk {
    uint64_t poolId{0};
    uint64_t allocId{0};
    uint32_t generation{0};
    uint64_t size{0};
    uint64_t session{0};
    UniqueFd fd;
};

class ChunkSource {
public:
    virtual ~ChunkSource() = default;

    virtual int allocate(uint64_t size, CxlChunk &out) = 0;
    virtual void release(CxlChunk chunk) = 0;
    virtual std::string status() = 0;
};

}  // namespace maru
