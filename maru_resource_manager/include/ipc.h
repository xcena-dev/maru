#pragma once

#include <cstdint>

#include "types.h"

namespace maru {

static constexpr uint32_t kMagic = 0x4D415255; // 'MARU'
static constexpr uint16_t kVersion = 2;

/// How a client maps a region.
enum class AccessType : uint32_t {
  LOCAL  = 0,   // client opens device path directly + mmap (current)
  REMOTE = 1,   // reserved: RDMA or software-based remote memory access
  /// A plugin chunk with no path. Map at offset zero using the fd from
  /// MAP_HOLD_RESP (ordinary owner) or NODE_HOLD_RESP (node owner).
  /// GET_ACCESS, HOLD and mapping over TCP return -EOPNOTSUPP.
  FD     = 2,
};

/// Set this bit in AllocReq.reserved and MapHoldReq.reserved for FD regions.
/// Requires the RM's Unix socket. Leave the field zero for DAX.
static constexpr uint32_t kFdRequired = 1;

enum class MsgType : uint16_t {
  ALLOC_REQ = 1,
  ALLOC_RESP = 2,
  FREE_REQ = 3,
  FREE_RESP = 4,
  STATS_REQ = 5,
  STATS_RESP = 6,
  GET_ACCESS_REQ = 9,
  GET_ACCESS_RESP = 10,
  // Region holds of remote agents. An RM without them answers -ENOSYS.
  HOLD_REQ = 11,
  HOLD_RESP = 12,
  UNHOLD_REQ = 13,
  UNHOLD_RESP = 14,
  RESET_HOLDS_REQ = 15,
  RESET_HOLDS_RESP = 16,
  // Node ownership (a StorageService owns regions as its node). An RM
  // without it answers -ENOSYS.
  NODE_CLAIM_REQ = 17,
  NODE_CLAIM_RESP = 18,
  NODE_ALLOC_REQ = 19,
  NODE_ALLOC_RESP = 20,
  NODE_FREE_REQ = 21,
  NODE_FREE_RESP = 22,
  NODE_RENEW_REQ = 23,
  NODE_RENEW_RESP = 24,
  NODE_RELEASE_REQ = 25,
  NODE_RELEASE_RESP = 26,
  NODE_HOLD_REQ = 27,
  NODE_HOLD_RESP = 28,
  NODE_HOLDS_REQ = 29,
  NODE_HOLDS_RESP = 30,
  // A process holds a region it maps. An RM without it answers -ENOSYS.
  MAP_HOLD_REQ = 31,
  MAP_HOLD_RESP = 32,
  ERROR_RESP = 255
};

struct MsgHeader {
  uint32_t magic;
  uint16_t version;
  uint16_t type;
  uint32_t payloadLen;
};

/// FD requests must have an empty path. ALLOC_RESP gives the handle only.
struct AllocReq {
  uint64_t size;
  uint32_t daxPathLen;
  uint32_t reserved;
};

struct AllocResp {
  int32_t status;
  uint32_t accessType{0};
  Handle handle;
  uint64_t requestedSize;
};

struct FreeReq {
  Handle handle;
};

struct FreeResp {
  int32_t status;
};

struct GetAccessReq {
  Handle handle;
};

struct GetAccessResp {
  int32_t status;
  uint32_t pathLen;
  // Followed by: path bytes (pathLen), offset(u64), length(u64)
};

// A hold keeps a region's range out of use, even after its owner frees it,
// until every holder has unheld it. Each request below is followed by the
// holder bytes, the instance bytes, then client_id and request id as
// GET_ACCESS_REQ appends them.

/// Answered as GET_ACCESS (HOLD_RESP carries a GetAccessResp payload).
struct HoldReq {
  Handle handle;
  uint32_t holderLen;
  uint32_t instanceLen;
};

/// The handle proves the caller was given the region, as for HOLD_REQ.
struct UnholdReq {
  Handle handle;
  uint32_t holderLen;
  uint32_t instanceLen;
};

struct UnholdResp {
  int32_t status;
};

/// Drop every hold of the holder made by another instance. It carries no
/// handle: the RM trusts its network for it, as for ALLOC_REQ.
struct ResetHoldsReq {
  uint32_t holderLen;
  uint32_t instanceLen;
};

struct ResetHoldsResp {
  int32_t status;
  uint32_t dropped;
};

// Node requests. Each is followed by the node ID bytes, the epoch bytes (and
// for NODE_ALLOC the DAX path bytes), then client_id and request id as
// GET_ACCESS_REQ appends them. client_id is required: its host part binds the
// node, and with the request id it keys the retransmit cache.

/// NODE_CLAIM, NODE_RENEW, NODE_RELEASE and NODE_HOLDS.
struct NodeReq {
  uint32_t nodeIdLen;
  uint32_t epochLen;
};

/// Answered with an AllocResp payload (NODE_ALLOC_RESP), as ALLOC.
struct NodeAllocReq {
  uint64_t size;
  uint32_t nodeIdLen;
  uint32_t epochLen;
  uint32_t daxPathLen;
  uint32_t reserved;
};

/// Answered with a FreeResp payload (NODE_FREE_RESP).
struct NodeFreeReq {
  Handle handle;
  uint32_t nodeIdLen;
  uint32_t epochLen;
};

/// A process maps a node's region. Followed by the node ID, epoch, holder
/// (that process's name in this run) and boot ID bytes. pidStart is field 22 of
/// /proc/<pid>/stat, pidNs the inode of /proc/<pid>/ns/pid. Answered with a
/// GetAccessResp payload (NODE_HOLD_RESP), as HOLD. For an AccessType::FD
/// region the path is empty, the offset 0, and a successful reply on the
/// RM's Unix socket carries one fd of the region (SCM_RIGHTS) that the
/// process owns.
struct NodeHoldReq {
  Handle handle;
  uint32_t nodeIdLen;
  uint32_t epochLen;
  uint32_t holderLen;
  uint32_t bootIdLen;
  uint32_t pid;
  uint32_t reserved;
  uint64_t pidStart;
  uint64_t pidNs;
};

/// A process maps a region (a node's workers send NODE_HOLD instead, which
/// also checks the node's run). Followed by the holder (a name of that process, unique to it)
/// and boot ID bytes, then client_id (required: its host part is the
/// process's host) and request id. pid, pidStart and pidNs as in NodeHoldReq.
/// Answered with a GetAccessResp payload (MAP_HOLD_RESP), as HOLD; UNHOLD
/// with instance = holder drops the hold. For kFdRequired, a successful
/// reply carries one caller-owned fd (SCM_RIGHTS), as in NODE_HOLD_RESP.
struct MapHoldReq {
  Handle handle;
  uint32_t holderLen;
  uint32_t bootIdLen;
  uint32_t pid;
  uint32_t reserved;
  uint64_t pidStart;
  uint64_t pidNs;
};

/// Followed by the RM ID bytes, then numRegions NodeRegionInfo entries.
struct NodeClaimResp {
  int32_t status;
  uint32_t rmIdLen;
  uint64_t leaseMs;
  uint32_t numRegions;
  uint32_t reserved;
};

/// Followed by the device path bytes, the device UUID bytes (both empty
/// while the region's pool is not served, and for an AccessType::FD region),
/// then numHolders NodeHolderInfo.
struct NodeRegionInfo {
  Handle handle;
  uint64_t requestedSize;
  uint32_t pathLen;
  uint32_t uuidLen;
  uint32_t numHolders;
  uint32_t accessType; // AccessType: LOCAL or FD
};

/// One hold of the region. Followed by the holder, node epoch, host and boot
/// ID bytes; a remote agent's hold has only the holder.
struct NodeHolderInfo {
  uint32_t holderLen;
  uint32_t epochLen;
  uint32_t hostLen;
  uint32_t bootIdLen;
  uint32_t pid;
  uint32_t reserved;
  uint64_t pidStart;
  uint64_t pidNs;
};

/// -EKEYEXPIRED (lease expired): the run's lease ran out, or the node record
/// is gone (NODE_RELEASE or an admin release-node), and no other run claimed
/// the node since; the StorageService starts a new run and claims again.
/// -ESTALE: another run claimed the node.
struct NodeRenewResp {
  int32_t status;
  uint32_t reserved;
  uint64_t leaseMs;
};

/// The node's regions and their holds now, read only (no lease renewal).
/// Followed by numRegions NodeRegionInfo entries, as in NODE_CLAIM_RESP.
struct NodeHoldsResp {
  int32_t status;
  uint32_t numRegions;
};

struct NodeReleaseResp {
  int32_t status;
  uint32_t released;
};

/// STATS_REQ is empty or a uint32_t equal to kStatsIncludeAccessType.
/// Only the latter appends one uint32_t AccessType after all pool entries.
/// Older RMs ignore the request payload and omit the trailing field.
static constexpr uint32_t kStatsIncludeAccessType = 1;

struct StatsRespHeader {
  uint32_t numPools;
};

struct ErrorResp {
  int32_t status;
  uint32_t msgLen;
};

// Wire format uses little-endian byte order. On x86_64 this matches native
// layout, so structs can be memcpy'd directly. If porting to a big-endian
// architecture, all multi-byte fields must be byte-swapped before send/recv.
//
// Wire-format size assertions — must match Python maru_shm.ipc
static_assert(sizeof(MsgHeader) == 12, "MsgHeader must be 12 bytes");
static_assert(sizeof(AllocReq) == 16, "AllocReq must be 16 bytes");
static_assert(sizeof(AllocResp) == 48, "AllocResp must be 48 bytes");
static_assert(sizeof(FreeReq) == 32, "FreeReq must be 32 bytes (Handle)");
static_assert(sizeof(FreeResp) == 4, "FreeResp must be 4 bytes");
static_assert(sizeof(GetAccessReq) == 32, "GetAccessReq must be 32 bytes (Handle)");
static_assert(sizeof(GetAccessResp) == 8, "GetAccessResp must be 8 bytes (fixed part)");
static_assert(sizeof(HoldReq) == 40, "HoldReq must be 40 bytes (fixed part)");
static_assert(sizeof(UnholdReq) == 40, "UnholdReq must be 40 bytes (fixed part)");
static_assert(sizeof(UnholdResp) == 4, "UnholdResp must be 4 bytes");
static_assert(sizeof(ResetHoldsReq) == 8, "ResetHoldsReq must be 8 bytes (fixed part)");
static_assert(sizeof(ResetHoldsResp) == 8, "ResetHoldsResp must be 8 bytes");
static_assert(sizeof(NodeReq) == 8, "NodeReq must be 8 bytes (fixed part)");
static_assert(sizeof(NodeAllocReq) == 24, "NodeAllocReq must be 24 bytes (fixed part)");
static_assert(sizeof(NodeFreeReq) == 40, "NodeFreeReq must be 40 bytes (fixed part)");
static_assert(sizeof(NodeClaimResp) == 24, "NodeClaimResp must be 24 bytes (fixed part)");
static_assert(sizeof(NodeHoldReq) == 72, "NodeHoldReq must be 72 bytes (fixed part)");
static_assert(sizeof(MapHoldReq) == 64, "MapHoldReq must be 64 bytes (fixed part)");
static_assert(sizeof(NodeRegionInfo) == 56, "NodeRegionInfo must be 56 bytes (fixed part)");
static_assert(sizeof(NodeHolderInfo) == 40, "NodeHolderInfo must be 40 bytes (fixed part)");
static_assert(sizeof(NodeRenewResp) == 16, "NodeRenewResp must be 16 bytes");
static_assert(sizeof(NodeReleaseResp) == 8, "NodeReleaseResp must be 8 bytes");
static_assert(sizeof(NodeHoldsResp) == 8, "NodeHoldsResp must be 8 bytes (fixed part)");
static_assert(sizeof(StatsRespHeader) == 4, "StatsRespHeader must be 4 bytes");
static_assert(sizeof(ErrorResp) == 8, "ErrorResp must be 8 bytes");

} // namespace maru
