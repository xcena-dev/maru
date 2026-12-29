# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Maru Protocol - Message definitions for RPC communication.

This module defines the protocol for communication between Maru
clients and the MaruServer using binary format (MessagePack).

Binary Format::

    [Header (16 bytes)] [Payload (MessagePack encoded)]

See docs/protocol.md for full specification.
"""

import struct
from dataclasses import dataclass, field
from enum import IntEnum, IntFlag, unique

from maru_shm.types import MaruHandle

from .storage_types import (
    AccessHints,
    BlockRequest,
    CloseMode,
    ExitCause,
    ItemOutcome,
    ItemResult,
    Key,
    KeyLocation,
    Location,
    MissReason,
    OpRef,
    OrphanWorker,
    PoolInfo,
    PoolKind,
    PoolUsage,
    RmDomain,
    SessionRole,
    Status,
    WorkerRef,
)

# =============================================================================
# Protocol Constants
# =============================================================================

PROTOCOL_MAGIC = 0xCF00  # "CF" for Maru-Frame
PROTOCOL_VERSION = 1
HEADER_SIZE = 16
HEADER_FORMAT = "!HBBBBBBII"  # network byte order, big-endian
# Layout: magic(2) + version(1) + msg_type(1) + flags(1) + reserved(3) + seq(4) + len(4)


# =============================================================================
# Message Types
# =============================================================================


@unique
class MessageType(IntEnum):
    """Message type codes for the protocol."""

    # Allocation Management (0x01 - 0x0F)
    REQUEST_ALLOC = 0x01
    RETURN_ALLOC = 0x03
    LIST_ALLOCATIONS = 0x04

    # KV Operations (0x10 - 0x1F)
    REGISTER_KV = 0x10
    LOOKUP_KV = 0x11
    EXISTS_KV = 0x12
    DELETE_KV = 0x13
    PIN_KV = 0x14
    UNPIN_KV = 0x15

    # Batch Operations (0x20 - 0x2F)
    BATCH_REGISTER_KV = 0x20
    BATCH_LOOKUP_KV = 0x21
    BATCH_EXISTS_KV = 0x22
    BATCH_PIN_KV = 0x23
    BATCH_UNPIN_KV = 0x24

    # 0x30 reserved: removed storage-session protocol

    # Multi-storage (0x40 - 0x5F)
    NODE_OPEN = 0x40
    NODE_HEARTBEAT = 0x41
    NODE_CLOSE = 0x42
    NODE_RECOVER_LIST = 0x44
    WORKER_EXIT = 0x45
    ADMIN_DELETE = 0x46
    NODE_ORPHANS = 0x47
    WORKER_OPEN = 0x48
    WORKER_HEARTBEAT = 0x49
    WORKER_CLOSE = 0x4A
    NODE_OPEN_PART = 0x4B
    NODE_POOL_LIST = 0x4C
    NODE_POOL_ADD = 0x4D
    NODE_POOL_REMOVE = 0x4E
    PROBE = 0x50
    LOOKUP_AND_PIN = 0x51
    UNPIN = 0x52
    # 0x53: reserved; never reuse
    COMMIT = 0x58
    RETIRE = 0x59
    # 0x5B: reserved; never reuse
    # 0x5A: reserved (FINALIZE_MOVE)
    # 0x43, 0x5C, 0x5E, 0x5F: retired (NODE_REREGISTER, RELEASE_FINALIZER,
    # REGION_REQUEST, REGION_RETURN); never reuse them

    # Admin (0xF0 - 0xFF)
    GET_STATS = 0xF0
    HEARTBEAT = 0xF1
    REPORT_STATS = 0xF2
    GET_USAGE = 0xF3
    HANDSHAKE = 0xFE
    SHUTDOWN = 0xFF

    # Response flag (OR with request type)
    RESPONSE = 0x80

    @classmethod
    def is_response(cls, msg_type: int) -> bool:
        """Check if message type is a response."""
        return bool(msg_type & cls.RESPONSE)

    @classmethod
    def get_request_type(cls, msg_type: int) -> int:
        """Get the request type from a response type."""
        return msg_type & ~cls.RESPONSE


class MessageFlags(IntFlag):
    """Message flags bitmap (1 byte)."""

    NONE = 0x00
    BATCH = 0x01  # Batch request
    COMPRESSED = 0x02  # zstd compressed payload
    URGENT = 0x04  # Priority processing
    NO_REPLY = 0x08  # Fire-and-forget (no response expected)


# =============================================================================
# Message Header
# =============================================================================


@dataclass
class MessageHeader:
    """
    Protocol message header (16 bytes).

    Format (network byte order)::

        magic: 2 bytes - 0xCF00
        version: 1 byte - Protocol version (currently 1)
        msg_type: 1 byte - MessageType code
        flags: 1 byte - MessageFlags bitmap
        reserved: 3 bytes - Future use (set to 0)
        sequence: 4 bytes - Request/response matching
        payload_length: 4 bytes - Payload size in bytes
    """

    magic: int = PROTOCOL_MAGIC
    version: int = PROTOCOL_VERSION
    msg_type: int = 0
    flags: int = MessageFlags.NONE
    sequence: int = 0
    payload_length: int = 0

    def pack(self) -> bytes:
        """Pack header to bytes."""
        return struct.pack(
            HEADER_FORMAT,
            self.magic,
            self.version,
            self.msg_type,
            self.flags,
            0,
            0,
            0,  # reserved (3 bytes)
            self.sequence,
            self.payload_length,
        )

    @classmethod
    def unpack(cls, data: bytes) -> "MessageHeader":
        """Unpack header from bytes."""
        if len(data) < HEADER_SIZE:
            raise ValueError(f"Header too short: {len(data)} < {HEADER_SIZE}")
        values = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])
        return cls(
            magic=values[0],
            version=values[1],
            msg_type=values[2],
            flags=values[3],
            # values[4], [5], [6] are reserved
            sequence=values[7],
            payload_length=values[8],
        )

    def validate(self) -> bool:
        """Validate header fields."""
        return self.magic == PROTOCOL_MAGIC and self.version == PROTOCOL_VERSION


# =============================================================================
# Allocation Management Messages (0x01 - 0x0F)
# =============================================================================


@dataclass
class RequestAllocRequest:
    """REQUEST_ALLOC (0x01) - Request memory allocation."""

    instance_id: str
    size: int
    request_id: str | None = None


@dataclass
class RequestAllocResponse:
    """Response for REQUEST_ALLOC."""

    success: bool
    handle: MaruHandle | None = None
    error: str | None = None


@dataclass
class ReturnAllocRequest:
    """RETURN_ALLOC (0x03) - Return allocation to server."""

    instance_id: str
    region_id: int


@dataclass
class ReturnAllocResponse:
    """Response for RETURN_ALLOC."""

    success: bool
    error: str | None = None


@dataclass
class ListAllocationsRequest:
    """LIST_ALLOCATIONS (0x04) - List all active allocations."""

    exclude_instance_id: str | None = None


@dataclass
class ListAllocationsResponse:
    """Response for LIST_ALLOCATIONS."""

    success: bool
    allocations: list[MaruHandle] = field(default_factory=list)
    error: str | None = None


# =============================================================================
# KV Operations Messages (0x10 - 0x1F)
# =============================================================================


@dataclass
class RegisterKVRequest:
    """REGISTER_KV (0x10) - Register KV entry."""

    key: str  # chunk key string (e.g. CacheEngineKey.to_string())
    region_id: int  # Handle's region_id
    kv_offset: int  # offset within allocation
    kv_length: int  # KV data size


@dataclass
class RegisterKVResponse:
    """Response for REGISTER_KV."""

    success: bool
    is_new: bool = False  # True if newly registered


@dataclass
class LookupKVRequest:
    """LOOKUP_KV (0x11) - Lookup KV entry by key."""

    key: str


@dataclass
class LookupKVResponse:
    """Response for LOOKUP_KV."""

    found: bool
    handle: MaruHandle | None = None  # Original allocation handle (for mmap)
    kv_offset: int = 0  # Offset within allocation
    kv_length: int = 0  # KV data size


@dataclass
class ExistsKVRequest:
    """EXISTS_KV (0x12) - Check if KV entry exists."""

    key: str


@dataclass
class ExistsKVResponse:
    """Response for EXISTS_KV."""

    exists: bool


@dataclass
class DeleteKVRequest:
    """DELETE_KV (0x13) - Delete KV entry."""

    key: str


@dataclass
class DeleteKVResponse:
    """Response for DELETE_KV."""

    success: bool


@dataclass
class PinKVRequest:
    """PIN_KV (0x14) - Check if KV entry exists and pin it atomically.

    If the key exists, increments the entry's pin_count to protect it from
    eviction. This is an atomic operation to avoid race conditions between
    existence check and pinning.
    """

    key: str


@dataclass
class PinKVResponse:
    """Response for PIN_KV."""

    exists: bool


@dataclass
class UnpinKVRequest:
    """UNPIN_KV (0x15) - Unpin a KV entry.

    Decrements the entry's pin_count. When pin_count reaches 0, the entry
    becomes eligible for eviction again.
    """

    key: str


@dataclass
class UnpinKVResponse:
    """Response for UNPIN_KV."""

    success: bool


# =============================================================================
# Batch Operations Messages (0x20 - 0x2F)
# =============================================================================


@dataclass
class BatchKVEntry:
    """Single KV entry for batch operations."""

    key: str
    region_id: int
    kv_offset: int
    kv_length: int


@dataclass
class BatchRegisterKVRequest:
    """BATCH_REGISTER_KV (0x20) - Batch register KV entries."""

    entries: list[BatchKVEntry] = field(default_factory=list)


@dataclass
class BatchRegisterKVResponse:
    """Response for BATCH_REGISTER_KV."""

    success: bool
    results: list[bool] = field(default_factory=list)  # is_new for each entry


@dataclass
class BatchLookupKVRequest:
    """BATCH_LOOKUP_KV (0x21) - Batch lookup KV entries."""

    keys: list[str] = field(default_factory=list)


@dataclass
class LookupResult:
    """Single lookup result."""

    found: bool
    handle: MaruHandle | None = None
    kv_offset: int = 0
    kv_length: int = 0


@dataclass
class BatchLookupKVResponse:
    """Response for BATCH_LOOKUP_KV."""

    entries: list[LookupResult] = field(default_factory=list)


@dataclass
class BatchExistsKVRequest:
    """BATCH_EXISTS_KV (0x22) - Batch check KV existence (checks all keys)."""

    keys: list[str] = field(default_factory=list)


@dataclass
class BatchExistsKVResponse:
    """Response for BATCH_EXISTS_KV."""

    results: list[bool] = field(default_factory=list)


@dataclass
class BatchPinKVRequest:
    """BATCH_PIN_KV (0x23) - Batch check existence and pin (prefix-stop)."""

    keys: list[str] = field(default_factory=list)


@dataclass
class BatchPinKVResponse:
    """Response for BATCH_PIN_KV."""

    results: list[bool] = field(default_factory=list)


@dataclass
class BatchUnpinKVRequest:
    """BATCH_UNPIN_KV (0x24) - Batch unpin KV entries."""

    keys: list[str] = field(default_factory=list)


@dataclass
class BatchUnpinKVResponse:
    """Response for BATCH_UNPIN_KV."""

    results: list[bool] = field(default_factory=list)


# =============================================================================
# Admin Messages (0xF0 - 0xFF)
# =============================================================================


@dataclass
class GetStatsRequest:
    """GET_STATS (0xF0) - Request server statistics."""

    pass


@dataclass
class KVManagerStats:
    """KV manager statistics."""

    total_entries: int = 0
    total_size: int = 0


@dataclass
class AllocationManagerStats:
    """Allocation manager statistics."""

    num_allocations: int = 0
    total_allocated: int = 0
    active_clients: int = 0


@dataclass
class GetStatsResponse:
    """Response for GET_STATS."""

    kv_manager: KVManagerStats = field(default_factory=KVManagerStats)
    allocation_manager: AllocationManagerStats = field(
        default_factory=AllocationManagerStats
    )
    stats_manager: dict = field(default_factory=dict)
    # Shared CXL device capacity {"total_size", "free_size"} summed across
    # resource-manager pools; empty when the server omits it (older servers).
    cxl_pool: dict = field(default_factory=dict)


@dataclass
class GetUsageRequest:
    """GET_USAGE (0xF3) - Request per-instance CXL usage."""

    pass


@dataclass
class InstanceUsage:
    """Per-instance (owner_instance_id) CXL memory usage.

    ``allocated`` is the sum of region sizes the instance reserved;
    ``used`` is the sum of live KV bytes stored in those regions.
    Slack (allocated - used) is derived by the consumer.
    ``devices`` maps each DAX device path the instance holds regions on to the
    bytes it reserved there (sums to ``allocated``); empty from older servers.
    """

    instance_id: str
    regions: int = 0
    allocated: int = 0
    used: int = 0
    devices: dict[str, int] = field(default_factory=dict)


@dataclass
class GetUsageResponse:
    """Response for GET_USAGE.

    ``pool_total`` / ``pool_free`` are the shared device capacity reported
    by the resource manager (summed across pools); any instance can draw
    from the free space.
    """

    instances: list[InstanceUsage] = field(default_factory=list)
    pool_total: int = 0
    pool_free: int = 0


@dataclass
class HeartbeatRequest:
    """HEARTBEAT (0xF1) - Connection keepalive."""

    pass


@dataclass
class HeartbeatResponse:
    """Response for HEARTBEAT."""

    pass


@dataclass
class ReportStatsRequest:
    """REPORT_STATS (0xF2) - Client reports handler-side latency."""

    entries: list[dict] = field(default_factory=list)
    # Each entry: {"op_type": str, "result": str, "size": int, "latency_us": float}


@dataclass
class ReportStatsResponse:
    """Response for REPORT_STATS."""

    success: bool = True


@dataclass
class HandshakeRequest:
    """HANDSHAKE (0xFE) - Initial connection handshake."""

    client_version: int = PROTOCOL_VERSION
    instance_id: str | None = None
    node_id: str | None = None


@dataclass
class HandshakeResponse:
    """Response for HANDSHAKE."""

    success: bool
    server_version: int = PROTOCOL_VERSION
    rm_address: str | None = None
    error: str | None = None
    capabilities: list[str] = field(default_factory=list)
    server_epoch: str | None = None
    node_epoch: str | None = None
    pool_version: int = 0


@dataclass
class ShutdownRequest:
    """SHUTDOWN (0xFF) - Request server shutdown."""

    pass


@dataclass
class ShutdownResponse:
    """Response for SHUTDOWN."""

    success: bool


# =============================================================================
# Multi-storage Messages (0x40 - 0x5F)
# =============================================================================
# Session requests carry ``session`` and ``server_epoch``; state changes carry
# ``op`` (see OpRef). Response ``items`` follow the request's order.


@dataclass
class RecoverItem:
    key: Key
    location: Location
    logical_bytes: int
    pinned: bool


@dataclass
class CommitItem:
    key: Key
    location: Location
    logical_bytes: int


@dataclass
class NodeOpenRequest:
    """NODE_OPEN (0x40) - A StorageService opens its node session."""

    node_id: str
    node_epoch: str
    host_boot_id: str
    protocol: str
    renew: bool
    expected_server_epoch: str
    expected_node_epoch: str  # empty for an unregistered node
    capabilities: list[str] = field(default_factory=list)
    pools: list[PoolInfo] = field(default_factory=list)
    rm_domains: list[RmDomain] = field(default_factory=list)
    pid_ns: int = 0
    # Split OPEN commits the complete input identified by its digest.
    manifest: str = ""
    prior_version: int = 0


@dataclass
class NodeOpenPartRequest:
    header: NodeOpenRequest
    offset: int
    pool_count: int
    domain_count: int
    pools: list[PoolInfo] = field(default_factory=list)
    domains: list[RmDomain] = field(default_factory=list)
    quarantined: list[str] = field(default_factory=list)
    quarantine_count: int = 0


@dataclass
class NodeOpenPartResponse:
    status: Status
    error: str | None = None


@dataclass
class PoolRegistration:
    pool: PoolInfo
    registration: int
    adopted: bool


@dataclass
class NodePoolListRequest:
    node_id: str
    server_epoch: str
    node_epoch: str
    version: int
    offset: int


@dataclass
class NodePoolListResponse:
    status: Status
    error: str | None = None
    version: int = 0
    total: int = 0
    rows: list[PoolRegistration] = field(default_factory=list)
    complete: bool = False


@dataclass
class NodePoolAddRequest:
    session: str
    server_epoch: str
    node_epoch: str
    pool: PoolInfo
    op: OpRef
    # Quarantined at OPEN and since returned to the RM.
    released_pool: str = ""


@dataclass
class NodePoolAddResponse:
    status: Status
    error: str | None = None
    registration: int = 0


@dataclass
class NodePoolRemoveRequest:
    """Unregister an empty pool so the node can register it anew;
    ``with_keys``: or one whose keys nothing holds, along with them."""

    session: str
    server_epoch: str
    node_epoch: str
    pool_id: str
    registration: int
    op: OpRef
    with_keys: bool = False


@dataclass
class NodePoolRemoveResponse:
    status: Status
    error: str | None = None
    # A pinned or preserved key keeps the pool: nothing changed
    kept: bool = False


@dataclass
class NodeOpenResponse:
    status: Status
    error: str | None = None
    server_epoch: str = ""
    node_session: str = ""
    epoch_seq: int = 0
    heartbeat_s: float = 0.0
    session_ttl_s: float = 0.0
    adopted: list[PoolInfo] = field(default_factory=list)
    # Those of the request MaruServer accepted; none from an older server
    capabilities: list[str] = field(default_factory=list)
    orphans: list[OrphanWorker] = field(default_factory=list)
    next_cursor: str | None = None
    pool_registrations: dict[str, int] = field(default_factory=dict)
    pool_version: int = 0


@dataclass
class NodeOrphansRequest:
    """NODE_ORPHANS (0x47) - Pages of this session's orphan listing."""

    session: str
    server_epoch: str
    cursor: str | None = None


@dataclass
class NodeOrphansResponse:
    status: Status
    error: str | None = None
    orphans: list[OrphanWorker] = field(default_factory=list)
    next_cursor: str | None = None


@dataclass
class NodeHeartbeatRequest:
    """NODE_HEARTBEAT (0x41)."""

    session: str
    server_epoch: str
    usage: list[PoolUsage] = field(default_factory=list)
    memory_peer: tuple[str, str] | None = None  # connected node_id and node_epoch


@dataclass
class NodeHeartbeatResponse:
    status: Status
    error: str | None = None
    access: AccessHints = field(default_factory=AccessHints)
    blocks: list[BlockRequest] = field(default_factory=list)
    policy_version: int = 0


@dataclass
class NodeCloseRequest:
    """NODE_CLOSE (0x42)."""

    session: str
    server_epoch: str
    mode: CloseMode


@dataclass
class NodeCloseResponse:
    status: Status
    error: str | None = None


@dataclass
class NodeRecoverListRequest:
    """NODE_RECOVER_LIST (0x44) - Committed locations of an adopted pool."""

    session: str
    server_epoch: str
    pool_id: str
    cursor: str | None = None


@dataclass
class NodeRecoverListResponse:
    status: Status
    error: str | None = None
    items: list[RecoverItem] = field(default_factory=list)
    next_cursor: str | None = None


@dataclass
class WorkerExitRequest:
    """WORKER_EXIT (0x45) - A node reports workers it saw end."""

    session: str
    server_epoch: str
    op: OpRef
    workers: list[WorkerRef]
    cause: ExitCause


@dataclass
class WorkerExitResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class AdminDeleteRequest:
    """ADMIN_DELETE (0x46) - Remove keys through block requests to their
    nodes; idempotent, so no session or op."""

    items: list[Key]


@dataclass
class AdminDeleteResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class WorkerOpenRequest:
    """WORKER_OPEN (0x48).

    ``pid``/``pid_start`` are the node-view values from the ATTACH reply.
    """

    node_id: str
    node_epoch: str
    engine_id: str
    dp_index: int
    tp_rank: int
    pid: int
    pid_start: int
    incarnation: str
    namespace: str
    role: SessionRole
    protocol: str
    capabilities: list[str] = field(default_factory=list)


@dataclass
class WorkerOpenResponse:
    status: Status
    error: str | None = None
    server_epoch: str = ""
    worker_session: str = ""
    heartbeat_s: float = 0.0
    session_ttl_s: float = 0.0


@dataclass
class WorkerHeartbeatRequest:
    """WORKER_HEARTBEAT (0x49)."""

    session: str
    server_epoch: str


@dataclass
class WorkerHeartbeatResponse:
    status: Status
    error: str | None = None


@dataclass
class WorkerCloseRequest:
    """WORKER_CLOSE (0x4A) - Ends the session and releases its pins."""

    session: str
    server_epoch: str


@dataclass
class WorkerCloseResponse:
    status: Status
    error: str | None = None


@dataclass
class ProbeRequest:
    """PROBE (0x50) - Hit hints for the scheduler; no pin. With
    ``with_locations`` a HIT item names the location it found (a
    read hint's range), else none does."""

    session: str
    server_epoch: str
    items: list[Key]
    with_locations: bool = False


@dataclass
class ProbeResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class LookupAndPinRequest:
    """LOOKUP_AND_PIN (0x51): ``keys`` of ``namespace``."""

    session: str
    server_epoch: str
    op: OpRef
    namespace: str
    keys: list[str]


# LOOKUP_AND_PIN item results by code
LOOKUP_HIT = 0
LOOKUP_CODES: tuple[tuple[ItemResult, MissReason | None], ...] = (
    (ItemResult.HIT, None),
    (ItemResult.MISS, None),
    (ItemResult.MISS, MissReason.ABSENT),
    (ItemResult.MISS, MissReason.OFFLINE),
    (ItemResult.MISS, MissReason.BUSY),
    (ItemResult.MISS, MissReason.TIMEOUT),
    (ItemResult.MISS, MissReason.IO_ERROR),
    (ItemResult.REJECTED, None),
    (ItemResult.STALE, None),
)
_LOOKUP_CODE = {outcome: code for code, outcome in enumerate(LOOKUP_CODES)}


@dataclass(frozen=True)
class LookupPool:
    """The pool of LOOKUP_AND_PIN HITs, with its registration in its node run."""

    pool_id: str
    kind: PoolKind
    registration: int


@dataclass
class LookupAndPinResponse:
    """One entry per requested key in each column: ``codes`` (a byte, an
    index of LOOKUP_CODES); for a HIT, ``pools[pool_indexes[i]]``,
    ``offsets``, ``lengths``, ``generations``, ``allocation_ids`` and the
    read pin ``pin_ids`` ("" for none). Pool indexes are little-endian
    uint16, offsets, lengths and generations uint64; other entries hold 0
    or "". Columns that do not fit together are refused."""

    status: Status
    error: str | None = None
    pools: list[LookupPool] = field(default_factory=list)
    codes: bytes = b""
    pool_indexes: bytes = b""
    offsets: bytes = b""
    lengths: bytes = b""
    generations: bytes = b""
    allocation_ids: list[str] = field(default_factory=list)
    pin_ids: list[str] = field(default_factory=list)

    def __post_init__(self):
        n = len(self.codes)
        if (
            len(self.pool_indexes) != 2 * n
            or len(self.offsets) != 8 * n
            or len(self.lengths) != 8 * n
            or len(self.generations) != 8 * n
            or len(self.allocation_ids) != n
            or len(self.pin_ids) != n
        ):
            raise ValueError("LOOKUP_AND_PIN columns differ in length")
        if n and max(self.codes) >= len(LOOKUP_CODES):
            raise ValueError(f"LOOKUP_AND_PIN code {max(self.codes)} is unknown")
        pools = len(self.pools)
        indexes = struct.unpack(f"<{n}H", self.pool_indexes)
        hits = zip(self.codes, indexes, strict=True)
        if any(c == LOOKUP_HIT and i >= pools for c, i in hits):
            raise ValueError("a LOOKUP_AND_PIN HIT names no pool")

    @property
    def items(self) -> list[ItemOutcome]:
        """One ItemOutcome per key, built on each call."""
        answer = self.unpack()
        return [answer.outcome(i) for i in range(len(answer))]

    @classmethod
    def of(
        cls,
        items: list[ItemOutcome],
        status: Status = Status.OK,
        error: str | None = None,
    ) -> "LookupAndPinResponse":
        """The response carrying ``items`` (a HIT needs its location)."""
        answer = LookupAnswer()
        for item in items:
            answer.add(item)
        return answer.response(status, error)

    def unpack(self) -> "LookupAnswer":
        """The columns as Python values."""
        n = len(self.codes)
        answer = LookupAnswer()
        answer.pools = self.pools
        answer.codes = self.codes
        answer.pool_indexes = struct.unpack(f"<{n}H", self.pool_indexes)
        answer.offsets = struct.unpack(f"<{n}Q", self.offsets)
        answer.lengths = struct.unpack(f"<{n}Q", self.lengths)
        answer.generations = struct.unpack(f"<{n}Q", self.generations)
        answer.allocation_ids = self.allocation_ids
        answer.pin_ids = self.pin_ids
        return answer


class LookupAnswer:
    """LOOKUP_AND_PIN items by column: built by MaruServer
    (``add_hit``/``add``, then ``response``) or unpacked from a response."""

    __slots__ = (
        "pools",
        "codes",
        "pool_indexes",
        "offsets",
        "lengths",
        "generations",
        "allocation_ids",
        "pin_ids",
        "_pool_index",
    )

    def __init__(self):
        self.pools: list[LookupPool] = []
        self.codes = bytearray()
        self.pool_indexes: list[int] | tuple[int, ...] = []
        self.offsets: list[int] | tuple[int, ...] = []
        self.lengths: list[int] | tuple[int, ...] = []
        self.generations: list[int] | tuple[int, ...] = []
        self.allocation_ids: list[str] = []
        self.pin_ids: list[str] = []
        self._pool_index: dict[tuple[str, PoolKind, int], int] = {}

    def __len__(self) -> int:
        return len(self.codes)

    def add_hit(self, location: Location, registration: int, pin_id: str) -> None:
        pool = (location.pool_id, location.kind, registration)
        index = self._pool_index.get(pool)
        if index is None:
            index = self._pool_index[pool] = len(self.pools)
            self.pools.append(LookupPool(*pool))
        self.codes.append(LOOKUP_HIT)
        self.pool_indexes.append(index)
        self.offsets.append(location.offset)
        self.lengths.append(location.length)
        self.generations.append(location.generation)
        self.allocation_ids.append(location.allocation_id)
        self.pin_ids.append(pin_id)

    def add(self, item: ItemOutcome) -> None:
        if item.result == ItemResult.HIT:
            if item.location is None:
                raise ValueError("a LOOKUP_AND_PIN HIT needs its location")
            self.add_hit(item.location, item.pool_registration, item.pin_id or "")
        else:
            self.add_result(item.result, item.reason, item.pin_id or "")

    def add_result(
        self, result: ItemResult, reason: MissReason | None = None, pin_id: str = ""
    ) -> None:
        """An item other than a HIT."""
        self.codes.append(_LOOKUP_CODE[result, reason])
        self.pool_indexes.append(0)
        self.offsets.append(0)
        self.lengths.append(0)
        self.generations.append(0)
        self.allocation_ids.append("")
        self.pin_ids.append(pin_id)

    def response(
        self, status: Status = Status.OK, error: str | None = None
    ) -> LookupAndPinResponse:
        n = len(self.codes)
        return LookupAndPinResponse(
            status=status,
            error=error,
            pools=self.pools,
            codes=bytes(self.codes),
            pool_indexes=struct.pack(f"<{n}H", *self.pool_indexes),
            offsets=struct.pack(f"<{n}Q", *self.offsets),
            lengths=struct.pack(f"<{n}Q", *self.lengths),
            generations=struct.pack(f"<{n}Q", *self.generations),
            allocation_ids=self.allocation_ids,
            pin_ids=self.pin_ids,
        )

    def location(self, i: int) -> Location:
        pool = self.pools[self.pool_indexes[i]]
        return Location(
            pool.pool_id,
            self.allocation_ids[i],
            self.generations[i],
            self.offsets[i],
            self.lengths[i],
            pool.kind,
        )

    def outcome(self, i: int) -> ItemOutcome:
        result, reason = LOOKUP_CODES[self.codes[i]]
        if result != ItemResult.HIT:
            return ItemOutcome(result, reason=reason, pin_id=self.pin_ids[i] or None)
        return ItemOutcome(
            result,
            location=self.location(i),
            pin_id=self.pin_ids[i] or None,
            pool_registration=self.pools[self.pool_indexes[i]].registration,
        )

    def pins(self, hits_only: bool = False) -> list[str]:
        return [
            pin
            for code, pin in zip(self.codes, self.pin_ids, strict=True)
            if pin and (code == LOOKUP_HIT or not hits_only)
        ]


@dataclass
class UnpinRequest:
    """UNPIN (0x52) - Idempotent by pin_id."""

    session: str
    server_epoch: str
    pin_ids: list[str]


@dataclass
class UnpinResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class CommitRequest:
    """COMMIT (0x58) - An item that asks for a finalizer is REJECTED (none
    is kept here)."""

    session: str
    server_epoch: str
    op: OpRef
    items: list[CommitItem]


@dataclass
class CommitResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class RetireRequest:
    """RETIRE (0x59)."""

    session: str
    server_epoch: str
    op: OpRef
    items: list[KeyLocation]


@dataclass
class RetireResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


# =============================================================================
# Message Type Mapping
# =============================================================================

# Map message types to request/response classes
MESSAGE_CLASSES = {
    # Allocation Management
    MessageType.REQUEST_ALLOC: (RequestAllocRequest, RequestAllocResponse),
    MessageType.RETURN_ALLOC: (ReturnAllocRequest, ReturnAllocResponse),
    MessageType.LIST_ALLOCATIONS: (ListAllocationsRequest, ListAllocationsResponse),
    # KV Operations
    MessageType.REGISTER_KV: (RegisterKVRequest, RegisterKVResponse),
    MessageType.LOOKUP_KV: (LookupKVRequest, LookupKVResponse),
    MessageType.EXISTS_KV: (ExistsKVRequest, ExistsKVResponse),
    MessageType.DELETE_KV: (DeleteKVRequest, DeleteKVResponse),
    MessageType.PIN_KV: (PinKVRequest, PinKVResponse),
    MessageType.UNPIN_KV: (UnpinKVRequest, UnpinKVResponse),
    # Batch Operations
    MessageType.BATCH_REGISTER_KV: (BatchRegisterKVRequest, BatchRegisterKVResponse),
    MessageType.BATCH_LOOKUP_KV: (BatchLookupKVRequest, BatchLookupKVResponse),
    MessageType.BATCH_EXISTS_KV: (BatchExistsKVRequest, BatchExistsKVResponse),
    MessageType.BATCH_PIN_KV: (
        BatchPinKVRequest,
        BatchPinKVResponse,
    ),
    MessageType.BATCH_UNPIN_KV: (BatchUnpinKVRequest, BatchUnpinKVResponse),
    # Admin
    MessageType.GET_STATS: (GetStatsRequest, GetStatsResponse),
    MessageType.GET_USAGE: (GetUsageRequest, GetUsageResponse),
    MessageType.HEARTBEAT: (HeartbeatRequest, HeartbeatResponse),
    MessageType.REPORT_STATS: (ReportStatsRequest, ReportStatsResponse),
    MessageType.HANDSHAKE: (HandshakeRequest, HandshakeResponse),
    MessageType.SHUTDOWN: (ShutdownRequest, ShutdownResponse),
}

# Multi-storage messages, served by the Catalog; the legacy table knows
# their codes too
MS_MESSAGE_CLASSES = {
    MessageType.NODE_OPEN: (NodeOpenRequest, NodeOpenResponse),
    MessageType.NODE_OPEN_PART: (NodeOpenPartRequest, NodeOpenPartResponse),
    MessageType.NODE_POOL_LIST: (NodePoolListRequest, NodePoolListResponse),
    MessageType.NODE_POOL_ADD: (NodePoolAddRequest, NodePoolAddResponse),
    MessageType.NODE_POOL_REMOVE: (NodePoolRemoveRequest, NodePoolRemoveResponse),
    MessageType.NODE_ORPHANS: (NodeOrphansRequest, NodeOrphansResponse),
    MessageType.NODE_HEARTBEAT: (NodeHeartbeatRequest, NodeHeartbeatResponse),
    MessageType.NODE_CLOSE: (NodeCloseRequest, NodeCloseResponse),
    MessageType.NODE_RECOVER_LIST: (NodeRecoverListRequest, NodeRecoverListResponse),
    MessageType.WORKER_EXIT: (WorkerExitRequest, WorkerExitResponse),
    MessageType.ADMIN_DELETE: (AdminDeleteRequest, AdminDeleteResponse),
    MessageType.WORKER_OPEN: (WorkerOpenRequest, WorkerOpenResponse),
    MessageType.WORKER_HEARTBEAT: (WorkerHeartbeatRequest, WorkerHeartbeatResponse),
    MessageType.WORKER_CLOSE: (WorkerCloseRequest, WorkerCloseResponse),
    MessageType.PROBE: (ProbeRequest, ProbeResponse),
    MessageType.LOOKUP_AND_PIN: (LookupAndPinRequest, LookupAndPinResponse),
    MessageType.UNPIN: (UnpinRequest, UnpinResponse),
    MessageType.COMMIT: (CommitRequest, CommitResponse),
    MessageType.RETIRE: (RetireRequest, RetireResponse),
}
_overlap = set(MESSAGE_CLASSES) & set(MS_MESSAGE_CLASSES)
if _overlap:
    raise RuntimeError(f"message codes defined twice: {sorted(_overlap)}")
MESSAGE_CLASSES.update(MS_MESSAGE_CLASSES)
