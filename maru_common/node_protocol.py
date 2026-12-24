# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""StorageService local protocol, between a node's workers and its StorageService.

Same header and MessagePack payload as MaruServer, over an AF_UNIX stream
socket. Only the ATTACH reply carries descriptors (memfds, SCM_RIGHTS), which
is why ZeroMQ is not used. Sockets are blocking without timeout; any framing
error means the connection must be closed. Each connection serializes its
sends with a lock (a reply and a NOTIFY may race).
"""

import array
import os
import selectors
import socket
import struct
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum, unique

from . import remote_protocol as peer
from .protocol import HEADER_SIZE, PROTOCOL_MAGIC, PROTOCOL_VERSION, MessageHeader
from .remote_protocol import TransferEnd
from .storage_types import (
    WORKER_RDMA_CAPABILITY,
    HintAction,
    ItemOutcome,
    Key,
    KeyLocation,
    Location,
    NotifyKind,
    OpRef,
    PoolDescriptor,
    ReadPeer,
    SessionRole,
    StagePeer,
    Status,
    WaitLevel,
    WriteAgent,
    WriteDomain,
)

DEFAULT_NODE_SOCKET = "/run/maru/node.sock"
MAX_NODE_PAYLOAD = 64 * 1024 * 1024
MAX_NODE_FDS = 16
NOTIFY_SEQUENCE = 0


@unique
class NodeMessageType(IntEnum):
    """Message codes of the StorageService local endpoint."""

    ATTACH = 0x01
    DETACH = 0x02
    CREDIT = 0x10
    CREDIT_RETURN = 0x11
    WRITE_DONE = 0x12
    ABORT = 0x13
    # 0x18, 0x19, 0x1A: reserved; never reuse
    HINT = 0x1B
    READ_JOIN = 0x1C
    STAGE = 0x1D
    SSD_WRITE = 0x1E
    REMOTE_STAGE = 0x1F
    UNSTAGE = 0x22
    LOCAL_PIN = 0x20
    LOCAL_UNPIN = 0x21
    # 0x28: retired (DRAIN_ACK); never reuse it
    UNMAP_ACK = 0x29
    MAP_ACK = 0x2A
    NOTIFY = 0x30
    PEERS = 0x31
    PEERS_PAGE = 0x32


# =============================================================================
# Records
# =============================================================================


@dataclass
class GroupLayout:
    """One KV cache group of the attaching worker."""

    object_bytes: int
    layout: str


@dataclass
class Budgets:
    """Node budgets in bytes, as resolved from the node config."""

    credit_max_bytes: int
    credit_total_max_bytes: int
    credit_refill_low: int
    credit_refill_high: int
    commit_pending_max_bytes: int
    transfer_reserve_bytes: dict[str, int] = field(default_factory=dict)


@dataclass
class TransferDefaults:
    """Transfer-mode defaults the node derives from its tiers. None keeps the
    connector's own default."""

    async_load: bool | None = None
    async_store: bool | None = None


@dataclass
class WriteDoneItem:
    key: Key
    credit: Location
    logical_bytes: int
    domain: WriteDomain | None = None
    end: TransferEnd = TransferEnd.DONE


# =============================================================================
# Messages
# =============================================================================


@dataclass(frozen=True)
class SsdOp:
    run: str
    origin: str
    staging_id: str
    seq: int


@dataclass
class StageItem:
    key: Key
    location: Location
    pin_id: str
    offset: int


@dataclass
class StageRequest:
    op: SsdOp
    items: list[StageItem]
    budget_ms: int


class StageEnd(StrEnum):
    DONE = "DONE"
    ERR = "ERR"
    CANCELLED = "CANCELLED"


@dataclass
class StageAnswer:
    end: StageEnd
    reason: str = ""


@dataclass
class StageResponse:
    status: Status
    op: SsdOp | None = None
    error: str | None = None
    items: list[StageAnswer] = field(default_factory=list)


@dataclass
class RemoteStageRequest:
    seq: int
    items: list[peer.StageItem]
    registration: int
    budget_ms: int
    unstage: list[peer.Unstaged] = field(default_factory=list)


@dataclass
class RemoteStageResponse:
    status: Status
    error: str | None = None
    op: int = 0
    known: bool = True
    items: list[peer.StageAnswer] = field(default_factory=list)


@dataclass
class UnstageRequest:
    items: list[peer.Unstaged]


@dataclass
class SsdWriteItem:
    key: Key
    credit: Location
    offset: int
    logical_bytes: int


@dataclass
class SsdWriteRequest:
    op: SsdOp
    items: list[SsdWriteItem]


@dataclass
class SsdWriteResponse:
    status: Status
    op: SsdOp | None = None
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass(frozen=True)
class SsdStaging:
    staging_id: str
    memfd: int
    size: int
    offset_align: int
    pool_id: str
    pool_generation: int
    timeout_s: float = 30.0
    max_frame_items: int = 1


@dataclass(frozen=True)
class SsdMapped:
    staging_id: str
    size: int


@dataclass
class AttachRequest:
    """ATTACH (0x01).

    ``pid``/``pid_start`` are the worker's own view; checked against SO_PEERCRED
    only when it shares the node's pid namespace. A probe (a vLLM scheduler)
    learns the node and MaruServer but gets no pool, credit or pin; its
    ``groups`` may be empty. ``step_objects``: how many objects the worker
    may store in one engine step, each taking one credit page (0: unknown);
    staging_load_slots adds the worker's concurrent load share.
    ``instance``: vLLM ``vllm_config.instance_id``, shared by its ranks;
    required for a worker requesting worker_rdma_v1.
    """

    engine_id: str
    dp_index: int
    tp_rank: int
    pid: int
    pid_start: int
    incarnation: str
    namespace: str
    groups: list[GroupLayout]
    protocol: str
    capabilities: list[str] = field(default_factory=list)
    role: SessionRole = SessionRole.WORKER
    step_objects: int = 0
    instance: str = ""
    staging_id: str = ""
    staging_load_slots: int = 0
    staging_slots: int = 0
    registered_staging: int = 0
    ssd_mapped: list[SsdMapped] = field(default_factory=list)
    ssd_report_seq: int = 0

    def __post_init__(self):
        if (
            self.role == SessionRole.WORKER
            and WORKER_RDMA_CAPABILITY in self.capabilities
            and not self.instance
        ):
            raise ValueError("instance is empty for worker_rdma_v1")


@dataclass
class WorkerStaging:
    size: int
    rdma_device: str
    timeout_s: float
    quarantine_max: int
    write_slots: int = 0


@dataclass
class AttachResponse:
    """A probe's reply has no pools and no budgets. ``capabilities``: those
    of the request this node serves."""

    status: Status
    error: str | None = None
    node_id: str = ""
    node_epoch: str = ""
    server: str = ""
    page_size: int = 0
    pools: list[PoolDescriptor] = field(default_factory=list)
    budgets: Budgets | None = None
    transfer_defaults: TransferDefaults = field(default_factory=TransferDefaults)
    local_pin: bool = False
    # Node-view identity of the worker, for WORKER_OPEN
    pid: int = 0
    pid_start: int = 0
    capabilities: list[str] = field(default_factory=list)
    peers: list[ReadPeer] = field(default_factory=list)
    staging: WorkerStaging | None = None
    initial_pool_cursor: int = 0
    local_refill_low: int | None = None
    ssd: SsdStaging | None = None
    ssd_frame_items: int = 0

    @property
    def remote_stage(self) -> StagePeer | None:
        return next((p.stage for p in self.peers if p.stage), None)

    @property
    def ssd_load_staging(self) -> SsdStaging | WorkerStaging | None:
        return self.ssd or (self.staging if self.remote_stage else None)


@dataclass
class ReadJoinRequest:
    """READ_JOIN (0x1C) - Register the worker's read agent, by name."""

    agent_name: str
    agent_metadata: bytes
    staging_bytes: int = 0
    write_slots: int = 0


@dataclass
class ReadJoinResponse:
    status: Status
    error: str | None = None
    staging_bytes: int = 0
    write_slots: int = 0


@dataclass
class Peers:
    """PEERS (0x31), sequence zero: replaces the current read peer list."""

    peers: list[ReadPeer]
    version: int | None = None


@dataclass
class PeerPageRequest:
    cursor: int
    version: int


@dataclass
class PeerPageResponse:
    status: Status
    error: str | None = None
    cursor: int = 0
    version: int = 0
    peers: list[ReadPeer] = field(default_factory=list)


@dataclass
class PeersAck:
    status: Status
    error: str | None = None


@dataclass
class DetachRequest:
    """DETACH (0x02) - Sent after every credit is back and copies are done.
    ``ssd_unmapped``: local SSD staging ids this worker has unmapped."""

    staging_released: bool = False
    ssd_unmapped: list[str] = field(default_factory=list)


@dataclass
class DetachResponse:
    status: Status
    error: str | None = None


@dataclass
class CreditRequest:
    """CREDIT (0x10). Skip local pools this worker could not map."""

    op: OpRef
    worker_session: str
    want_bytes: int
    unmapped_pools: list[str] = field(default_factory=list)
    store_demand: bool = False
    installed: int = 0
    installed_domain: WriteDomain | None = None
    demand_bytes: int = 0


@dataclass
class CreditResponse:
    status: Status
    error: str | None = None
    credits: list[Location] = field(default_factory=list)
    write_agent: WriteAgent | None = None
    space_limited: bool = False
    short_reason: str | None = None
    waiting: bool = False


@dataclass
class CreditReturnRequest:
    """CREDIT_RETURN (0x11) - Unused credit, also the answer to a return
    request."""

    credits: list[Location]
    grant_seq: int = 0


@dataclass
class CreditReturnResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class WriteDoneRequest:
    """WRITE_DONE (0x12) - Sent after the GPU copy (and flush) completed."""

    op: OpRef
    items: list[WriteDoneItem]
    wait: WaitLevel = WaitLevel.PUBLISHED


@dataclass
class WriteDoneResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class AbortRequest:
    """ABORT (0x13) - Sent after submitted GPU work on these pages drained."""

    op: OpRef
    credits: list[Location]


@dataclass
class AbortResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class HintRequest:
    """HINT (0x1B) - Read hints for the memory nodes, hint_v1 only; advice,
    answered before it is passed on. ``read_hint`` names ``ranges`` (memory
    node locations from PROBE with_locations) in read order, and
    ``read_batch_hint`` the ranges of one READ batch in read order (REJECTED
    unless the memory node takes it); ``read_hint_end`` and ``read_promote``
    name the request only. The write
    actions are REJECTED here (they ride on RESERVE)."""

    action: HintAction
    request: str
    ranges: list[Location] = field(default_factory=list)


@dataclass
class HintResponse:
    status: Status
    error: str | None = None


@dataclass
class LocalPinRequest:
    """LOCAL_PIN (0x20) - Answered with DISABLED."""

    items: list[KeyLocation] = field(default_factory=list)


@dataclass
class LocalPinResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class LocalUnpinRequest:
    """LOCAL_UNPIN (0x21) - Answered with DISABLED."""

    pin_ids: list[str] = field(default_factory=list)


@dataclass
class LocalUnpinResponse:
    status: Status
    error: str | None = None
    items: list[ItemOutcome] = field(default_factory=list)


@dataclass
class UnmapAckRequest:
    """UNMAP_ACK (0x29) - The pool's mapping and CUDA registration are gone."""

    pool_id: str
    pool_generation: int


@dataclass
class UnmapAckResponse:
    status: Status
    error: str | None = None


@dataclass
class Notify:
    """NOTIFY (0x30), StorageService to worker, no response.

    CREDIT_ROOM carries the approved target in bytes. CREDIT_RETURN asks for
    unused bytes. Pool notices identify a mapping to install or remove.
    """

    kind: NotifyKind
    bytes: int | None = None
    pool: PoolDescriptor | None = None
    pool_id: str | None = None
    pool_generation: int | None = None
    registration: int = 0
    node_epoch: str = ""
    cursor: int = 0
    grant_seq: int = 0
    error: str | None = None
    ssd_frame_items: int = 0


@dataclass
class MapAckRequest:
    incarnation: str
    node_epoch: str
    pool_id: str
    registration: int
    cursor: int
    installed: bool


@dataclass
class NotifyAck:
    """Placeholder; NOTIFY is never answered."""

    status: Status = Status.OK


NODE_MESSAGE_CLASSES = {
    NodeMessageType.REMOTE_STAGE: (RemoteStageRequest, RemoteStageResponse),
    NodeMessageType.UNSTAGE: (UnstageRequest, peer.UnstageResponse),
    NodeMessageType.STAGE: (StageRequest, StageResponse),
    NodeMessageType.SSD_WRITE: (SsdWriteRequest, SsdWriteResponse),
    NodeMessageType.READ_JOIN: (ReadJoinRequest, ReadJoinResponse),
    NodeMessageType.PEERS_PAGE: (PeerPageRequest, PeerPageResponse),
    NodeMessageType.PEERS: (Peers, PeersAck),
    NodeMessageType.ATTACH: (AttachRequest, AttachResponse),
    NodeMessageType.DETACH: (DetachRequest, DetachResponse),
    NodeMessageType.CREDIT: (CreditRequest, CreditResponse),
    NodeMessageType.CREDIT_RETURN: (CreditReturnRequest, CreditReturnResponse),
    NodeMessageType.WRITE_DONE: (WriteDoneRequest, WriteDoneResponse),
    NodeMessageType.ABORT: (AbortRequest, AbortResponse),
    NodeMessageType.HINT: (HintRequest, HintResponse),
    NodeMessageType.LOCAL_PIN: (LocalPinRequest, LocalPinResponse),
    NodeMessageType.LOCAL_UNPIN: (LocalUnpinRequest, LocalUnpinResponse),
    NodeMessageType.MAP_ACK: (MapAckRequest, NotifyAck),
    NodeMessageType.UNMAP_ACK: (UnmapAckRequest, UnmapAckResponse),
    NodeMessageType.NOTIFY: (Notify, NotifyAck),
}


# =============================================================================
# Framing over AF_UNIX stream sockets
# =============================================================================


class FrameError(ConnectionError):
    """The stream broke or carried a non-message; close the connection."""


class PeerClosedError(FrameError):
    """The peer closed the stream before the expected message arrived."""


class FrameHeaderError(FrameError):
    """A complete frame header was received but cannot be accepted."""

    def __init__(self, reason: str, header: MessageHeader):
        super().__init__(reason)
        self.header = header


def _check_frame(frame: bytes) -> None:
    if len(frame) < HEADER_SIZE:
        raise ValueError(f"frame shorter than a header: {len(frame)}")
    header = MessageHeader.unpack(frame)
    if header.payload_length != len(frame) - HEADER_SIZE:
        raise ValueError(
            f"header says {header.payload_length} payload bytes, frame has "
            f"{len(frame) - HEADER_SIZE}"
        )
    if header.payload_length > MAX_NODE_PAYLOAD:
        raise ValueError(f"message too large: {header.payload_length} bytes")


def send_frame(sock: socket.socket, frame: bytes, fds: Sequence[int] = ()) -> None:
    """Send one encoded message; ``fds`` ride on its first byte. Hold the send lock."""
    _check_frame(frame)
    if len(fds) > MAX_NODE_FDS:
        raise ValueError(f"too many descriptors: {len(fds)} > {MAX_NODE_FDS}")
    view = memoryview(frame)
    if fds:
        sent = socket.send_fds(sock, [view], list(fds))
        if sent <= 0:
            raise FrameError("connection closed while sending descriptors")
        view = view[sent:]
    if view:
        sock.sendall(view)


def send_frame_nowait(sock: socket.socket, frame: bytes) -> int:
    """Send what a socket with no timeout takes of one encoded message now
    (no descriptors); returns the bytes sent, 0 if it would wait. Reserve
    the stream until the rest is sent."""
    _check_frame(frame)
    try:
        return sock.send(frame, socket.MSG_DONTWAIT)
    except BlockingIOError:
        return 0


def send_frame_until(
    sock: socket.socket, frame: bytes, deadline: float, *, sent: int = 0
) -> None:
    """Finish sending a frame by the monotonic deadline. Keep ownership of the stream."""
    _check_frame(frame)
    view = memoryview(frame)[sent:]
    with selectors.PollSelector() as writable:
        writable.register(sock, selectors.EVENT_WRITE)
        while view:
            if time.monotonic() >= deadline:
                error = TimeoutError("remote send timed out")
                error.sent = len(frame) - len(view)  # bytes of this frame sent
                raise error
            try:
                sent = sock.send(view, socket.MSG_DONTWAIT)
            except BlockingIOError:
                writable.select(deadline - time.monotonic())
                continue
            if not sent:
                raise FrameError("connection closed during send")
            view = view[sent:]


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks = []
    while n:
        chunk = sock.recv(n)
        if not chunk:
            raise PeerClosedError("connection closed in the middle of a message")
        chunks.append(chunk)
        n -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket, max_fds: int = 0) -> tuple[bytes, list[int]] | None:
    """Receive one message and its descriptors; None at a clean EOF.

    More than ``max_fds`` descriptors are closed and refused (only the ATTACH
    reply may bring any). The caller owns the returned descriptors.
    """
    if not 0 <= max_fds <= MAX_NODE_FDS:
        raise ValueError(f"max_fds must be within 0..{MAX_NODE_FDS}, got {max_fds}")
    data, fds, flags = recv_frame_header(sock)
    try:
        frame = recv_frame_payload(sock, data, len(fds), flags, max_fds)
        if frame is not None:
            return frame, fds
    except BaseException:
        for fd in fds:
            _close_quietly(fd)
        raise
    for fd in fds:
        _close_quietly(fd)
    return None


def recv_frame_payload(sock, data, fd_count, flags, max_fds):
    """Read the rest of a frame. The caller owns the received descriptors."""
    if not data:
        return None
    if flags & socket.MSG_CTRUNC:
        raise FrameError("descriptors were truncated")
    if fd_count > max_fds:
        raise FrameError(f"{fd_count} descriptors where at most {max_fds} may come")
    if len(data) < HEADER_SIZE:
        data += _recv_exact(sock, HEADER_SIZE - len(data))
    header = MessageHeader.unpack(data)
    if header.magic != PROTOCOL_MAGIC:
        raise FrameHeaderError(
            f"not a maru message (magic 0x{header.magic:04X})", header
        )
    if header.version != PROTOCOL_VERSION:
        raise FrameHeaderError(
            f"protocol version {header.version}, this side speaks {PROTOCOL_VERSION}",
            header,
        )
    if header.payload_length > MAX_NODE_PAYLOAD:
        raise FrameHeaderError(
            f"message too large: {header.payload_length} bytes", header
        )
    payload = _recv_exact(sock, header.payload_length)
    return data + payload


def recv_frame_header(sock: socket.socket) -> tuple[bytes, list[int], int]:
    """Receive the initial header bytes and close-on-exec descriptors."""
    fds = array.array("i")
    data, ancdata, flags, _ = sock.recvmsg(
        HEADER_SIZE,
        socket.CMSG_SPACE(MAX_NODE_FDS * fds.itemsize),
        socket.MSG_CMSG_CLOEXEC,
    )
    for level, kind, payload in ancdata:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            fds.frombytes(payload[: len(payload) - (len(payload) % fds.itemsize)])
    return data, list(fds), flags


def _close_quietly(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


# struct ucred: pid_t pid; uid_t uid; gid_t gid
_UCRED = struct.Struct("iII")


def peer_credentials(sock: socket.socket) -> tuple[int, int, int]:
    """(pid, uid, gid) of the peer, in this pid namespace."""
    raw = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size)
    return _UCRED.unpack(raw)


def process_start_time(pid: int) -> int:
    """Start time of ``pid`` in clock ticks (/proc/<pid>/stat field 22)."""
    with open(f"/proc/{pid}/stat", "rb") as f:
        stat = f.read()
    # comm may hold spaces and ')': fields resume after the last ')'
    rest = stat[stat.rindex(b")") + 2 :].split()
    return int(rest[19])


def process_identity() -> tuple[str, int, int, int]:
    """(boot id, pid, start time, pid namespace inode) of this process, as the
    RM records a hold; "" or 0 where unknown."""
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            boot = f.read().strip()
    except OSError:
        boot = ""
    try:
        pid_ns = os.stat("/proc/self/ns/pid").st_ino
    except OSError:
        pid_ns = 0
    pid = os.getpid()
    return boot, pid, process_start_time(pid), pid_ns


def same_pid_namespace(pid: int) -> bool:
    """Whether ``pid`` lives in this process's pid namespace."""
    return os.stat(f"/proc/{pid}/ns/pid").st_ino == os.stat("/proc/self/ns/pid").st_ino
