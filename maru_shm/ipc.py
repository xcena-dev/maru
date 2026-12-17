# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Binary IPC protocol for resource manager <-> client communication.

This protocol is used over TCP between the Maru Resource Manager
and MaruShmClient. It is separate from the maru RPC protocol in
maru_common/protocol.py which uses MessagePack over ZMQ.

Wire format::

    [MsgHeader (12 bytes)] [payload (variable)]
"""

import struct
from dataclasses import dataclass, field
from enum import IntEnum

from .types import (
    AccessType,
    DaxType,
    MaruHandle,
    MaruPoolInfo,
    NodeRegion,
    RegionHolder,
)

# Protocol constants
PROTOCOL_MAGIC = 0x4D415255  # 'MARU' in ASCII
PROTOCOL_VERSION = 2

# Maximum payload size (DoS prevention)
MAX_PAYLOAD_SIZE = 8192
FD_REQUIRED = 1


class MsgType(IntEnum):
    """IPC message types (resource manager <-> client)."""

    ALLOC_REQ = 1
    ALLOC_RESP = 2
    FREE_REQ = 3
    FREE_RESP = 4
    STATS_REQ = 5
    STATS_RESP = 6
    GET_ACCESS_REQ = 9
    GET_ACCESS_RESP = 10
    HOLD_REQ = 11
    HOLD_RESP = 12
    UNHOLD_REQ = 13
    UNHOLD_RESP = 14
    RESET_HOLDS_REQ = 15
    RESET_HOLDS_RESP = 16
    NODE_CLAIM_REQ = 17
    NODE_CLAIM_RESP = 18
    NODE_ALLOC_REQ = 19
    NODE_ALLOC_RESP = 20  # AllocResp payload
    NODE_FREE_REQ = 21
    NODE_FREE_RESP = 22  # FreeResp payload
    NODE_RENEW_REQ = 23
    NODE_RENEW_RESP = 24
    NODE_RELEASE_REQ = 25
    NODE_RELEASE_RESP = 26
    NODE_HOLD_REQ = 27
    NODE_HOLD_RESP = 28  # GetAccessResp payload
    NODE_HOLDS_REQ = 29  # NodeReq payload
    NODE_HOLDS_RESP = 30
    MAP_HOLD_REQ = 31
    MAP_HOLD_RESP = 32  # GetAccessResp payload
    ERROR_RESP = 255


# MsgHeader: magic(u32) + version(u16) + type(u16) + payload_len(u32) = 12 bytes
_HEADER_FORMAT = "<IHHI"
HEADER_SIZE = struct.calcsize(_HEADER_FORMAT)  # 12


@dataclass
class MsgHeader:
    """IPC message header (12 bytes).

    Wire layout (little-endian byte order)::

        magic:       4 bytes (0x4D415255)
        version:     2 bytes
        msg_type:    2 bytes (MsgType)
        payload_len: 4 bytes
    """

    magic: int = PROTOCOL_MAGIC
    version: int = PROTOCOL_VERSION
    msg_type: int = 0
    payload_len: int = 0

    def pack(self) -> bytes:
        """Pack header to 12 bytes."""
        return struct.pack(
            _HEADER_FORMAT,
            self.magic,
            self.version,
            self.msg_type,
            self.payload_len,
        )

    @classmethod
    def unpack(cls, data: bytes) -> "MsgHeader":
        """Unpack header from 12 bytes."""
        if len(data) < HEADER_SIZE:
            raise ValueError(f"Header too short: {len(data)} < {HEADER_SIZE}")
        magic, version, msg_type, payload_len = struct.unpack(
            _HEADER_FORMAT, data[:HEADER_SIZE]
        )
        return cls(
            magic=magic,
            version=version,
            msg_type=msg_type,
            payload_len=payload_len,
        )

    def validate(self) -> bool:
        """Validate header fields."""
        return self.magic == PROTOCOL_MAGIC and self.version == PROTOCOL_VERSION


# =============================================================================
# Request / Response payloads
# =============================================================================

# AllocReq: size(u64) + daxPathLen(u32) + reserved(u32) = 16 bytes
_ALLOC_REQ_FORMAT = "<QII"
_ALLOC_REQ_SIZE = struct.calcsize(_ALLOC_REQ_FORMAT)


@dataclass
class AllocReq:
    """Allocation request payload."""

    size: int = 0
    dax_path: str = ""  # "" = any pool
    reserved: int = 0
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        path_bytes = self.dax_path.encode("utf-8")
        fixed = struct.pack(
            _ALLOC_REQ_FORMAT, self.size, len(path_bytes), self.reserved
        )
        fixed += path_bytes  # pool path BEFORE client_id
        id_bytes = self.client_id.encode("utf-8")
        fixed += struct.pack("<H", len(id_bytes)) + id_bytes
        fixed += struct.pack("<Q", self.request_id)
        return fixed

    @classmethod
    def unpack(cls, data: bytes) -> "AllocReq":
        if len(data) < _ALLOC_REQ_SIZE:
            raise ValueError(f"AllocReq too short: {len(data)} < {_ALLOC_REQ_SIZE}")
        size, dax_path_len, reserved = struct.unpack(
            _ALLOC_REQ_FORMAT, data[:_ALLOC_REQ_SIZE]
        )
        off = _ALLOC_REQ_SIZE
        dax_path = ""
        if dax_path_len > 0:
            if off + dax_path_len > len(data):
                raise ValueError(
                    f"AllocReq dax_path truncated: need {dax_path_len} bytes at "
                    f"offset {off}, only {len(data) - off} available"
                )
            dax_path = data[off : off + dax_path_len].decode("utf-8")
            off += dax_path_len
        client_id = ""
        if off + 2 <= len(data):
            (id_len,) = struct.unpack("<H", data[off : off + 2])
            off += 2
            if id_len > 0 and off + id_len <= len(data):
                client_id = data[off : off + id_len].decode("utf-8")
                off += id_len
        request_id = 0
        if off + 8 <= len(data):
            (request_id,) = struct.unpack("<Q", data[off : off + 8])
        return cls(
            size=size,
            dax_path=dax_path,
            reserved=reserved,
            client_id=client_id,
            request_id=request_id,
        )


# AllocResp: status(i32) + accessType(u32) + Handle(32) + requested_size(u64) = 48 bytes
# accessType: an AccessType (LOCAL: open dax_path; FD: MAP_HOLD or NODE_HOLD gives an fd)
_ALLOC_RESP_FORMAT = "<iIQQQQQ"
_ALLOC_RESP_SIZE = struct.calcsize(_ALLOC_RESP_FORMAT)


@dataclass
class AllocResp:
    """Allocation response payload."""

    status: int = 0
    handle: MaruHandle | None = None
    requested_size: int = 0
    dax_path: str = ""
    device_uuid: str = ""
    access_type: int = AccessType.LOCAL

    def pack(self) -> bytes:
        h = self.handle or MaruHandle()
        fixed = struct.pack(
            _ALLOC_RESP_FORMAT,
            self.status,
            self.access_type,
            h.region_id,
            h.offset,
            h.length,
            h.auth_token,
            self.requested_size,
        )
        path_bytes = self.dax_path.encode("utf-8")
        path_header = struct.pack("<I", len(path_bytes))
        uuid_bytes = self.device_uuid.encode("utf-8")
        uuid_header = struct.pack("<H", len(uuid_bytes))
        return fixed + path_header + path_bytes + uuid_header + uuid_bytes

    @classmethod
    def unpack(cls, data: bytes) -> "AllocResp":
        if len(data) < _ALLOC_RESP_SIZE:
            raise ValueError(f"AllocResp too short: {len(data)} < {_ALLOC_RESP_SIZE}")
        vals = struct.unpack(_ALLOC_RESP_FORMAT, data[:_ALLOC_RESP_SIZE])
        status = vals[0]
        access_type = vals[1]
        handle = MaruHandle(
            region_id=vals[2], offset=vals[3], length=vals[4], auth_token=vals[5]
        )
        requested_size = vals[6]
        # Parse dax_path
        dax_path = ""
        offset = _ALLOC_RESP_SIZE
        if offset + 4 <= len(data):
            (path_len,) = struct.unpack("<I", data[offset : offset + 4])
            offset += 4
            if path_len > 0 and offset + path_len <= len(data):
                dax_path = data[offset : offset + path_len].decode("utf-8")
                offset += path_len
        # Parse device_uuid
        device_uuid = ""
        if offset + 2 <= len(data):
            (uuid_len,) = struct.unpack("<H", data[offset : offset + 2])
            offset += 2
            if uuid_len > 0 and offset + uuid_len <= len(data):
                device_uuid = data[offset : offset + uuid_len].decode("utf-8")
        return cls(
            status=status,
            handle=handle,
            requested_size=requested_size,
            dax_path=dax_path,
            device_uuid=device_uuid,
            access_type=access_type,
        )


# FreeReq: Handle(32) = 32 bytes
_FREE_REQ_FORMAT = "<QQQQ"
_FREE_REQ_SIZE = struct.calcsize(_FREE_REQ_FORMAT)


@dataclass
class FreeReq:
    """Free request payload."""

    handle: MaruHandle | None = None
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        h = self.handle or MaruHandle()
        fixed = h.pack()
        id_bytes = self.client_id.encode("utf-8")
        fixed += struct.pack("<H", len(id_bytes)) + id_bytes
        fixed += struct.pack("<Q", self.request_id)
        return fixed

    @classmethod
    def unpack(cls, data: bytes) -> "FreeReq":
        handle = MaruHandle.unpack(data)
        client_id = ""
        off = 32  # Handle size
        if off + 2 <= len(data):
            (id_len,) = struct.unpack("<H", data[off : off + 2])
            off += 2
            if id_len > 0 and off + id_len <= len(data):
                client_id = data[off : off + id_len].decode("utf-8")
                off += id_len
        request_id = 0
        if off + 8 <= len(data):
            (request_id,) = struct.unpack("<Q", data[off : off + 8])
        return cls(handle=handle, client_id=client_id, request_id=request_id)


# FreeResp: status(i32) = 4 bytes
_FREE_RESP_FORMAT = "<i"
_FREE_RESP_SIZE = struct.calcsize(_FREE_RESP_FORMAT)


@dataclass
class FreeResp:
    """Free response payload."""

    status: int = 0

    def pack(self) -> bytes:
        return struct.pack(_FREE_RESP_FORMAT, self.status)

    @classmethod
    def unpack(cls, data: bytes) -> "FreeResp":
        if len(data) < _FREE_RESP_SIZE:
            raise ValueError(f"FreeResp too short: {len(data)} < {_FREE_RESP_SIZE}")
        (status,) = struct.unpack(_FREE_RESP_FORMAT, data[:_FREE_RESP_SIZE])
        return cls(status=status)


# GetAccessReq: Handle(32) + optional client_id (u16 len + bytes)
@dataclass
class GetAccessReq:
    """Get access info request payload."""

    handle: MaruHandle | None = None
    client_id: str = ""

    def pack(self) -> bytes:
        h = self.handle or MaruHandle()
        fixed = h.pack()
        if self.client_id:
            id_bytes = self.client_id.encode("utf-8")
            fixed += struct.pack("<H", len(id_bytes)) + id_bytes
        return fixed

    @classmethod
    def unpack(cls, data: bytes) -> "GetAccessReq":
        handle = MaruHandle.unpack(data)
        client_id = ""
        offset = 32  # Handle size
        if len(data) > offset + 2:
            (id_len,) = struct.unpack_from("<H", data, offset)
            if id_len > 0 and offset + 2 + id_len <= len(data):
                client_id = data[offset + 2 : offset + 2 + id_len].decode("utf-8")
        return cls(handle=handle, client_id=client_id)


# GetAccessResp: status(i32) + pathLen(u32) + path + offset(u64) + length(u64)
_GET_ACCESS_RESP_HEADER_FORMAT = "<iI"
_GET_ACCESS_RESP_HEADER_SIZE = struct.calcsize(_GET_ACCESS_RESP_HEADER_FORMAT)


@dataclass
class GetAccessResp:
    """Get access info response — device path, offset, length.

    ``map_fd`` is not on the wire: MAP_HOLD or NODE_HOLD on the resource manager's Unix
    socket sets it to the region's fd (owned by the caller) for an
    ``AccessType.FD`` region, whose ``dax_path`` is empty and offset 0.
    """

    status: int = 0
    dax_path: str = ""
    device_uuid: str = ""
    offset: int = 0
    length: int = 0
    map_fd: int | None = field(default=None, compare=False)

    def pack(self) -> bytes:
        path_bytes = self.dax_path.encode("utf-8")
        header = struct.pack(
            _GET_ACCESS_RESP_HEADER_FORMAT, self.status, len(path_bytes)
        )
        tail = struct.pack("<QQ", self.offset, self.length)
        uuid_bytes = self.device_uuid.encode("utf-8")
        uuid_header = struct.pack("<H", len(uuid_bytes))
        return header + path_bytes + tail + uuid_header + uuid_bytes

    @classmethod
    def unpack(cls, data: bytes) -> "GetAccessResp":
        if len(data) < _GET_ACCESS_RESP_HEADER_SIZE:
            raise ValueError("GetAccessResp too short for header")
        status, path_len = struct.unpack(
            _GET_ACCESS_RESP_HEADER_FORMAT, data[:_GET_ACCESS_RESP_HEADER_SIZE]
        )
        off = _GET_ACCESS_RESP_HEADER_SIZE
        dax_path = ""
        if path_len > 0 and off + path_len <= len(data):
            dax_path = data[off : off + path_len].decode("utf-8")
            off += path_len
        offset = 0
        length = 0
        if off + 16 <= len(data):
            offset, length = struct.unpack("<QQ", data[off : off + 16])
            off += 16
        device_uuid = ""
        if off + 2 <= len(data):
            (uuid_len,) = struct.unpack("<H", data[off : off + 2])
            off += 2
            if uuid_len > 0 and off + uuid_len <= len(data):
                device_uuid = data[off : off + uuid_len].decode("utf-8")
        return cls(
            status=status,
            dax_path=dax_path,
            device_uuid=device_uuid,
            offset=offset,
            length=length,
        )


def _holder_tail(holder: str, instance: str, client_id: str, request_id: int) -> bytes:
    """Holder and instance bytes, then client_id (u16 len + bytes) and request_id."""
    id_bytes = client_id.encode("utf-8")
    return (
        holder.encode("ascii")
        + instance.encode("ascii")
        + struct.pack("<H", len(id_bytes))
        + id_bytes
        + struct.pack("<Q", request_id)
    )


# HoldReq: Handle(32) + holderLen(u32) + instanceLen(u32), then holder, instance,
# client_id and request_id. The response is a GetAccessResp (HOLD_RESP).
@dataclass
class HoldReq:
    """Check a handle like GET_ACCESS and record that ``holder`` registers it.

    The resource manager keeps a freed region's range out of use until every
    holder has sent UNHOLD for it.
    """

    handle: MaruHandle | None = None
    holder: str = ""
    instance: str = ""
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        h = self.handle or MaruHandle()
        return (
            h.pack()
            + struct.pack("<II", len(self.holder), len(self.instance))
            + _holder_tail(self.holder, self.instance, self.client_id, self.request_id)
        )


# UnholdReq: Handle(32) + holderLen(u32) + instanceLen(u32), then holder,
# instance, client_id and request_id. The response is a FreeResp-shaped status.
@dataclass
class UnholdReq:
    """``holder`` (this ``instance`` of it) no longer registers the region.

    The handle proves the request as it does for HOLD.
    """

    handle: MaruHandle | None = None
    holder: str = ""
    instance: str = ""
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        h = self.handle or MaruHandle()
        return (
            h.pack()
            + struct.pack("<II", len(self.holder), len(self.instance))
            + _holder_tail(self.holder, self.instance, self.client_id, self.request_id)
        )


# MapHoldReq: Handle(32) + holderLen(u32) + bootIdLen(u32) + pid(u32) +
# reserved(u32) + pidStart(u64) + pidNs(u64) = 64 bytes, then holder, boot ID,
# client_id and request_id. The response is a GetAccessResp (MAP_HOLD_RESP).
_MAP_HOLD_REQ_FORMAT = "<IIIIQQ"


@dataclass
class MapHoldReq:
    """Check a handle like GET_ACCESS and record that this process maps it.

    ``holder`` names the process (unique to it); UNHOLD with the holder as
    instance drops the hold. The resource manager keeps a freed region's range
    out of use until then, or until it sees the process gone: ``pid_start`` is
    field 22 of /proc/<pid>/stat, ``pid_ns`` the inode of /proc/<pid>/ns/pid,
    and the host is ``client_id``'s. Zero or empty means unknown.
    """

    handle: MaruHandle | None = None
    holder: str = ""
    boot_id: str = ""
    pid: int = 0
    pid_start: int = 0
    pid_ns: int = 0
    client_id: str = ""
    request_id: int = 0
    reserved: int = 0

    def pack(self) -> bytes:
        holder = self.holder.encode("utf-8")
        boot = self.boot_id.encode("utf-8")
        h = self.handle or MaruHandle()
        return (
            h.pack()
            + struct.pack(
                _MAP_HOLD_REQ_FORMAT,
                len(holder),
                len(boot),
                self.pid,
                self.reserved,
                self.pid_start,
                self.pid_ns,
            )
            + holder
            + boot
            + _client_tail(self.client_id, self.request_id)
        )


# ResetHoldsReq: holderLen(u32) + instanceLen(u32), then holder, instance,
# client_id and request_id.
@dataclass
class ResetHoldsReq:
    """Drop the holds of ``holder``'s other instances (they ended)."""

    holder: str = ""
    instance: str = ""
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        return struct.pack("<II", len(self.holder), len(self.instance)) + _holder_tail(
            self.holder, self.instance, self.client_id, self.request_id
        )


# ResetHoldsResp: status(i32) + dropped(u32) = 8 bytes
_RESET_HOLDS_RESP_FORMAT = "<iI"
_RESET_HOLDS_RESP_SIZE = struct.calcsize(_RESET_HOLDS_RESP_FORMAT)


@dataclass
class ResetHoldsResp:
    """Status and the number of holds dropped."""

    status: int = 0
    dropped: int = 0

    @classmethod
    def unpack(cls, data: bytes) -> "ResetHoldsResp":
        if len(data) < _RESET_HOLDS_RESP_SIZE:
            raise ValueError("ResetHoldsResp too short")
        status, dropped = struct.unpack(
            _RESET_HOLDS_RESP_FORMAT, data[:_RESET_HOLDS_RESP_SIZE]
        )
        return cls(status=status, dropped=dropped)


def _node_fields(node_id: str, node_epoch: str) -> tuple[bytes, bytes, bytes]:
    """Node ID and epoch bytes, and their lengths (u32 each)."""
    node = node_id.encode("utf-8")
    epoch = node_epoch.encode("utf-8")
    return struct.pack("<II", len(node), len(epoch)), node, epoch


def _client_tail(client_id: str, request_id: int) -> bytes:
    """client_id (u16 len + bytes) and request_id (u64)."""
    id_bytes = client_id.encode("utf-8")
    return struct.pack("<H", len(id_bytes)) + id_bytes + struct.pack("<Q", request_id)


# NodeReq: nodeIdLen(u32) + epochLen(u32), then node ID, epoch, client_id and
# request_id. Used by NODE_CLAIM, NODE_RENEW, NODE_RELEASE and NODE_HOLDS.
@dataclass
class NodeReq:
    """A request of one run (``node_epoch``) of a node."""

    node_id: str = ""
    node_epoch: str = ""
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        lengths, node, epoch = _node_fields(self.node_id, self.node_epoch)
        return lengths + node + epoch + _client_tail(self.client_id, self.request_id)


# NodeAllocReq: size(u64) + nodeIdLen(u32) + epochLen(u32) + daxPathLen(u32) +
# reserved(u32) = 24 bytes, then node ID, epoch, DAX path, client_id and
# request_id. The response is an AllocResp (NODE_ALLOC_RESP).
@dataclass
class NodeAllocReq:
    """Allocate a region owned by the node."""

    size: int = 0
    node_id: str = ""
    node_epoch: str = ""
    dax_path: str = ""  # "" = any pool
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        _, node, epoch = _node_fields(self.node_id, self.node_epoch)
        path = self.dax_path.encode("utf-8")
        return (
            struct.pack("<QIIII", self.size, len(node), len(epoch), len(path), 0)
            + node
            + epoch
            + path
            + _client_tail(self.client_id, self.request_id)
        )


# NodeFreeReq: Handle(32) + nodeIdLen(u32) + epochLen(u32), then node ID,
# epoch, client_id and request_id. The response is a FreeResp (NODE_FREE_RESP).
@dataclass
class NodeFreeReq:
    """Free a region of the node."""

    handle: MaruHandle | None = None
    node_id: str = ""
    node_epoch: str = ""
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        lengths, node, epoch = _node_fields(self.node_id, self.node_epoch)
        h = self.handle or MaruHandle()
        return (
            h.pack()
            + lengths
            + node
            + epoch
            + _client_tail(self.client_id, self.request_id)
        )


# NodeHoldReq: Handle(32) + nodeIdLen(u32) + epochLen(u32) + holderLen(u32) +
# bootIdLen(u32) + pid(u32) + reserved(u32) + pidStart(u64) + pidNs(u64) =
# 72 bytes, then node ID, epoch, holder, boot ID, client_id and request_id.
# The response is a GetAccessResp (NODE_HOLD_RESP).
_NODE_HOLD_REQ_FORMAT = "<IIIIIIQQ"


@dataclass
class NodeHoldReq:
    """A worker (``holder``, its incarnation) maps a region of the node."""

    handle: MaruHandle | None = None
    node_id: str = ""
    node_epoch: str = ""
    holder: str = ""
    boot_id: str = ""
    pid: int = 0
    pid_start: int = 0
    pid_ns: int = 0
    client_id: str = ""
    request_id: int = 0

    def pack(self) -> bytes:
        _, node, epoch = _node_fields(self.node_id, self.node_epoch)
        holder = self.holder.encode("utf-8")
        boot = self.boot_id.encode("utf-8")
        h = self.handle or MaruHandle()
        return (
            h.pack()
            + struct.pack(
                _NODE_HOLD_REQ_FORMAT,
                len(node),
                len(epoch),
                len(holder),
                len(boot),
                self.pid,
                0,
                self.pid_start,
                self.pid_ns,
            )
            + node
            + epoch
            + holder
            + boot
            + _client_tail(self.client_id, self.request_id)
        )


# NodeClaimResp: status(i32) + rmIdLen(u32) + leaseMs(u64) + numRegions(u32) +
# reserved(u32) = 24 bytes, then the RM ID, then numRegions entries of
# Handle(32) + requestedSize(u64) + pathLen(u32) + uuidLen(u32) +
# numHolders(u32) + reserved(u32), path, UUID, then numHolders entries of
# holderLen, epochLen, hostLen, bootIdLen, pid, reserved (u32 each) +
# pidStart(u64) + pidNs(u64), holder, epoch, host, boot ID.
_NODE_CLAIM_RESP_FORMAT = "<iIQII"
_NODE_CLAIM_RESP_SIZE = struct.calcsize(_NODE_CLAIM_RESP_FORMAT)
_NODE_REGION_FORMAT = "<QQQQQIIII"
_NODE_REGION_SIZE = struct.calcsize(_NODE_REGION_FORMAT)
_NODE_HOLDER_FORMAT = "<IIIIIIQQ"
_NODE_HOLDER_SIZE = struct.calcsize(_NODE_HOLDER_FORMAT)


def _take(data: bytes, off: int, length: int, field: str, what: str) -> tuple[str, int]:
    if off + length > len(data):
        raise ValueError(f"{what} {field} truncated")
    return data[off : off + length].decode("utf-8"), off + length


def _pack_regions(regions: list[NodeRegion]) -> list[bytes]:
    parts = []
    for r in regions:
        path = r.dax_path.encode("utf-8")
        uuid = r.device_uuid.encode("utf-8")
        h = r.handle
        parts.append(
            struct.pack(
                _NODE_REGION_FORMAT,
                h.region_id,
                h.offset,
                h.length,
                h.auth_token,
                r.requested_size,
                len(path),
                len(uuid),
                len(r.holders),
                r.access_type,
            )
            + path
            + uuid
        )
        for holder in r.holders:
            texts = [
                t.encode("utf-8")
                for t in (
                    holder.holder,
                    holder.node_epoch,
                    holder.host,
                    holder.boot_id,
                )
            ]
            parts.append(
                struct.pack(
                    _NODE_HOLDER_FORMAT,
                    *(len(t) for t in texts),
                    holder.pid,
                    0,
                    holder.pid_start,
                    holder.pid_ns,
                )
                + b"".join(texts)
            )
    return parts


def _unpack_regions(data: bytes, off: int, count: int, what: str) -> list[NodeRegion]:
    """``count`` regions with their holders from ``off``."""
    regions = []
    for _ in range(count):
        if off + _NODE_REGION_SIZE > len(data):
            raise ValueError(f"{what} truncated")
        *handle, requested, path_len, uuid_len, holder_count, access_type = (
            struct.unpack_from(_NODE_REGION_FORMAT, data, off)
        )
        off += _NODE_REGION_SIZE
        path, off = _take(data, off, path_len, "region path", what)
        uuid, off = _take(data, off, uuid_len, "region UUID", what)
        holders = []
        for _ in range(holder_count):
            if off + _NODE_HOLDER_SIZE > len(data):
                raise ValueError(f"{what} holder truncated")
            *lengths, pid, _, pid_start, pid_ns = struct.unpack_from(
                _NODE_HOLDER_FORMAT, data, off
            )
            off += _NODE_HOLDER_SIZE
            texts = []
            for length in lengths:
                text, off = _take(data, off, length, "holder", what)
                texts.append(text)
            holders.append(RegionHolder(*texts, pid, pid_start, pid_ns))
        regions.append(
            NodeRegion(
                handle=MaruHandle(*handle),
                requested_size=requested,
                dax_path=path,
                device_uuid=uuid,
                holders=holders,
                access_type=access_type,
            )
        )
    if off != len(data):
        raise ValueError(f"{what} has trailing region data")
    return regions


@dataclass
class NodeClaimResp:
    """Status, the RM's own ID, the lease, and every region the node owns."""

    status: int = 0
    rm_domain: str = ""
    lease_ms: int = 0
    regions: list[NodeRegion] | None = None

    def pack(self) -> bytes:
        rm_id = self.rm_domain.encode("utf-8")
        regions = self.regions or []
        parts = [
            struct.pack(
                _NODE_CLAIM_RESP_FORMAT,
                self.status,
                len(rm_id),
                self.lease_ms,
                len(regions),
                0,
            ),
            rm_id,
        ]
        parts += _pack_regions(regions)
        return b"".join(parts)

    @classmethod
    def unpack(cls, data: bytes) -> "NodeClaimResp":
        if len(data) < _NODE_CLAIM_RESP_SIZE:
            raise ValueError("NodeClaimResp too short")
        status, rm_id_len, lease_ms, count, _ = struct.unpack_from(
            _NODE_CLAIM_RESP_FORMAT, data
        )
        off = _NODE_CLAIM_RESP_SIZE
        if off + rm_id_len > len(data):
            raise ValueError("NodeClaimResp rm_domain truncated")
        rm_domain = data[off : off + rm_id_len].decode("utf-8")
        off += rm_id_len
        regions = _unpack_regions(data, off, count, "NodeClaimResp")
        return cls(
            status=status, rm_domain=rm_domain, lease_ms=lease_ms, regions=regions
        )


# NodeHoldsResp: status(i32) + numRegions(u32) = 8 bytes, then the regions as
# in NodeClaimResp.
_NODE_HOLDS_RESP_FORMAT = "<iI"
_NODE_HOLDS_RESP_SIZE = struct.calcsize(_NODE_HOLDS_RESP_FORMAT)


@dataclass
class NodeHoldsResp:
    """Status and the node's regions with their holds now."""

    status: int = 0
    regions: list[NodeRegion] | None = None

    def pack(self) -> bytes:
        regions = self.regions or []
        return b"".join(
            [struct.pack(_NODE_HOLDS_RESP_FORMAT, self.status, len(regions))]
            + _pack_regions(regions)
        )

    @classmethod
    def unpack(cls, data: bytes) -> "NodeHoldsResp":
        if len(data) < _NODE_HOLDS_RESP_SIZE:
            raise ValueError("NodeHoldsResp too short")
        status, count = struct.unpack_from(_NODE_HOLDS_RESP_FORMAT, data)
        regions = _unpack_regions(data, _NODE_HOLDS_RESP_SIZE, count, "NodeHoldsResp")
        return cls(status=status, regions=regions)


# NodeRenewResp: status(i32) + reserved(u32) + leaseMs(u64) = 16 bytes
_NODE_RENEW_RESP_FORMAT = "<iIQ"
_NODE_RENEW_RESP_SIZE = struct.calcsize(_NODE_RENEW_RESP_FORMAT)


@dataclass
class NodeRenewResp:
    """Status and the lease the RM applies."""

    status: int = 0
    lease_ms: int = 0

    @classmethod
    def unpack(cls, data: bytes) -> "NodeRenewResp":
        if len(data) < _NODE_RENEW_RESP_SIZE:
            raise ValueError("NodeRenewResp too short")
        status, _, lease_ms = struct.unpack_from(_NODE_RENEW_RESP_FORMAT, data)
        return cls(status=status, lease_ms=lease_ms)


# NodeReleaseResp: status(i32) + released(u32) = 8 bytes
_NODE_RELEASE_RESP_FORMAT = "<iI"
_NODE_RELEASE_RESP_SIZE = struct.calcsize(_NODE_RELEASE_RESP_FORMAT)


@dataclass
class NodeReleaseResp:
    """Status and the number of regions freed (or left draining)."""

    status: int = 0
    released: int = 0

    @classmethod
    def unpack(cls, data: bytes) -> "NodeReleaseResp":
        if len(data) < _NODE_RELEASE_RESP_SIZE:
            raise ValueError("NodeReleaseResp too short")
        status, released = struct.unpack_from(_NODE_RELEASE_RESP_FORMAT, data)
        return cls(status=status, released=released)


@dataclass
class StatsReq:
    """The empty request remains compatible with legacy pool queries."""

    include_access_type: bool = False

    def pack(self) -> bytes:
        return struct.pack("<I", 1) if self.include_access_type else b""

    @classmethod
    def unpack(cls, data: bytes) -> "StatsReq":
        if data and data != struct.pack("<I", 1):
            raise ValueError("Invalid STATS options")
        return cls(include_access_type=bool(data))


# StatsResp: num_pools(u32) + PoolInfo[num_pools]
_STATS_RESP_HEADER_FORMAT = "<I"
_STATS_RESP_HEADER_SIZE = struct.calcsize(_STATS_RESP_HEADER_FORMAT)

# PoolInfo wire format: devPathLen(u32) + dax_type(u32) + total(u64) + free(u64) + align(u64)
# followed by devPathLen bytes of UTF-8 device path (e.g. "/dev/dax0.0")
_STATS_POOL_FORMAT = "<IIQQQ"
_STATS_POOL_SIZE = struct.calcsize(_STATS_POOL_FORMAT)


@dataclass
class StatsResp:
    """Stats response payload."""

    pools: list[MaruPoolInfo] | None = None
    access_type: AccessType | None = None

    def pack(self) -> bytes:
        pools = self.pools or []
        parts = [struct.pack(_STATS_RESP_HEADER_FORMAT, len(pools))]
        for p in pools:
            path_bytes = p.dax_path.encode("utf-8")
            parts.append(
                struct.pack(
                    _STATS_POOL_FORMAT,
                    len(path_bytes),
                    int(p.dax_type),
                    p.total_size,
                    p.free_size,
                    p.align_bytes,
                )
            )
            parts.append(path_bytes)
        if self.access_type is not None:
            parts.append(struct.pack("<I", self.access_type))
        return b"".join(parts)

    @classmethod
    def unpack(cls, data: bytes) -> "StatsResp":
        if len(data) < _STATS_RESP_HEADER_SIZE:
            raise ValueError("StatsResp too short for header")
        (num_pools,) = struct.unpack(
            _STATS_RESP_HEADER_FORMAT, data[:_STATS_RESP_HEADER_SIZE]
        )
        offset = _STATS_RESP_HEADER_SIZE
        pools: list[MaruPoolInfo] = []
        for _ in range(num_pools):
            if offset + _STATS_POOL_SIZE > len(data):
                raise ValueError("StatsResp truncated")
            dax_path_len, dax_type, total_size, free_size, align_bytes = struct.unpack(
                _STATS_POOL_FORMAT, data[offset : offset + _STATS_POOL_SIZE]
            )
            offset += _STATS_POOL_SIZE
            dax_path = ""
            if dax_path_len > 0:
                if offset + dax_path_len > len(data):
                    raise ValueError("StatsResp dax_path truncated")
                dax_path = data[offset : offset + dax_path_len].decode("utf-8")
                offset += dax_path_len
            pools.append(
                MaruPoolInfo(
                    dax_path=dax_path,
                    dax_type=DaxType(dax_type),
                    total_size=total_size,
                    free_size=free_size,
                    align_bytes=align_bytes,
                )
            )
        if offset == len(data):
            return cls(pools=pools)
        if len(data) - offset != 4:
            raise ValueError("Invalid STATS access type length")
        (mode,) = struct.unpack_from("<I", data, offset)
        if mode not in (AccessType.LOCAL, AccessType.FD):
            raise ValueError(f"Unknown STATS access type {mode}")
        return cls(pools=pools, access_type=AccessType(mode))


# ErrorResp: status(i32) + msg_len(u32) + message(variable)
_ERROR_RESP_HEADER_FORMAT = "<iI"
_ERROR_RESP_HEADER_SIZE = struct.calcsize(_ERROR_RESP_HEADER_FORMAT)


@dataclass
class ErrorResp:
    """Error response payload."""

    status: int = 0
    message: str = ""

    def pack(self) -> bytes:
        msg_bytes = self.message.encode("utf-8")
        return (
            struct.pack(_ERROR_RESP_HEADER_FORMAT, self.status, len(msg_bytes))
            + msg_bytes
        )

    @classmethod
    def unpack(cls, data: bytes) -> "ErrorResp":
        if len(data) < _ERROR_RESP_HEADER_SIZE:
            raise ValueError("ErrorResp too short for header")
        status, msg_len = struct.unpack(
            _ERROR_RESP_HEADER_FORMAT, data[:_ERROR_RESP_HEADER_SIZE]
        )
        msg_start = _ERROR_RESP_HEADER_SIZE
        message = data[msg_start : msg_start + msg_len].decode(
            "utf-8", errors="replace"
        )
        return cls(status=status, message=message)
