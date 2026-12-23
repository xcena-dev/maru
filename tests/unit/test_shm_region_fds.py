# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Region fds from MAP_HOLD and NODE_HOLD on the resource manager's Unix socket."""

import errno
import mmap
import os
import select
import socket
import struct
import threading
from contextlib import ExitStack

import pytest

from maru_shm.client import MaruShmClient as RealShmClient  # before conftest's patch
from maru_shm.ipc import (
    HEADER_SIZE,
    AllocReq,
    AllocResp,
    FreeReq,
    FreeResp,
    GetAccessResp,
    MsgHeader,
    MsgType,
    NodeClaimResp,
    StatsResp,
)
from maru_shm.types import AccessType, MaruHandle, NodeRegion
from maru_shm.uds_helpers import read_full, read_full_with_fds

HANDLE = MaruHandle(region_id=7, offset=0, length=1 << 20, auth_token=42)
HOLD = {"boot_id": "b", "pid": 1, "pid_start": 2, "pid_ns": 3}


def _chunks_open() -> int:
    count = 0
    for name in os.listdir("/proc/self/fd"):
        try:
            count += os.readlink(f"/proc/self/fd/{name}").startswith("/memfd:chunk")
        except OSError:
            pass
    return count


def _chunk(text: bytes) -> int:
    fd = os.memfd_create("chunk")
    os.ftruncate(fd, HANDLE.length)
    os.pwrite(fd, text, 0)
    return fd


def _frame(msg_type: MsgType, payload: bytes) -> bytes:
    return MsgHeader(msg_type=msg_type, payload_len=len(payload)).pack() + payload


class FakeRm:
    """A resource manager on a Unix socket: each connection gets the next
    script entry, a function of the request type returning (frame, fds). The
    fds go with the header; an entry named ``cut`` drops the connection
    right after it."""

    def __init__(self, path, script):
        self.path = str(path)
        self.script = list(script)
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(self.path)
        self.listener.listen(4)
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        while self.script:
            conn, _ = self.listener.accept()
            with conn:
                answer = self.script.pop(0)
                while True:
                    try:
                        hdr = MsgHeader.unpack(read_full(conn, HEADER_SIZE))
                        read_full(conn, hdr.payload_len)
                    except ConnectionError:
                        break
                    frame, fds = answer(MsgType(hdr.msg_type))
                    if fds:
                        socket.send_fds(conn, [frame[:HEADER_SIZE]], fds)
                        for fd in fds:
                            os.close(fd)
                        if answer.__name__ == "cut":
                            break
                        conn.sendall(frame[HEADER_SIZE:])
                    else:
                        conn.sendall(frame)

    def close(self):
        self.listener.close()


@pytest.fixture
def unix_client(tmp_path):
    clients = []

    def make(script):
        rm = FakeRm(tmp_path / "rm.sock", script)
        client = RealShmClient(address=f"unix:{rm.path}")
        clients.append((client, rm))
        return client

    yield make
    for client, rm in clients:
        client.close()
        rm.close()


def _hold_reply(text: bytes, status: int = 0):
    def answer(msg_type):
        assert msg_type == MsgType.NODE_HOLD_REQ
        access = GetAccessResp(status=status, offset=0, length=HANDLE.length)
        return _frame(MsgType.NODE_HOLD_RESP, access.pack()), [_chunk(text)]

    return answer


class TestReadFullWithFds:
    def test_returns_the_bytes_and_the_fd_sent_with_them(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with a, b:
            chunk = _chunk(b"seen")
            socket.send_fds(a, [b"head"], [chunk])
            a.sendall(b"tail")
            data, fds = read_full_with_fds(b, 8)
            assert data == b"headtail"
            assert len(fds) == 1
            assert os.fstat(fds[0]).st_ino == os.fstat(chunk).st_ino
            assert os.pread(fds[0], 4, 0) == b"seen"
            os.close(chunk)
            os.close(fds[0])

    def test_more_fds_than_expected_are_closed_and_refused(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with a, b:
            chunks = [_chunk(b"x"), _chunk(b"y")]
            socket.send_fds(a, [b"head"], chunks)
            for fd in chunks:
                os.close(fd)
            with pytest.raises(ConnectionError, match="more file descriptors"):
                read_full_with_fds(b, 4)
            assert _chunks_open() == 0

    def test_truncated_fd_data_points_to_the_open_file_limit(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with a, b:
            chunk = _chunk(b"x")
            try:
                socket.send_fds(a, [b"head"], [chunk, chunk, chunk, chunk])
            finally:
                os.close(chunk)
            with pytest.raises(ConnectionError, match="open-file limit"):
                read_full_with_fds(b, 4)
            assert _chunks_open() == 0

    def test_an_early_close_leaves_no_fd(self):
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        with b:
            chunk = _chunk(b"x")
            socket.send_fds(a, [b"he"], [chunk])
            os.close(chunk)
            a.close()
            with pytest.raises(ConnectionError, match="closed"):
                read_full_with_fds(b, 4)
            assert _chunks_open() == 0


class TestNodeHoldFd:
    def test_the_fd_maps_the_region(self, unix_client):
        client = unix_client([_hold_reply(b"written by A")])
        access = client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert access.dax_path == ""
        assert access.map_fd is not None
        assert not os.get_inheritable(access.map_fd)
        with mmap.mmap(access.map_fd, HANDLE.length, flags=mmap.MAP_SHARED) as view:
            assert view[:12] == b"written by A"
        os.close(access.map_fd)

    def test_a_refusal_closes_the_fd(self, unix_client):
        client = unix_client([_hold_reply(b"x", status=-errno.ENOENT)])
        with pytest.raises(RuntimeError, match="Node hold failed"):
            client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert _chunks_open() == 0

    def test_a_path_reply_with_an_fd_is_refused(self, unix_client):
        def path_and_fd(msg_type):
            access = GetAccessResp(dax_path="/dev/dax0.0", length=HANDLE.length)
            return _frame(MsgType.NODE_HOLD_RESP, access.pack()), [_chunk(b"x")]

        client = unix_client([path_and_fd])
        with pytest.raises(RuntimeError, match="invalid FD region"):
            client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert _chunks_open() == 0

    def test_a_pathless_success_requires_an_fd(self, unix_client):
        def no_fd(msg_type):
            access = GetAccessResp(length=HANDLE.length)
            return _frame(MsgType.NODE_HOLD_RESP, access.pack()), []

        client = unix_client([no_fd])
        with pytest.raises(RuntimeError, match="missing region fd"):
            client.node_hold("n01", "e1", HANDLE, "w", **HOLD)

    def test_a_reply_cut_short_is_sent_again_without_leaking_its_fd(self, unix_client):
        def cut(msg_type):
            access = GetAccessResp(length=HANDLE.length)
            return _frame(MsgType.NODE_HOLD_RESP, access.pack()), [_chunk(b"lost")]

        client = unix_client([cut, _hold_reply(b"second")])
        access = client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert os.pread(access.map_fd, 6, 0) == b"second"
        os.close(access.map_fd)
        assert _chunks_open() == 0

    def test_other_replies_never_keep_an_fd(self, unix_client):
        def alloc_with_fd(msg_type):
            resp = AllocResp(handle=HANDLE, access_type=AccessType.FD)
            return _frame(MsgType.NODE_ALLOC_RESP, resp.pack()), [_chunk(b"x")]

        client = unix_client([alloc_with_fd])
        region = client.node_alloc("n01", "e1", HANDLE.length)
        assert region.access_type == AccessType.FD
        assert region.dax_path == ""
        assert _chunks_open() == 0


class TestAccessTypeOnTheWire:
    def test_claimed_regions_keep_their_access_type(self):
        regions = [
            NodeRegion(HANDLE, 1, "/dev/dax0.0"),
            NodeRegion(HANDLE, 2, access_type=AccessType.FD),
        ]
        resp = NodeClaimResp.unpack(NodeClaimResp(0, "ab" * 16, 1, regions).pack())
        assert [r.access_type for r in resp.regions] == [
            AccessType.LOCAL,
            AccessType.FD,
        ]
        assert resp.regions == regions


@pytest.fixture
def fd_peer(tmp_path, monkeypatch):
    """Queue replies on real Unix socket pairs, including reconnects after EOF."""
    with ExitStack() as stack:
        sockets = []

        def connect(path):
            assert path == str(tmp_path / "rm.sock")
            if not sockets:
                raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")
            return sockets.pop(0)

        def peer():
            sock, other = socket.socketpair()
            sockets.append(stack.enter_context(sock))
            other.settimeout(1)
            return stack.enter_context(other)

        monkeypatch.setattr("maru_shm.client._connect_unix", connect)
        client = RealShmClient(f"unix:{tmp_path}/rm.sock", fd_required=True)
        try:
            yield client, peer
        finally:
            client.close()


def _received(peer):
    assert select.select([peer], [], [], 0)[0], "missing request on the Unix socket"
    hdr = MsgHeader.unpack(read_full(peer, HEADER_SIZE))
    return MsgType(hdr.msg_type), read_full(peer, hdr.payload_len)


def _send_mapping(peer, frame, count=1):
    fd = _chunk(b"test")
    try:
        socket.send_fds(peer, [frame], [fd] * count)
    finally:
        os.close(fd)


def _unhold_reply(peer):
    peer.sendall(_frame(MsgType.UNHOLD_RESP, FreeResp().pack()))


@pytest.mark.parametrize("writable", [True, False])
def test_fd_mmap_protection_and_lifetime(fd_peer, writable):
    client, peer = fd_peer
    before = _chunks_open()
    rm = peer()
    reply = GetAccessResp(length=HANDLE.length)
    _send_mapping(rm, _frame(MsgType.MAP_HOLD_RESP, reply.pack()))
    _unhold_reply(rm)
    prot = mmap.PROT_READ | (mmap.PROT_WRITE if writable else 0)
    view = client.mmap(HANDLE, prot)
    kind, body = _received(rm)
    assert kind == MsgType.MAP_HOLD_REQ and struct.unpack_from("<I", body, 44) == (1,)
    assert view[:4] == b"test"
    if writable:
        view[:4] = b"done"
    else:
        with pytest.raises(TypeError):
            view[:4] = b"nope"
    assert client.get_dax_path(HANDLE.region_id) is None
    client.munmap(HANDLE)
    assert view.closed and _chunks_open() == before
    assert _received(rm)[0] == MsgType.UNHOLD_REQ


@pytest.mark.parametrize(
    ("fault", "count"),
    [
        ("missing", 0),
        ("refused_with_fd", 1),
        ("extra", 2),
        ("truncated", 5),
        ("eof", 1),
        ("type", 1),
        ("short", 1),
        ("trailing", 1),
        ("path", 1),
        ("uuid", 1),
        ("offset", 1),
        ("length", 1),
        ("mmap", 1),
    ],
)
def test_invalid_fd_map_drops_hold_and_every_fd(fd_peer, monkeypatch, fault, count):
    client, peer = fd_peer
    before = _chunks_open()
    rm = peer()
    kind = MsgType.HOLD_RESP if fault == "type" else MsgType.MAP_HOLD_RESP
    body = GetAccessResp(
        status=-errno.ENOENT if fault == "refused_with_fd" else 0,
        length=HANDLE.length + (fault == "length"),
        offset=int(fault == "offset"),
        dax_path="/unused" if fault == "path" else "",
        device_uuid="uuid" if fault == "uuid" else "",
    ).pack()
    if fault == "short":
        body = body[:-1]
    if fault == "trailing":
        body += b"\0"
    frame = _frame(kind, body)
    if fault == "mmap":

        def fail_map(*args, **kwargs):
            raise OSError("mmap refused")

        monkeypatch.setattr("maru_shm.region_map.mmap.mmap", fail_map)
    _send_mapping(rm, frame[:HEADER_SIZE] if fault == "eof" else frame, count)
    if fault == "eof":
        rm.shutdown(socket.SHUT_WR)
    cleanup = peer() if fault in ("extra", "truncated", "eof") else rm
    _unhold_reply(cleanup)
    with pytest.raises((OSError, RuntimeError)) as failure:
        client.mmap(HANDLE, mmap.PROT_READ)
    if fault == "mmap":
        assert "mmap refused" in str(failure.value)
    if fault == "refused_with_fd":
        assert "MAP_HOLD -EPROTO" in str(failure.value)
    assert _chunks_open() == before
    assert _received(rm)[0] == MsgType.MAP_HOLD_REQ
    assert _received(cleanup)[0] == MsgType.UNHOLD_REQ
    assert not client._mmap_cache and not client._unhold_pending


def test_fd_alloc_frees_unexpected_local_grant(fd_peer):
    client, peer = fd_peer
    rm = peer()
    rm.sendall(_frame(MsgType.STATS_RESP, struct.pack("<II", 0, 2)))
    resp = AllocResp(handle=HANDLE, requested_size=4096, dax_path="/unused")
    rm.sendall(_frame(MsgType.ALLOC_RESP, resp.pack()))
    rm.sendall(_frame(MsgType.FREE_RESP, FreeResp().pack()))
    with pytest.raises(RuntimeError, match="ALLOC -EOPNOTSUPP"):
        client.alloc(4096)
    assert _received(rm) == (MsgType.STATS_REQ, struct.pack("<I", 1))
    kind, body = _received(rm)
    assert kind == MsgType.ALLOC_REQ
    req = AllocReq.unpack(body)
    assert req.reserved == 1 and req.dax_path == "" and req.request_id
    kind, body = _received(rm)
    assert kind == MsgType.FREE_REQ and FreeReq.unpack(body).handle == HANDLE
    assert not client._path_cache


@pytest.mark.parametrize("mode", [None, AccessType.LOCAL])
def test_fd_alloc_stops_before_sending_flag_to_non_fd_rm(fd_peer, mode):
    client, peer = fd_peer
    rm = peer()
    rm.sendall(_frame(MsgType.STATS_RESP, StatsResp(access_type=mode).pack()))
    rm.shutdown(socket.SHUT_WR)
    with pytest.raises(RuntimeError, match="STATS -EOPNOTSUPP"):
        client.alloc(4096)
    assert _received(rm) == (MsgType.STATS_REQ, struct.pack("<I", 1))
    assert rm.recv(1) == b""


@pytest.mark.parametrize("code", [errno.ENOENT, errno.EACCES])
def test_fd_alloc_connect_error_preserves_errno(tmp_path, monkeypatch, code):
    address = f"unix:{tmp_path}/missing.sock"
    client = RealShmClient(address, fd_required=True)
    if code == errno.EACCES:

        def deny(sock, path):
            raise PermissionError(code, "denied")

        monkeypatch.setattr(socket.socket, "connect", deny)
    try:
        with pytest.raises(RuntimeError) as exc:
            client.alloc(4096)
        assert str(exc.value) == f"ALLOC -{errno.errorcode[code]}"
    finally:
        client.close()


@pytest.mark.parametrize("stage", ["stats", "write", "reply"])
def test_fd_alloc_lost_connection_tracks_completed_send(fd_peer, monkeypatch, stage):
    client, peer = fd_peer
    first = peer()
    if stage != "stats":
        first.sendall(_frame(MsgType.STATS_RESP, struct.pack("<II", 0, 2)))
    first.shutdown(socket.SHUT_WR)
    if stage == "write":

        def write(sock, data):
            if (
                len(data) == HEADER_SIZE
                and MsgHeader.unpack(data).msg_type == MsgType.ALLOC_REQ
            ):
                raise BrokenPipeError(errno.EPIPE, "closed")
            sock.sendall(data)

        monkeypatch.setattr("maru_shm.client.write_full", write)
    with pytest.raises(RuntimeError) as exc:
        client.alloc(4096)
    assert _received(first)[0] == MsgType.STATS_REQ
    if stage == "reply":
        assert _received(first)[0] == MsgType.ALLOC_REQ
    assert first.recv(1) == b""
    suffix = " (outcome unknown)" if stage == "reply" else ""
    assert str(exc.value) == "ALLOC -ECONNREFUSED" + suffix


def test_fd_alloc_after_failed_stats_is_the_first_send(fd_peer):
    client, peer = fd_peer
    first, second = peer(), peer()
    first.shutdown(socket.SHUT_WR)
    second.sendall(_frame(MsgType.STATS_RESP, struct.pack("<II", 0, 2)))
    response = AllocResp(handle=HANDLE, requested_size=4096, access_type=AccessType.FD)
    second.sendall(_frame(MsgType.ALLOC_RESP, response.pack()))
    second.shutdown(socket.SHUT_WR)
    assert client.alloc(4096) == HANDLE
    assert _received(first)[0] == _received(second)[0] == MsgType.STATS_REQ
    assert _received(second)[0] == MsgType.ALLOC_REQ
    assert not select.select([second], [], [], 0)[0]


def test_fd_alloc_timeout_reuses_id_and_does_not_claim_refusal(fd_peer, monkeypatch):
    client, _ = fd_peer
    requests = []

    def timeout(kind, payload):
        requests.append((kind, payload))
        raise TimeoutError

    monkeypatch.setattr(client, "_rpc_once", timeout)
    with pytest.raises(RuntimeError, match="ALLOC -ETIMEDOUT .*outcome unknown"):
        client.alloc(4096)
    assert len(requests) == 2 and requests[0] == requests[1]


def test_fd_reconnect_rechecks_mode_before_retry(fd_peer):
    client, peer = fd_peer
    first, second = peer(), peer()
    first.sendall(_frame(MsgType.STATS_RESP, struct.pack("<II", 0, 2)))
    first.shutdown(socket.SHUT_WR)
    second.sendall(_frame(MsgType.STATS_RESP, struct.pack("<I", 0)))
    second.shutdown(socket.SHUT_WR)
    with pytest.raises(RuntimeError, match="STATS -EOPNOTSUPP .*outcome unknown"):
        client.alloc(4096)
    assert _received(first)[0] == MsgType.STATS_REQ
    assert _received(first)[0] == MsgType.ALLOC_REQ
    assert _received(second)[0] == MsgType.STATS_REQ
    assert second.recv(1) == b""


def test_fd_retry_checks_a_live_grant_without_leaving_a_hold(fd_peer):
    client, peer = fd_peer
    first, second = peer(), peer()
    for rm in (first, second):
        rm.sendall(_frame(MsgType.STATS_RESP, struct.pack("<II", 0, 2)))
    first.shutdown(socket.SHUT_WR)
    response = AllocResp(handle=HANDLE, requested_size=4096, access_type=AccessType.FD)
    second.sendall(_frame(MsgType.ALLOC_RESP, response.pack()))
    access = GetAccessResp(length=HANDLE.length)
    _send_mapping(second, _frame(MsgType.MAP_HOLD_RESP, access.pack()))
    _unhold_reply(second)
    assert client.alloc(4096) == HANDLE
    assert _received(first) == _received(second)
    assert _received(first) == _received(second)
    assert _received(second)[0] == MsgType.MAP_HOLD_REQ
    assert _received(second)[0] == MsgType.UNHOLD_REQ
    assert _chunks_open() == 0
