# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Region fds from NODE_HOLD on the resource manager's Unix socket."""

import errno
import mmap
import os
import socket
import threading

import pytest

from maru_shm.client import MaruShmClient as RealShmClient  # before conftest's patch
from maru_shm.client import _unix_path
from maru_shm.ipc import (
    HEADER_SIZE,
    AllocResp,
    GetAccessResp,
    MsgHeader,
    MsgType,
    NodeClaimResp,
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


class TestUnixAddress:
    def test_only_unix_addresses_have_a_path(self):
        assert _unix_path("unix:/run/maru/rm.sock") == "/run/maru/rm.sock"
        assert _unix_path("127.0.0.1:9850") is None
        assert not RealShmClient(address="unix:/nonexistent/rm.sock").is_running()

    @pytest.mark.skipif(os.geteuid() == 0, reason="root connects whatever the mode")
    def test_a_socket_that_refuses_this_process_is_not_called_down(self, tmp_path):
        path = tmp_path / "rm.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as rm:
            rm.bind(str(path))
            rm.listen(1)
            path.chmod(0o400)
            client = RealShmClient(address=f"unix:{path}")
            with pytest.raises(ConnectionError, match="--socket-group") as refused:
                client.is_running()
            assert isinstance(refused.value.__cause__, PermissionError)
            with pytest.raises(ConnectionError, match="--socket-group"):
                client.stats()


class TestNodeHoldFd:
    def test_the_fd_maps_the_region(self, unix_client):
        client = unix_client([_hold_reply(b"written by A")])
        access = client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert access.dax_path == ""
        assert access.map_fd is not None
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
        with pytest.raises(RuntimeError, match="unexpected fds"):
            client.node_hold("n01", "e1", HANDLE, "w", **HOLD)
        assert _chunks_open() == 0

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
