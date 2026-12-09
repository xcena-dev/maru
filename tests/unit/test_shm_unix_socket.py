# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruShmClient over the resource manager's Unix socket (``unix:/path``)."""

import errno
import os
import socket
import struct
import threading
import time
from unittest.mock import Mock

import pytest

from maru_shm.client import MaruShmClient as RealShmClient  # before conftest's patch
from maru_shm.client import _unix_path
from maru_shm.ipc import HEADER_SIZE, MsgHeader, MsgType, StatsResp
from maru_shm.uds_helpers import read_full, write_full


class FakeRm:
    """Answers each STATS_REQ on a Unix socket with no pools; records request types."""

    def __init__(self, path):
        self.path = str(path)
        self.requests: list[int] = []
        self._server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._server.bind(self.path)
        self._server.listen(4)
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self):
        while True:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            with conn:
                try:
                    while True:
                        hdr = MsgHeader.unpack(read_full(conn, HEADER_SIZE))
                        if hdr.payload_len:
                            read_full(conn, hdr.payload_len)
                        self.requests.append(hdr.msg_type)
                        payload = StatsResp(pools=[]).pack()
                        reply = MsgHeader(
                            msg_type=MsgType.STATS_RESP, payload_len=len(payload)
                        )
                        write_full(conn, reply.pack() + payload)
                except (ConnectionError, OSError):
                    continue

    def close(self):
        self._server.shutdown(socket.SHUT_RDWR)
        self._server.close()
        self._thread.join()


@pytest.fixture
def fake_rm(tmp_path):
    rm = FakeRm(tmp_path / "rm.sock")
    yield rm
    rm.close()


class TestUnixAddress:
    def test_only_unix_addresses_have_a_path(self):
        assert _unix_path("unix:/run/maru/rm.sock") == "/run/maru/rm.sock"
        assert _unix_path("UNIX:/run/maru/rm.sock") == "/run/maru/rm.sock"
        assert _unix_path("127.0.0.1:9850") is None

    @pytest.mark.parametrize(
        "address", ["unix:9850", "unix:rm.sock", "unix:./rm.sock", "Unix:", "unix:"]
    )
    @pytest.mark.parametrize("method", ["is_running", "stats"])
    def test_a_relative_unix_address_is_refused(self, address, method):
        with pytest.raises(ValueError, match="must be absolute"):
            getattr(RealShmClient(address=address), method)()

    def test_an_rpc_goes_over_the_unix_socket(self, fake_rm):
        client = RealShmClient(address=f"unix:{fake_rm.path}")
        try:
            assert client.is_running()
            assert client.stats() == []
            assert client.stats() == []
        finally:
            client.close()
        assert fake_rm.requests == [MsgType.STATS_REQ, MsgType.STATS_REQ]

    def test_a_missing_socket_is_not_running(self, tmp_path):
        client = RealShmClient(address=f"unix:{tmp_path / 'absent.sock'}")
        assert not client.is_running()
        with pytest.raises(ConnectionError, match="not running"):
            client.stats()

    @pytest.mark.parametrize("method", ["is_running", "stats"])
    @pytest.mark.parametrize(
        ("error", "message"),
        [
            (PermissionError(errno.EACCES, "denied"), "--socket-group"),
            (BlockingIOError(errno.EAGAIN, "accept queue full"), "socket is busy"),
            (TimeoutError(errno.ETIMEDOUT, "timed out"), "socket is busy"),
            (NotADirectoryError(errno.ENOTDIR, "bad parent"), "bad parent"),
        ],
    )
    def test_unix_socket_connect_errors_keep_their_cause(
        self, tmp_path, monkeypatch, method, error, message
    ):
        sock = Mock()
        sock.connect.side_effect = error
        monkeypatch.setattr(socket, "socket", lambda *_: sock)
        client = RealShmClient(address=f"unix:{tmp_path / 'rm.sock'}")
        with pytest.raises(ConnectionError, match=message) as failed:
            getattr(client, method)()
        assert failed.value.__cause__ is error
        sock.settimeout.assert_called_once_with(None)
        sock.setsockopt.assert_called_once_with(
            socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.pack("ll", 5, 0)
        )
        sock.close.assert_called_once_with()

    def test_a_full_accept_queue_is_waited_for(self, tmp_path):
        path = str(tmp_path / "rm.sock")
        queued = []
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as rm:
            rm.bind(path)
            rm.listen(0)
            while True:
                waiting = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                waiting.setblocking(False)
                try:
                    waiting.connect(path)
                except BlockingIOError:
                    waiting.close()
                    break
                queued.append(waiting)
            freed_at = []

            def free_one():
                freed_at.append(time.monotonic())
                rm.accept()[0].close()

            accepter = threading.Timer(0.3, free_one)
            accepter.start()
            try:
                assert RealShmClient(address=f"unix:{path}").is_running()
                assert freed_at, "connected before the queue had room"
            finally:
                accepter.join()
                for waiting in queued:
                    waiting.close()

    @pytest.mark.parametrize("method", ["is_running", "stats"])
    def test_an_invalid_unix_socket_path_is_reported(self, tmp_path, method):
        path = tmp_path / ("é" * 80)
        client = RealShmClient(address=f"unix:{path}")
        with pytest.raises(
            ValueError, match="Invalid resource manager Unix socket path"
        ):
            getattr(client, method)()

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
