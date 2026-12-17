# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Run with MARU_TEST_RM_BUILD pointing to a MARU_BUILD_TESTS build."""

import mmap
import multiprocessing
import os
import sys
import threading
import time
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest

from maru import MaruConfig, MaruHandler
from maru_handler.rpc_client import RpcClient
from maru_resource_manager.tests import process_recovery_test as recovery
from maru_server import MaruServer, RpcServer
from maru_shm import AccessType, MaruShmClient
from maru_shm.ipc import AllocReq, MsgType

pytestmark = pytest.mark.integration
PAGE = 4096
RW = mmap.PROT_READ | mmap.PROT_WRITE


@pytest.fixture
def start_rm(monkeypatch):
    monkeypatch.delenv("MARU_EAGER_MAP", raising=False)
    monkeypatch.delenv("MARU_STAT", raising=False)
    build = os.environ.get("MARU_TEST_RM_BUILD")
    assert build, (
        "Set MARU_TEST_RM_BUILD to the directory built with MARU_BUILD_TESTS=ON"
    )
    daemon = (Path(build) / "maru_rm_process_test_daemon").resolve(strict=True)
    assert daemon.name == "maru_rm_process_test_daemon"
    monkeypatch.setattr(recovery, "DAEMON", daemon)
    with ExitStack() as stack:

        def start(config="capacity=1,busy=1", **kwargs):
            rm = recovery.ProcessRecoveryTest()
            stack.callback(rm.doCleanups)
            rm.setUp()
            if config is not None:
                rm.install_test_plugin()
            rm.start(allocator_plugin_config=config, **kwargs)
            stack.callback(rm.stop)
            return rm, f"unix:{rm.state / 'rm.sock'}"

        yield start


@contextmanager
def _server(address, port):
    with closing(MaruServer(rm_address=address)) as server:
        rpc = RpcServer(server, port=port)
        thread = threading.Thread(target=rpc.start, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + recovery.START_S
            while not rpc._running:
                assert thread.is_alive() and time.monotonic() < deadline
                time.sleep(0.01)
            yield rpc.address
        finally:
            rpc.stop()
            thread.join(recovery.STOP_S)
            assert not thread.is_alive()


@contextmanager
def _handler(url, instance, local, eager):
    config = MaruConfig(
        server_url=url,
        instance_id=instance,
        pool_size=PAGE,
        chunk_size_bytes=PAGE,
        eager_map=eager,
        rm_address=local,
        use_async_rpc=instance == "reader",
    )
    with (
        patch.dict(sys.modules, torch=None),
        patch("maru_handler.handler.load_handler_plugins", return_value=[]),
        patch(
            "maru_shm.device_scanner.scan_dax_devices",
            side_effect=AssertionError("DAX scan"),
        ),
        closing(MaruHandler(config)) as handler,
    ):
        assert handler.connect()
        yield handler


def _writer(url, local, pipe):
    with pipe, _handler(url, "writer", local, False) as writer:
        first = writer.alloc(4)
        first.buf[:] = b"data"
        assert writer.store("one", first)
        first.buf.release()
        second = writer.alloc(4)
        second.buf[:] = b"more"
        assert writer.batch_store(["two"], [second]) == [True]
        second.buf.release()
        assert first.region_id != second.region_id
        pipe.send(writer.get_owned_region_ids())
        assert pipe.poll(recovery.REQUEST_S) and pipe.recv() == "close"


def _read(info):
    assert info is not None
    with info.view as view:
        return bytes(view)


@pytest.mark.parametrize("eager", [True, False])
def test_handler_shares_initial_and_expanded_regions(start_rm, server_port, eager):
    rm, address = start_rm("capacity=3,busy=1")
    unused = f"unix:{rm.root / 'unused.sock'}"
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    with _server(address, server_port) as url, parent:
        process = ctx.Process(target=_writer, args=(url, unused, child))
        process.start()
        child.close()
        try:
            assert parent.poll(recovery.REQUEST_S)
            ids = parent.recv()
            assert len(ids) == 2
            with _handler(url, "reader", unused, eager) as reader:
                for rid in ids:
                    assert (reader.mapper.get_region(rid) is not None) == eager
                assert _read(reader.retrieve("one")) == b"data"
                hits = reader.batch_retrieve(["two", "missing", "one"])
                assert hits[1] is None
                assert [_read(hits[i]) for i in (0, 2)] == [b"more", b"data"]
                parent.send("close")
                process.join(recovery.STOP_S)
                assert process.exitcode == 0
                assert _read(reader.retrieve("two")) == b"more"
                assert reader.delete("one") and reader.delete("two")
                assert "holds=3 draining=2" in rm.ctl("status")[1]
        finally:
            if process.is_alive():
                process.kill()
            process.join(recovery.STOP_S)
    rm.wait_for_status("live_chunks=0")
    assert "holds=0 draining=0" in rm.ctl("status")[1]


def test_mode_over_tcp_and_unix(start_rm):
    dax, _ = start_rm(None)
    fd, address = start_rm()
    for rm, mode in ((dax, AccessType.LOCAL), (fd, AccessType.FD)):
        tcp = f"127.0.0.1:{int((rm.root / 'port').read_text())}"
        with closing(MaruShmClient(tcp)) as client:
            assert client.allocation_mode() == mode
            assert len(client.stats()) == (mode == AccessType.LOCAL)
    with pytest.raises(ValueError, match="--rm-address unix:"):
        MaruServer(rm_address=tcp)
    with pytest.raises(ValueError, match="--dax-path"):
        MaruServer(rm_address=address, dax_paths=["unused"])


def test_two_independent_managers(start_rm):
    _, address = start_rm()
    other, foreign = start_rm()
    with (
        closing(MaruShmClient(address, fd_required=True)) as owner,
        closing(MaruShmClient(foreign, fd_required=True)) as mapper,
    ):
        handle = owner.alloc(PAGE)
        with pytest.raises(RuntimeError, match="MAP_HOLD -ENOENT"):
            mapper.mmap(handle, RW)
        collision = mapper.alloc(PAGE)
        assert collision.region_id == handle.region_id
        with pytest.raises(RuntimeError, match="MAP_HOLD -EACCES"):
            mapper.mmap(handle, RW)
        assert "holds=0 draining=0" in other.ctl("status")[1]
        local = mapper.mmap(collision, RW)
        local[:4] = b"kept"
        with pytest.raises(RuntimeError, match="EACCES"):
            mapper.mmap(handle, RW)
        assert mapper.mmap(collision, RW) is local and local[:4] == b"kept"
        assert "holds=1 draining=0" in other.ctl("status")[1]
        mapper.munmap(collision)
        assert "holds=0 draining=0" in other.ctl("status")[1]
        mapper.free(collision)
        owner.free(handle)


@pytest.mark.parametrize("early", [False, True])
def test_last_mapping_controls_reuse(start_rm, early):
    rm, address = start_rm()
    with (
        closing(MaruShmClient(address, fd_required=True)) as owner,
        closing(MaruShmClient(address, fd_required=True)) as mapper,
    ):
        handle = owner.alloc(PAGE)
        view = mapper.mmap(handle, RW)
        owner.free(handle)
        assert "holds=1 draining=1" in rm.ctl("status")[1]
        if early:
            # Deliberately violate the ordering to exercise the plugin's separate guard.
            mapper.unhold(handle, mapper._map_holder, mapper._map_holder)
            rm.wait_for_status("busy_releases=1")
        with pytest.raises(RuntimeError, match="ALLOC -ENOMEM"):
            owner.alloc(PAGE)
        assert f"busy_releases={int(early)}" in rm.ctl("status")[1].splitlines()
        view[:4] = b"held"
        mapper.munmap(handle)
        assert view.closed
        rm.wait_for_status("live_chunks=0")
        owner.free(owner.alloc(PAGE))


def test_slow_allocator_returns_errno_then_succeeds(start_rm, server_port, tmp_path):
    backing = tmp_path / "ready"
    _, address = start_rm(f"delay_ms=2500,slow=allocate,backing={backing}")
    with _server(address, server_port) as url, RpcClient(url, timeout_ms=2000) as rpc:
        assert "cxl_fd" in rpc.handshake()["capabilities"]
        start = time.monotonic()
        refused = rpc.request_alloc("owner", PAGE)
        assert refused.error == "ALLOC -EAGAIN"
        assert time.monotonic() - start > 2
        backing.touch()
        grant = rpc.request_alloc("owner", PAGE)
        assert grant.success
        assert rpc.return_alloc("owner", grant.handle.region_id)


def test_handler_waits_for_a_grant_after_the_rm_retry(
    start_rm, server_port, monkeypatch
):
    rm, address = start_rm("capacity=1,delay_ms=16000,slow=allocate")
    requests = []
    exchange = MaruShmClient._exchange

    def track_attempts(client, sock, kind, payload):
        if kind == MsgType.ALLOC_REQ:
            requests.append(payload)
        return exchange(client, sock, kind, payload)

    monkeypatch.setattr(MaruShmClient, "_exchange", track_attempts)
    with _server(address, server_port) as url, RpcClient(url, timeout_ms=2000) as rpc:
        assert "cxl_fd" in rpc.handshake()["capabilities"]
        grant = rpc.request_alloc("owner", PAGE)
        assert grant.success, grant.error
        assert len(requests) == 2 and requests[0] == requests[1]
        assert rpc.return_alloc("owner", grant.handle.region_id)
    rm.wait_for_status("live_chunks=0")


def test_replay_after_lost_reply_and_grace(start_rm, monkeypatch):
    rm, address = start_rm(grace_period=1)
    with closing(MaruShmClient(address, fd_required=True)) as owner:
        exchange = owner._exchange
        requests = []

        def lose_first(sock, kind, payload):
            if kind != MsgType.ALLOC_REQ:
                return exchange(sock, kind, payload)
            requests.append(AllocReq.unpack(payload))
            reply = exchange(sock, kind, payload)
            if len(requests) == 1:
                sock.close()
                rm.wait_for_status("live_chunks=0")
                raise TimeoutError
            return reply

        monkeypatch.setattr(owner, "_exchange", lose_first)
        handle = owner.alloc(PAGE)
        assert len(requests) == 3
        first, replay, fresh = requests
        assert replay == first and fresh.request_id != first.request_id
        assert owner.mmap(handle, RW) is not None
        owner.free(handle)
    rm.wait_for_status("live_chunks=0")
