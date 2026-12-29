# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Run with MARU_TEST_RM_BUILD pointing to a MARU_BUILD_TESTS build."""

import mmap
import multiprocessing
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from functools import partial
from pathlib import Path
from unittest.mock import patch

import pytest
from connect_faults import STATS_FAULTS, open_rpc_clients

from maru import MaruConfig, MaruHandler
from maru_common import MessageType
from maru_handler.rpc_client import RpcClient
from maru_resource_manager.tests import process_recovery_test as recovery
from maru_server import MaruServer, RpcServer
from maru_shm import AccessType, MaruShmClient
from maru_shm.device_scanner import uuid_to_string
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
def _handler(url, instance, local, eager, pages=1):
    config = MaruConfig(
        server_url=url,
        instance_id=instance,
        pool_size=pages * PAGE,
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


@contextmanager
def _slow_grant(url):
    started = threading.Event()
    exchange = MaruShmClient._exchange

    def observe(client, sock, kind, payload):
        if kind == MsgType.ALLOC_REQ:
            started.set()
        return exchange(client, sock, kind, payload)

    with (
        patch.object(MaruShmClient, "_exchange", observe),
        RpcClient(url) as rpc,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        assert "cxl_fd" in rpc.handshake()["capabilities"]
        job = pool.submit(rpc.request_alloc, "slow", PAGE)
        assert started.wait(recovery.START_S)
        yield job
        grant = job.result()
        assert grant.success
        assert rpc.return_alloc("slow", grant.handle.region_id)


def _store(writer, key, data):
    page = writer.alloc(len(data))
    with page.buf as buf:
        buf[:] = data
        return writer.store(key, page)


def test_slow_grant_does_not_corrupt_a_duplicate_store(start_rm, server_port):
    _, address = start_rm("capacity=3,delay_ms=2600")
    with (
        _server(address, server_port) as url,
        _handler(url, "writer", address, False, pages=2) as writer,
        _handler(url, "reader", address, False) as reader,
    ):
        assert _store(writer, "one", b"data")
        with _slow_grant(url) as grant:
            duplicate = _store(writer, "one", b"dupe")
            stats = reader._rpc.get_stats().allocation_manager
            completed_first = not grant.done()
        assert _store(writer, "two", b"more")
        values = [_read(reader.retrieve(key)) for key in ("one", "two")]
        assert values == [b"data", b"more"]
        assert duplicate and completed_first and stats.num_allocations == 2


def test_slow_grant_does_not_send_a_new_worker_to_dax(start_rm, server_port):
    _, address = start_rm("capacity=2,delay_ms=2600")
    with (
        _server(address, server_port) as url,
        RpcClient(url, timeout_ms=10000) as observer,
        patch.dict(sys.modules, torch=None),
        patch("maru_shm.device_scanner.scan_dax_devices", return_value=[]) as scan,
    ):
        config = MaruConfig(
            server_url=url,
            rm_address=address,
            pool_size=PAGE,
            chunk_size_bytes=PAGE,
            eager_map=False,
        )
        with _slow_grant(url), closing(MaruHandler(config)) as worker:
            connected = worker.connect()
        remaining = observer.list_allocations()
        assert remaining.success
        assert (scan.call_count, connected, remaining.allocations) == (0, True, [])


def test_concurrent_grants_retry_only_the_timed_out_request(
    start_rm, server_port, monkeypatch
):
    rm, address = start_rm("capacity=4,delay_ms=9000")
    ready = threading.Barrier(3, timeout=recovery.START_S)
    send = RpcClient._send_request
    attempts = {}

    def synchronize(client, kind, data):
        if kind == MessageType.REQUEST_ALLOC:
            requests = attempts.setdefault(data["instance_id"], [])
            requests.append(data.copy())
            if len(requests) == 1:
                ready.wait()
        return send(client, kind, data)

    monkeypatch.setattr(RpcClient, "_send_request", synchronize)
    with (
        _server(address, server_port) as url,
        RpcClient(url, timeout_ms=30000) as observer,
        patch.dict(sys.modules, torch=None),
        patch("maru_shm.device_scanner.scan_dax_devices", return_value=[]),
        ExitStack() as stack,
        ThreadPoolExecutor(max_workers=3) as pool,
    ):
        workers = []
        for i in range(3):
            config = MaruConfig(
                server_url=url,
                instance_id=f"owner-{i}",
                rm_address=address,
                pool_size=PAGE,
                chunk_size_bytes=PAGE,
                eager_map=False,
                use_async_rpc=False,
            )
            workers.append(stack.enter_context(closing(MaruHandler(config))))
        connected = list(pool.map(lambda worker: worker.connect(), workers))
        assert observer.list_allocations().success
        for worker, ok in zip(workers, connected, strict=True):
            if not ok:
                assert worker.connect()
        grants = observer.list_allocations()
        assert grants.success
        assert sorted(h.region_id for h in grants.allocations) == sorted(
            worker.get_owned_region_ids()[0] for worker in workers
        )
        assert all(connected)
        assert sorted(map(len, attempts.values())) == [1, 1, 2]
        assert all(
            req[0]["request_id"] and req[0] == req[-1] for req in attempts.values()
        )
    rm.wait_for_status("live_chunks=0")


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


@pytest.fixture
def local_fd_rm(start_rm, monkeypatch):
    from maru_shm import client

    rm, address = start_rm("capacity=2")
    tcp = f"127.0.0.1:{int((rm.root / 'port').read_text())}"
    monkeypatch.setattr(
        client,
        "select_local_rm",
        partial(client.select_local_rm, tcp, str(rm.state / "rm.sock")),
    )
    return rm, address


def test_server_selects_local_fd_rm(local_fd_rm, server_port):
    rm, address = local_fd_rm
    with _server(None, server_port) as url, RpcClient(url) as rpc:
        handshake = rpc.handshake()
        assert handshake["rm_address"] == address
        assert "cxl_fd" in handshake["capabilities"]
        grant = rpc.request_alloc("owner", PAGE)
        assert grant.success, grant.error
        assert rpc.return_alloc("owner", grant.handle.region_id)
    rm.wait_for_status("live_chunks=0")


def test_storage_selects_local_fd_rm(local_fd_rm):
    from tests.unit.ms_node_helpers import (
        MetadataServer,
        RawWorker,
        node_config,
        start_node,
    )

    rm, address = local_fd_rm
    directory = rm.root / "node"
    directory.mkdir()
    with closing(MetadataServer(fixed_pools=True)) as metadata:
        options = node_config(
            metadata.address,
            str(directory / "worker.sock"),
            cxl_pages=16,
            region_pages=16,
        )
        node = start_node(options)
        try:
            with closing(RawWorker(options.socket)) as worker:
                (pool,) = worker.attach().pools
                assert pool.dax.rm_address == address
        finally:
            node.stop()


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


def test_lost_expansion_reply_replays_the_granted_region(
    start_rm, server_port, monkeypatch
):
    rm, address = start_rm("capacity=3")
    with (
        _server(address, server_port) as url,
        _handler(url, "reader", address, False) as handler,
    ):
        handler.alloc(4).buf.release()
        send = handler._rpc._send_request
        grants = []

        def lose_reply(kind, data):
            reply = send(kind, data)
            if kind == MessageType.REQUEST_ALLOC:
                grants.append(reply["handle"]["region_id"])
                if len(grants) == 1:
                    return {"success": False, "error": "timeout"}
            return reply

        monkeypatch.setattr(handler._rpc, "_send_request", lose_reply)
        page = handler.alloc(4)
        page.buf.release()
        assert grants == [page.region_id, page.region_id]
        assert len(handler._rpc.list_allocations().allocations) == 2
    rm.wait_for_status("live_chunks=0")


def _wait_for(probe, expected):
    deadline = time.monotonic() + recovery.REQUEST_S
    while (seen := probe()) != expected and time.monotonic() < deadline:
        time.sleep(0.05)
    assert seen == expected


@pytest.mark.parametrize("use_async_rpc", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("fault", STATS_FAULTS)
@pytest.mark.parametrize("regions", ["fd", "dax"])
def test_failed_connect_returns_the_region_and_its_holds(
    start_rm, server_port, regions, fault, use_async_rpc
):
    rm, address = start_rm("capacity=2" if regions == "fd" else None)
    size, devices = PAGE, []
    if regions == "dax":
        size = recovery.ALIGN
        address = f"127.0.0.1:{int((rm.root / 'port').read_text())}"
        uuid = uuid_to_string(rm.identity()[0][12:28])
        devices = [(uuid, str(rm.root / "dev/dax0.0"))]
    no_device = AssertionError("host DAX device")

    def used():
        code, status = rm.ctl("status")
        assert code == 0, status
        lines = [x for x in status.splitlines() if "holds=" in x or "chunks=" in x]
        return lines, rm.stats()

    def holders():
        code, listing = rm.ctl("allocations")
        assert code == 0, listing
        return {
            int(re.search(r"region=(\d+)", line)[1]): set(
                re.findall(r"([^ ,=]+)\[epoch=", line)
            )
            for line in listing.splitlines()
        }

    def handler(instance, **options):
        return closing(
            MaruHandler(
                MaruConfig(
                    server_url=url,
                    instance_id=instance,
                    rm_address=address,
                    pool_size=size,
                    chunk_size_bytes=PAGE,
                    **options,
                )
            )
        )

    with (
        patch.dict(sys.modules, torch=None),
        patch("maru_shm.device_scanner.scan_dax_devices", return_value=devices),
        patch("maru_shm.client.scan_dax_devices", side_effect=no_device),
        patch("maru_shm.client.read_device_uuid", side_effect=no_device),
        _server(address, server_port) as url,
        open_rpc_clients() as open_rpcs,
        RpcClient(url) as observer,
        handler("owner", eager_map=False) as owner,
        handler("worker", enable_stats=True, use_async_rpc=use_async_rpc) as worker,
    ):
        assert owner.connect()
        assert _store(owner, "one", b"data")
        before, others = used(), set(open_rpcs)
        (shared,) = owner.get_owned_region_ids()
        (owner_hold,) = holders()[shared]
        at_fault = []

        with fault(lambda: at_fault.append(holders())):
            assert worker.connect() is False
        (held,) = at_fault
        (worker_hold,) = held[shared] - {owner_hold}
        (granted,) = held.keys() - {shared}
        assert held == {shared: {owner_hold, worker_hold}, granted: {worker_hold}}
        assert not worker.connected and worker.get_owned_region_ids() == []
        assert open_rpcs == others
        grants = observer.list_allocations().allocations
        assert [h.region_id for h in grants] == [shared]
        _wait_for(used, before)
        assert holders() == {shared: {owner_hold}}
        worker.close()
        worker.close()

        assert worker.connect() and worker.healthcheck()
        assert used() != before
        assert _read(worker.retrieve("one")) == b"data"
        _wait_for(lambda: "worker" in repr(observer.get_stats().stats_manager), True)
        worker.close()
        _wait_for(used, before)
        assert _read(owner.retrieve("one")) == b"data"
