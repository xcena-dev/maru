# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""SSD across node runs: teardown, generation, renewal and NODE_OPEN replay
through real NodeRun starts and stops."""

import collections
import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maru_common.ms_rpc import MsRpcClient, RpcUnknownError
from maru_common.node_protocol import process_start_time
from maru_common.protocol import MessageType
from maru_common.storage_types import ItemResult, Key, Status
from maru_storage_service.drivers import ssd, ssd_extents, ssd_io
from maru_storage_service.drivers.ssd_extents import Extent
from maru_storage_service.gpu.service import GpuNode
from maru_storage_service.gpu.ssd_staging import Owner
from maru_storage_service.page_table import PageState
from tests.unit import ms_node_helpers
from tests.unit.ms_fakes import FakeWorker, RpcWire
from tests.unit.ms_node_helpers import wait_until
from tests.unit.ssd_harness import PAGE, end_runs, next_run, reattached
from tests.unit.ssd_harness import attached as attached
from tests.unit.ssd_harness import pool_file as pool_file
from tests.unit.test_ms_memory_role import memory as memory


@pytest.fixture
def catalog(monkeypatch):
    """The NodeServer of the next ``attached``; its nodes heartbeat every 50 ms."""
    from maru_server.node_server import NodeServer

    made = []

    def node_server():
        made.append(NodeServer(heartbeat_s=0.05))
        return made[-1]

    monkeypatch.setattr(ms_node_helpers, "NodeServer", node_server)
    return made


def header_generation(a) -> int:
    with open(Path(a.config.top.options["path"]) / "pool.data", "rb") as f:
        return ssd._HEADER.unpack(f.read(ssd._HEADER.size))[8]


def expire_node_session(catalog) -> None:
    ms = catalog[0].ms_service
    with ms.lock:
        ms.registry.nodes["node"].session.deadline = 0


def read_value(a, key):
    """Read ``key`` once the current run serves it: a read right after a run
    change may miss until the worker and the Catalog see the new run."""
    wait_until(lambda: a.client.server_conn.session_node_epoch == a.node.node_epoch)
    lease = wait_until(
        lambda: a.client.start_retrieve([key]).result()[0], what=f"{key} served"
    )
    try:
        return bytes(lease.view)
    finally:
        lease.release()


def lose_first_open(monkeypatch, before_loss=lambda request: None):
    """The reply of the next initial NODE_OPEN is lost; returns each
    (request, reply) of initial NODE_OPENs."""
    call, opens = MsRpcClient.call, []

    def lossy(client, code, request, timeout_s=None):
        reply = call(client, code, request, timeout_s)
        if code == MessageType.NODE_OPEN and not request.renew:
            opens.append((request, reply))
            if len(opens) == 1:
                before_loss(request)
                raise RpcUnknownError("lost NODE_OPEN reply")
        return reply

    monkeypatch.setattr(MsRpcClient, "call", lossy)
    return opens


@pytest.mark.parametrize(
    "attached",
    [{"io_threads": 1, "staging_size": 8 * PAGE, "staging_max_bytes": 8 * PAGE}],
    indirect=True,
)
def test_teardown_closes_admission_cancels_queue_and_commit_submission(
    attached, monkeypatch
):
    a = attached
    run, store = a.node, a.node.store
    location = a.store("b", b"b")
    ops, executor = run.local.ssd_ops, run.tier("ssd").executor
    finish = Mock(wraps=ops._finish)
    monkeypatch.setattr(ops, "_finish", finish)
    commit, commits = store.metadata.commit, []
    committing, stopping = threading.Event(), threading.Event()

    def held_commit(items):
        reply = commit(items)
        commits.append(items)
        committing.set()
        assert stopping.wait(5)
        return reply

    monkeypatch.setattr(store.metadata, "commit", held_commit)
    wait_until(lambda: a.client.credits.unused_bytes >= 3 * PAGE)
    handles = [a.client.alloc(1) for _ in range(3)]
    in_commit = a.client.store_async(["c"], handles[:1])
    assert committing.wait(2)
    transfer, transfers = ssd_extents.transfer, []
    entered, resume = threading.Event(), threading.Event()

    def held(*args, **kwargs):
        transfers.append(kwargs["write"])
        entered.set()
        assert resume.wait(5)
        return transfer(*args, **kwargs)

    monkeypatch.setattr(ssd_extents, "transfer", held)
    post, answers = a.endpoint.post_response, []

    def answer(header, reply):
        if type(reply).__name__ in ("StageResponse", "SsdWriteResponse"):
            answers.append((type(reply).__name__, a.endpoint.closed))
        post(header, reply)

    monkeypatch.setattr(a.endpoint, "post_response", answer)
    run._owns_ownership = False
    try:
        running = a.client.store_async(["running"], handles[1:2])
        assert entered.wait(2)
        queued_read = a.client.start_retrieve(["b"], offthread=True)
        queued_write = a.client.store_async(["queued"], handles[2:])
        wait_until(lambda: executor.live == 3)
        finish.reset_mock()
        stopper = threading.Thread(target=run.stop)
        stopper.start()
        wait_until(lambda: store._stopping)
        stopping.set()
        stopper.join(10)
        assert not stopper.is_alive() and run.teardown_failed is None
        # The queue is cancelled without I/O; the running write goes on.
        cancelled = [ssd_io.Result.CANCELLED] * 2
        assert [c.args[-1] for c in finish.call_args_list] == cancelled
        assert transfers == [True] and len(commits) == 1
        assert not run.ssd_file._drain.drained
        owner = Owner("probe", os.getpid(), process_start_time(os.getpid()))
        fresh = run.staging_ledger.attach(
            run.pools, owner, owner.pid, 1, {}, size=PAGE, limit=1 << 30, alignment=512
        )
        fresh.sent()
        try:
            item = Extent(Key("ns", "b"), location, 0, location.length)
            status = ops.submit(
                fresh,
                "I",
                "ns",
                [item],
                write=False,
                deadline=time.monotonic() + 5,
                done=lambda _: pytest.fail("admitted after teardown"),
            )
            assert status == "CANCELLED"
        finally:
            fresh.retire()
    finally:
        stopping.set()
        resume.set()
    try:
        wait_until(lambda: run.ssd_file._drain.drained)
        assert [c.args[-1] for c in finish.call_args_list] == [
            *cancelled,
            ssd_io.Result.DONE,
        ]
        # No COMMIT after the stop: both written pages stay PENDING.
        assert len(commits) == 1
        assert run.pools.bytes_in(PageState.PENDING) == 2 * PAGE
        assert not ops._worker_bytes and not ops._instance_bytes
        assert sorted(answers) == [("SsdWriteResponse", True), ("StageResponse", True)]
        for pending in (in_commit, running, queued_write):
            assert pending.result(2) == [False]
        assert queued_read.result() == [None]
    finally:
        run.ssd_file.close()
        run.staging_ledger.close()
        run._ownership.close()


@pytest.mark.parametrize("attached", [{"timeout_s": 0.05}], indirect=True)
def test_start_failure_after_bump_keeps_drain_ledger(attached, monkeypatch):
    a = attached
    generation = header_generation(a)
    serve = GpuNode.serve
    entered, resume = threading.Event(), threading.Event()

    def held():
        entered.set()
        assert resume.wait(5)

    def serve_then_fail(role, run):
        serve(role, run)
        job = ssd_io.Job(held, lambda _: None)
        executor = run.tier("ssd").executor
        assert executor.submit_batch(
            collections.deque([job]), write=False, publishing=lambda: None
        )
        assert entered.wait(2)
        raise RuntimeError("start failed after serving")

    try:
        with monkeypatch.context() as m:
            m.setattr(GpuNode, "serve", serve_then_fail)
            with pytest.raises(RuntimeError, match="after serving"):
                next_run(a)
        assert a.node.wait_finished(0) and a.node.teardown_failed is None
        assert header_generation(a) == generation + 1
        run = next_run(a)
        assert run.tier("ssd").file is None and not run.pool_registrations
        assert header_generation(a) == generation + 1
        resume.set()
        wait_until(lambda: run.ssd_file._drain.drained)
        run = next_run(a)
        assert run.tier("ssd").file.info.pool_generation == generation + 2
        assert header_generation(a) == generation + 2
    finally:
        resume.set()
        end_runs(a)


def test_normal_renew_keeps_generation_staging_and_attach(
    catalog, attached, monkeypatch
):
    a = attached
    a.store()
    run, reader, endpoint = a.node, a.reader, a.endpoint
    info, staging = run.tier("ssd").file.info, endpoint.staging
    generation, used = header_generation(a), run.staging_ledger.used
    session = run.server.session
    start_run = Mock(wraps=run.ssd_file.start_run)
    monkeypatch.setattr(run.ssd_file, "start_run", start_run)
    transfer = ssd_extents.transfer
    entered, resume = threading.Event(), threading.Event()

    def held(*args, **kwargs):
        entered.set()
        assert resume.wait(5)
        return transfer(*args, **kwargs)

    monkeypatch.setattr(ssd_extents, "transfer", held)
    pending = a.read(offthread=True)
    try:
        assert entered.wait(2)
        expire_node_session(catalog)
        wait_until(lambda: run.server.renewals == 1)
        assert run.server.session != session and run.ended is None
        assert not start_run.called and header_generation(a) == generation
        assert run.tier("ssd").file.info == info
        workers = run.manager.workers
        assert workers.endpoint(a.client.identity.incarnation) is endpoint
        assert not endpoint.closed and endpoint.staging is staging
        assert not staging.retired and run.staging_ledger.used == used
        assert a.client._ssd is reader and not reader.closed
        assert run.pools.io_ref_count == 1 and not pending.done()
    finally:
        resume.set()
    (lease,) = pending.result()
    assert bytes(lease.view) == b"hello"
    lease.release()
    assert read_value(a, "k") == b"hello"
    assert a.client._ssd is reader and a.reader.desc.staging_id == staging.id


def test_first_open_replay_returns_same_epoch_pool_adopted_and_pins(
    catalog, attached, monkeypatch
):
    a = attached
    a.store("k", b"kept")
    ms = catalog[0].ms_service
    generation = header_generation(a)
    wire = RpcWire(a.config.server, ms)
    pins = []

    def pin_before_replay(request):
        # A worker of the new run pins the adopted key before the replay.
        node = SimpleNamespace(node_id="node", epoch=request.node_epoch)
        worker = FakeWorker(wire, node)
        assert worker.open().status == Status.OK
        (item,) = worker.lookup(Key("ns", "k")).items
        assert item.result == ItemResult.HIT
        pins.append(ms.pins.get(item.pin_id))

    def state():
        with ms.lock:
            node = ms.registry.nodes["node"]
            return (
                node.node_epoch,
                node.epoch_seq,
                node.session.token,
                list(node.adopted),
                {p.pool_id: p.registration for p in ms.catalog.pools_of("node")},
                {p.pin_id: p for p in ms.pins.held_by(pins[0].holder)},
                len(ms.pins),
                [e.location for e in ms.catalog.locations(Key("ns", "k"))],
            )

    opens = lose_first_open(monkeypatch, pin_before_replay)
    reader = a.reader
    try:
        run = next_run(a)
        (request, first), (replayed_request, replayed) = opens
        assert replayed_request == request and replayed.status == Status.OK
        assert replayed.epoch_seq == first.epoch_seq == run.server.epoch_seq
        assert replayed.adopted == first.adopted
        assert replayed.pool_registrations == first.pool_registrations
        (adopted,) = replayed.adopted
        assert adopted == run.tier("ssd").file.info
        assert adopted.pool_generation == header_generation(a) == generation + 1
        assert run.adopted == [adopted.pool_id]
        assert ms.pins.get(pins[0].pin_id) == pins[0]
        reattached(a, reader)
        assert read_value(a, "k") == b"kept"
        # Once the next run is installed, the replay is refused and changes nothing.
        reader = a.reader
        installed = next_run(a)
        before = state()
        assert wire.call(MessageType.NODE_OPEN, request).status == Status.REJECTED
        assert state() == before and before[0] == installed.node_epoch
        assert installed.server.heartbeat([]).status == Status.OK
        reattached(a, reader)
        assert read_value(a, "k") == b"kept"
    finally:
        wire.close()
        end_runs(a)


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
def test_memory_restart_waits_for_io_and_keeps_exposed_read_leases(memory, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from maru_common import remote_protocol as wire
    from maru_storage_service.service import StorageService
    from tests.unit.ssd_harness import pause_call

    code = wire.RemoteMessageType
    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == ItemResult.ADDED

    def stage(conn, desc, seq):
        loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
        req = wire.StageRequest(
            seq, "reader", desc.ssd_registration, [wire.StageItem(key, loc)], 5000
        )
        return conn.call(code.STAGE, req, 3)

    ready = stage(conn, hello.stage, 1).items[0]
    assert ready.end == wire.StageEnd.READY
    other, _ = memory.connect(node_id="other")
    old = memory.node
    new = StorageService(memory.config, make_transport=old.make_transport)
    new._ownership, new.ssd_file, new.staging_regions = (
        old._ownership,
        old.ssd_file,
        old.staging_regions,
    )
    memory.nodes.append(new)
    old._owns_ownership = False
    entered, resume = pause_call(monkeypatch, ssd_extents, "transfer")
    starting = threading.Event()
    start_file = old.ssd_file.start_run

    def open_file(*args, **kwargs):
        starting.set()
        return start_file(*args, **kwargs)

    monkeypatch.setattr(old.ssd_file, "start_run", open_file)
    with ThreadPoolExecutor() as threads:
        pending = threads.submit(stage, other, hello.stage, 1)
        try:
            assert entered.wait(2)
            old.stop()
            restarting = threads.submit(new.start)
            assert starting.wait(2)
            memory.parts = new.role.parts
            _, busy = memory.connect()
            assert (busy.status, busy.refusal) == (
                Status.BUSY,
                wire.HelloRefusal.NOT_READY,
            )
        finally:
            resume.set()
        restarting.result(4)
        with pytest.raises(ConnectionError):
            pending.result(3)

    memory.node = new
    conn, current = memory.connect(node_epoch="next-gpu-run")
    assert current.status == Status.OK and current.node_epoch != hello.node_epoch
    assert stage(conn, current.stage, 1).status == Status.BUSY
    notice = wire.Unstaged(
        hello.node_epoch, ready.lease, ready.offset, wire.UnstageEnd.DONE
    )
    release = wire.UnstageRequest("reader", [notice])
    conn.call(code.UNSTAGE, release, 3)
    assert stage(conn, current.stage, 2).items[0].end == wire.StageEnd.READY
    conn.call(code.UNSTAGE, release, 3)
    assert stage(conn, current.stage, 3).status == Status.BUSY
