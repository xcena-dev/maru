# SPDX-License-Identifier: Apache-2.0
"""Direct reader ownership and instance-domain writer contracts."""

import dataclasses
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from queue import Queue
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from maru_common import remote_protocol as peer_wire
from maru_common.config import MaruConfig
from maru_common.node_protocol import NodeMessageType, RemoteStageResponse
from maru_common.protocol import LookupAndPinResponse
from maru_common.remote_protocol import TransferEnd
from maru_common.storage_types import (
    HINT_CAPABILITY,
    ItemOutcome,
    ItemResult,
    Location,
    MissReason,
    PoolKind,
    ReadPeer,
    RemotePool,
    StagePeer,
    Status,
    WriteAgent,
    WriteDomain,
)
from maru_handler.client.storage_conn import SSD_BUSY
from maru_handler.client.worker_rdma import _KEPT_UNTIL_EXIT, WorkerRdma
from maru_remote.transport import NixlTransport, buffer_address
from tests.unit.remote_fakes import FakeNixlAgent
from tests.unit.remote_transport_fakes import FakeTransport

PAGE = 4096


class StageConnection:
    closed = False

    def __init__(self, max_items):
        self.seq = 0
        self.frames = []
        self.releases = Queue()
        self.max_items = max_items
        self.attach_response = SimpleNamespace(ssd_frame_items=max_items)

    def submit_ssd(self, code, make, *, nowait, deadline=None, inline=False):
        if code == NodeMessageType.UNSTAGE:
            req = make()
            return self.submit(code, req, deadline=deadline) if req else None
        assert code == NodeMessageType.REMOTE_STAGE and nowait
        req = make()
        assert req.seq > self.seq and 0 < len(req.items) <= self.max_items
        self.seq = req.seq
        self.frames.append(req)
        future = Future()
        future.set_result(
            RemoteStageResponse(
                Status.OK,
                op=req.seq,
                items=[
                    peer_wire.StageAnswer(
                        peer_wire.StageEnd.READY, i + 1, item.location.offset
                    )
                    for i, item in enumerate(req.items)
                ],
            )
        )
        return future

    def submit(self, code, req, *, deadline):
        assert code == NodeMessageType.UNSTAGE
        for item in req.items:
            self.releases.put(item)
        future = Future()
        future.set_result(peer_wire.UnstageResponse(Status.OK))
        return future


@pytest.fixture
def env(request):
    settings = getattr(request, "param", {})
    name = uuid.uuid4().hex
    memory = bytearray(b"a" * PAGE + b"b" * PAGE)
    memory.extend(bytes(settings.get("extra_pages", 0) * PAGE))
    remote = NixlTransport(f"read-{name}", agent=FakeNixlAgent(f"read-{name}"))
    registration = remote.register(buffer_address(memory), len(memory))
    config = MaruConfig(
        maru_node="/unused",
        engine_id="engine",
        cache_namespace="ns",
        instance_id="instance",
        auto_connect=False,
        pin_pools=False,
        chunk_size_bytes=PAGE,
        rdma_staging_size=settings.get("slots", 4) * PAGE,
        rdma_timeout_s=1.0,
        rdma_load_reserve=settings.get("load_reserve", 0.0),
    )
    reader = WorkerRdma(
        config,
        PAGE,
        transport_factory=FakeTransport,
        progress=settings.get("progress", False),
    )
    pool = RemotePool(
        "memory-pool",
        PoolKind.DRAM,
        1,
        len(memory),
        buffer_address(memory),
        remote.metadata(),
        7,
    )
    peer = ReadPeer(
        "memory",
        "memory-run",
        remote._agent.name,
        remote.metadata(),
        [pool],
        "boot:1",
        1,
        True,
    )
    if settings.get("incremental"):
        pool = dataclasses.replace(
            pool, metadata=remote.partial_metadata(registration), page_size=PAGE
        )
        peer = dataclasses.replace(peer, pools=[pool], incremental=True)
    conn = None
    if settings.get("staged"):
        conn = StageConnection(settings.get("max_frame_items", 2))
        peer = dataclasses.replace(
            peer,
            pools=[],
            stage=StagePeer(pool, "ssd:memory:/pool", 7, conn.max_items, 2, 2),
        )
        reader.attach_connection(conn, drop_credits=True)
        reader.notify_peers([peer], conn)
    else:
        reader.notify_peers([peer])
    unpins = []

    def outcome(offset=0, pin=None, **kwargs):
        return ItemOutcome(
            ItemResult.HIT,
            location=Location(
                peer.stage.ssd_pool_id if conn else pool.pool_id,
                f"alloc-{offset}",
                1,
                offset,
                PAGE,
                PoolKind.SSD if conn else PoolKind.DRAM,
            ),
            pin_id=pin or uuid.uuid4().hex,
            pool_registration=7,
            **kwargs,
        )

    def start(hit=None, **kwargs):
        return reader.start(hit or outcome(), reader.capture(), unpins.extend, **kwargs)

    class Env:
        pass

    e = Env()
    e.reader, e.agent, e.remote, e.memory, e.pool, e.peer = (
        reader,
        reader.transport.agent,
        remote,
        memory,
        pool,
        peer,
    )
    e.conn = conn
    e.unpins, e.outcome, e.start = unpins, outcome, start
    yield e
    reader.close()
    remote.close()


def answer(outcomes):
    """A LOOKUP_AND_PIN answer of ``outcomes``, as ServerConn gives it."""
    return LookupAndPinResponse.of(list(outcomes)).unpack()


def take(env, request=None):
    request = request or env.start()
    env.reader.progress()
    return request.result()


@pytest.fixture
def with_slot_contention(env, monkeypatch):
    lock = threading.Lock()
    contended = threading.Event()

    class ObservedLock:
        def acquire(self, blocking=True):
            if lock.acquire(False):
                return True
            contended.set()
            return blocking and lock.acquire()

        __enter__ = acquire
        release = lock.release
        locked = lock.locked

        def __exit__(self, *args):
            lock.release()

    monkeypatch.setattr(
        env.reader, "_slot_available", threading.Condition(ObservedLock())
    )

    def run(fn, *args):
        with ThreadPoolExecutor(max_workers=1) as executor:
            with lock:
                pending = executor.submit(fn, *args)
                assert contended.wait(5)
            return pending.result(5)

    return run


def test_slot_stays_until_the_gpu_copy_ends(env, with_slot_contention):
    read = take(env, with_slot_contention(env.start))
    assert bytes(read.view) == b"a" * PAGE
    assert env.reader.capacity() == 3
    assert len(env.unpins) == 1
    env.reader.progress()
    assert env.reader.capacity() == 3
    read.release()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("env", [{}, {"incremental": True}], indirect=True)
def test_reannounced_read_peer_recovers_without_reusing_the_failed_slot(
    env, monkeypatch
):
    now = time.monotonic()
    monkeypatch.setattr(time, "monotonic", lambda: now)
    env.agent.stall = True
    failed = env.start()
    assert env.agent.fail_stalled(late=True) == 1
    assert take(env, failed) is None and failed.reason == "io_error"

    env.agent.stall = False
    env.reader.notify_peers([env.peer])
    now += 1
    env.reader.refresh_peers()
    read = take(env, env.start(env.outcome(PAGE)))
    assert read is not None and read.flight.slot != failed.flight.slot
    assert env.agent.deliver_late() == 1
    assert bytes(read.view) == b"b" * PAGE
    read.release()
    assert env.reader.snapshot()["kept_slots"] == 1
    assert env.reader.capacity() == 3


def test_read_peer_reconnect_leaves_pending_transfers_connected(env, monkeypatch):
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    env.agent.stall = True
    pending = env.start(deadline=now + 10)
    env.agent.fail_next = True
    failed = env.start(env.outcome(PAGE))
    assert take(env, failed) is None
    env.reader.notify_peers([env.peer])
    assert env.peer.agent_name in env.agent.peers
    assert not pending.flight.pending.finished
    miss = env.start(env.outcome(PAGE))
    assert miss.result() is None and miss.reason == "no_peer"

    env.agent.stall = False
    assert env.agent.finish_stalled() == 1
    env.reader.progress()
    assert pending.result() is None
    now += 1
    env.reader.notify_peers([env.peer])
    read = take(env)
    assert bytes(read.view) == b"a" * PAGE
    read.release()
    assert env.reader.capacity() == 3


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
def test_peer_withdrawal_waits_for_a_read_post_during_reconnect(
    env, monkeypatch, batched
):
    reader = env.reader
    env.agent.fail_next = True
    assert take(env) is None
    loading, posting = threading.Event(), threading.Event()
    withdrawing, resume_post = threading.Event(), threading.Event()
    add_peer, post = reader.transport.add_peer, reader.transport.post_locked
    order = []

    def reload_peer(*args, **kwargs):
        loaded = add_peer(*args, **kwargs)
        loading.set()
        assert withdrawing.wait(2)
        return loaded

    def pause_post(op, peer, pairs):
        posting.set()
        assert resume_post.wait(2)
        pending = post(op, peer, pairs)
        order.append((op, peer, pending.direct_state))
        return pending

    def read():
        batch = [] if batched else None
        request = env.start(batch=batch, deadline=time.monotonic() + 5)
        if batched:
            reader.post_reads(batch)
        return request

    def withdraw():
        withdrawing.set()
        reader.notify_peers([])
        order.append("withdrawn")

    monkeypatch.setattr(reader.transport, "add_peer", reload_peer)
    monkeypatch.setattr(reader.transport, "post_locked", pause_post)
    peer = reader._peers[env.pool.pool_id]
    with ThreadPoolExecutor(max_workers=3) as threads:
        keeper = threads.submit(reader.refresh_peers)
        try:
            assert loading.wait(2)
            first = threads.submit(read)
            assert posting.wait(2)
            notice = threads.submit(withdraw)
            keeper.result(2)
            assert not notice.done()
            assert reader._peers[env.pool.pool_id] is peer
        finally:
            resume_post.set()
        request = first.result(2)
        notice.result(2)

    assert take(env, request) is None and request.reason == "generation"
    miss = read()
    assert miss.result() is None and miss.reason == "no_peer"
    assert order == [("READ", env.peer.agent_name, "DONE"), "withdrawn"]


def test_read_peer_reconnect_limits_failed_loads(env, monkeypatch):
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    env.agent.fail_next = True
    assert take(env) is None
    load = env.agent.add_remote_agent
    attempts = []

    def fail_once(metadata):
        attempts.append(metadata)
        if len(attempts) == 1:
            raise RuntimeError("metadata unavailable")
        return load(metadata)

    monkeypatch.setattr(env.agent, "add_remote_agent", fail_once)
    env.reader.notify_peers([env.peer])
    env.reader.notify_peers([env.peer])
    assert attempts == [env.peer.agent_metadata]
    assert env.start().result() is None
    now += 1
    env.reader.notify_peers([env.peer])
    read = take(env)
    assert bytes(read.view) == b"a" * PAGE
    read.release()
    assert len(attempts) == 2 and env.reader.capacity() == 3


def test_healthy_read_peer_refresh_leaves_the_post_lock_to_transfers(env):
    refresh = threading.Thread(target=env.reader.refresh_peers)
    with env.reader.transport._lock:
        refresh.start()
        refresh.join(1)
        blocked = refresh.is_alive()
    refresh.join(1)
    assert not blocked


def test_progress_polls_reads_quickly_and_idles_while_the_gpu_owns_a_slot(env):
    env.agent.stall = True
    request = env.start(deadline=time.monotonic() + 1)
    waits, reads = [], []

    class Wake:
        def wait(self, timeout=None):
            waits.append(timeout)
            if len(waits) == 1:
                assert not request.ready.is_set()
                env.agent.finish_stalled()
            else:
                assert request.ready.is_set()
                reads.append(request.result())
                assert reads[0] is not None
                assert env.reader.capacity() == 3
                env.reader.closed = True

        def clear(self):
            pass

    wake = env.reader._wake
    env.reader._wake = Wake()
    try:
        env.reader._run()
    finally:
        env.reader._wake = wake
        env.reader.closed = False
        for read in reads:
            read.release()
    assert waits[0] > 0 and waits[1] is None
    assert env.reader.capacity() == 4


def test_batched_reads_share_a_transfer_and_keep_each_gpu_slot(env, monkeypatch):
    batch, posts, polls = [], [], []
    env.agent.stall = True
    requests = [env.start(env.outcome(offset), batch=batch) for offset in (0, PAGE)]
    assert all(r.flight.pending is None for r in requests)
    post = env.reader.transport.post_locked
    poll = env.reader.transport.poll_nowait

    def posted(op, peer, pairs):
        assert env.reader.gate.locked()
        assert all(r.flight in env.reader._flights for r in requests)
        assert len(env.reader._free) == 2
        posts.append(pairs)
        return post(op, peer, pairs)

    def polled(pending):
        polls.append(pending)
        return poll(pending)

    monkeypatch.setattr(env.reader.transport, "post_locked", posted)
    monkeypatch.setattr(env.reader.transport, "poll_nowait", polled)
    env.reader.post_reads(batch)
    assert len(posts) == 1 and len(posts[0]) == 2
    assert requests[0].flight.pending is requests[1].flight.pending
    env.reader.progress()
    assert len(polls) == 1
    env.agent.finish_stalled()
    env.reader.progress()
    first, second = [r.result() for r in requests]
    assert bytes(first.view) == b"a" * PAGE
    assert bytes(second.view) == b"b" * PAGE
    assert len(env.unpins) == 2
    first.release()
    assert env.reader.capacity() == 3
    second.release()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("with_live", [False, True])
def test_expired_reserved_reads_are_not_posted(env, monkeypatch, with_live):
    now = 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    batch, posts = [], []
    expired = env.start(deadline=101, batch=batch)
    if with_live:
        live = env.start(env.outcome(PAGE), deadline=105, batch=batch)
    post = env.reader.transport.post_locked

    def record(op, peer, pairs):
        posts.append((op, len(pairs)))
        return post(op, peer, pairs)

    monkeypatch.setattr(env.reader.transport, "post_locked", record)
    now = 102
    env.reader.post_reads(batch)
    assert posts == ([("READ", 1)] if with_live else [])
    assert env.reader.capacity() == env.reader.slot_count - int(with_live)
    assert expired.ready.is_set()
    assert expired.result() is None and expired.reason == "timeout"
    if with_live:
        env.reader.progress()
        read = live.result()
        assert bytes(read.view) == b"b" * PAGE
        read.release()
    assert len(env.unpins) == len(batch)
    assert env.reader.capacity() == env.reader.slot_count


def test_a_consumer_does_not_hide_an_undecided_joiners_invalidation(env):
    env.agent.stall = True
    first, second = env.start(), env.start()
    env.agent.finish_stalled()
    env.reader.progress()
    read = first.result()
    assert read is not None
    env.reader.advance()
    env.reader.progress()
    assert second.result() is None and second.reason == "generation"
    assert env.reader.capacity() == 3
    read.release()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("change", ["generation", "peer", "current"])
def test_batched_reads_recheck_lifetimes_before_post(env, monkeypatch, change):
    batch, posts = [], []
    current = [True]
    first = env.start(batch=batch, current=lambda: current[0])
    second = env.start(env.outcome(PAGE), batch=batch)
    if change == "generation":
        env.reader.advance()
    elif change == "peer":
        env.reader.notify_peers([dataclasses.replace(env.peer, conn_gen=2)])
    else:
        current[0] = False
    post = env.reader.transport.post_locked

    def posted(op, peer, pairs):
        posts.append(pairs)
        return post(op, peer, pairs)

    monkeypatch.setattr(env.reader.transport, "post_locked", posted)
    env.reader.post_reads(batch)
    env.reader.progress()
    assert first.result() is None and first.reason == "generation"
    read = second.result()
    if change == "current":
        assert len(posts) == 1 and len(posts[0]) == 1
        assert bytes(read.view) == b"b" * PAGE
        read.release()
    else:
        assert not posts and read is None
    assert len(env.unpins) == 2
    assert env.reader.capacity() == 4


@pytest.mark.parametrize(
    "env,complete",
    [({}, True), ({}, False), ({"staged": True}, True)],
    indirect=["env"],
)
def test_uncertain_batch_keeps_every_slot_until_completion(env, monkeypatch, complete):
    batch = []
    env.agent.stall = True
    requests = [env.start(env.outcome(offset), batch=batch) for offset in (0, PAGE)]
    post = env.reader.transport.post_locked

    def uncertain(*args):
        pending = post(*args)
        error = RuntimeError("post failed")
        error.pending_transfer = pending
        raise error

    monkeypatch.setattr(env.reader.transport, "post_locked", uncertain)
    env.reader.post_reads(batch)
    staged = env.peer.stage is not None
    if staged:
        env.reader.progress()
        same = env.start()
        assert same.result() is None and same.reason == "kept_limit"
    assert all(r.result() is None and r.reason == "io_error" for r in requests)
    assert env.reader.snapshot()["free_slots"] == 2
    assert env.reader.capacity() == 0
    if not staged:
        assert not env.unpins
    if complete:
        env.agent.finish_stalled()
    else:
        env.agent.fail_stalled(late=True)
    env.reader.progress()
    if not staged:
        assert len(env.unpins) == (2 if complete else 0)
    assert env.reader.snapshot()["free_slots"] == (4 if complete else 2)
    if not complete:
        env.agent.deliver_late()
        env.reader.progress()
        assert env.reader.snapshot()["free_slots"] == 2


def test_busy_batch_post_misses_without_posting_or_leaking_slots(env):
    batch = []
    requests = [env.start(env.outcome(offset), batch=batch) for offset in (0, PAGE)]
    for request in requests:
        request.deadline = time.monotonic()
    with env.reader.gate:
        env.reader.post_reads(batch)
    assert all(r.flight.pending is None for r in requests)
    assert all(r.result() is None and r.reason == "gate_busy" for r in requests)
    assert len(env.unpins) == 2
    assert env.reader.capacity() == 4


def test_joined_copies_free_the_slot_after_the_last(env):
    env.agent.stall = True
    first, second = env.start(), env.start()
    assert first.flight is second.flight
    env.agent.finish_stalled()
    env.reader.progress()
    a, b = first.result(), second.result()
    assert a is not None and b is not None
    a.release()
    assert env.reader.capacity() == 3
    b.release()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("env", [{}, {"staged": True}], indirect=True)
def test_finished_copy_keeps_the_slot_for_undecided_joiners(env):
    env.agent.stall = True
    first, second = env.start(), env.start()
    if env.conn:
        env.reader.progress()
        assert sorted(env.unpins) == sorted(
            [first.outcome.pin_id, second.outcome.pin_id]
        )
    env.agent.finish_stalled()
    env.reader.progress()
    a = first.result()
    a.release()
    assert env.reader.capacity() == 3
    b = second.result()
    assert bytes(b.view) == b"a" * PAGE
    b.release()
    assert env.reader.capacity() == 4


def test_a_finished_copy_is_not_cached(env):
    first = take(env)
    env.memory[:PAGE] = b"c" * PAGE
    second = take(env)
    assert bytes(first.view) == b"a" * PAGE
    assert bytes(second.view) == b"c" * PAGE
    assert first.flight is not second.flight
    first.release()
    second.release()


@pytest.mark.parametrize("which", ["gate", "transport", "poll"])
def test_busy_post_is_a_terminal_miss(env, which):
    lock = env.reader.gate if which == "gate" else env.reader.transport._lock
    if which == "poll":
        request = env.start()
        lock = request.flight.pending._poll_lock
    lock.acquire()
    try:
        if which != "poll":
            request = env.reader.start(env.outcome(), 0, env.unpins.extend)
            assert request.done()
            assert request.result() is None
        else:
            env.reader.progress()
            assert not request.done()
    finally:
        lock.release()
    if which == "poll":
        take(env, request).release()
    else:
        env.reader.progress()
        assert request.result() is None
        assert env.reader.capacity() == 4


@pytest.mark.parametrize(
    "which,operation,hold",
    [
        (which, operation, hold)
        for which in ("gate", "transport")
        for operation in ("read", "write")
        for hold in (0.050, 2.0)
    ]
    + [("gate", "ssd_capacity", 0.005), ("gate", "ssd_capacity", 0.011)],
)
def test_transfer_waits_for_the_lock_until_its_deadline(
    env, writer, client, monkeypatch, which, operation, hold
):
    reader = env.reader
    buffer = reader.alloc_write(writer[3], PAGE)
    buffer.view[:] = b"w" * PAGE
    contended = threading.Event()
    lock = threading.RLock()
    now = 100.0
    ssd_budget = 0.010
    expired_write = (
        which == "gate"
        and operation == "write"
        and hold >= reader.config.rdma_timeout_s
    )
    expire, cleanup = threading.Event(), threading.Event()

    class ContendedLock:
        def acquire(self, blocking=True, timeout=-1):
            if lock.acquire(False):
                return True
            if not blocking:
                return False
            start = now
            contended.set()
            if operation == "ssd_capacity" and 0 <= timeout <= hold:
                assert expire.wait(5)
                return False
            if expired_write:
                if timeout >= 0:
                    assert expire.wait(5)
                    return False
                cleanup.set()
            assert lock.acquire(timeout=5)
            if timeout >= 0 and now - start >= timeout:
                lock.release()
                return False
            return True

        __enter__ = acquire
        release = lock.release

        def __exit__(self, *args):
            lock.release()

    def transfer():
        if operation == "ssd_capacity":
            # The remaining budget of a load submitted earlier.
            with reader.stages._request(now + ssd_budget):
                return client.retrieve_capacity(offthread=True)
        if operation == "write":
            return reader.write(buffer)
        return env.start()

    with monkeypatch.context() as patch, ThreadPoolExecutor(1) as threads:
        patch.setattr(time, "monotonic", lambda: now)
        if which == "gate":
            patch.setattr(reader, "gate", ContendedLock())
        else:
            patch.setattr(reader.transport, "_lock", ContendedLock())
            patch.setattr(reader.transport, "_released", threading.Condition(lock))
        with lock:
            result = threads.submit(transfer)
            assert contended.wait(5)
            now += hold
            if operation == "ssd_capacity" and hold >= ssd_budget:
                expire.set()
                assert result.result(5) == 0
            if expired_write:
                result.add_done_callback(lambda _: cleanup.set())
                expire.set()
                assert cleanup.wait(5)
                assert reader.owns_credit(buffer.location)
                assert not buffer.released
        answer = result.result(5)
        if operation == "ssd_capacity":
            assert answer == (reader.slot_count - 1 if hold < ssd_budget else 0)
        elif operation == "read":
            read = take(env, answer)
            if hold < reader.config.rdma_timeout_s:
                assert bytes(read.view) == b"a" * PAGE
                read.release()
            else:
                assert read is None
            assert env.unpins == [answer.outcome.pin_id]
        elif hold < reader.config.rdma_timeout_s:
            assert answer == TransferEnd.DONE and env.memory[:PAGE] == b"w" * PAGE
        else:
            assert answer == TransferEnd.NOT_POSTED and env.memory[:PAGE] == b"a" * PAGE
            assert not reader.owns_credit(buffer.location) and buffer.released
    reader.release_write(buffer)
    assert reader.capacity() == reader.slot_count


def test_hit_decision_obeys_the_same_gate(env):
    request = env.start()
    env.reader.progress()
    request.deadline = time.monotonic()
    with env.reader.gate:
        assert request.result() is None
    assert request.reason == "gate_busy"
    env.reader.progress()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("env", [{"slots": 64, "progress": True}], indirect=True)
def test_repeated_starts_with_progress_have_no_gate_busy_misses(env, monkeypatch):
    polling_threads = []
    poll = env.reader.transport.poll_nowait

    def observe(pending):
        polling_threads.append(threading.current_thread())
        return poll(pending)

    monkeypatch.setattr(env.reader.transport, "poll_nowait", observe)
    requests = []
    for i in range(64):
        assert env.reader.capacity() > 0
        generation = env.reader.capture()
        assert generation == 0
        outcome = env.outcome()
        outcome = dataclasses.replace(
            outcome,
            location=dataclasses.replace(outcome.location, allocation_id=str(i)),
        )
        requests.append(
            env.reader.start(
                outcome, generation, env.unpins.extend, deadline=time.monotonic() + 2
            )
        )
    reads = []
    try:
        for request in requests:
            read = request.result()
            assert request.reason != "gate_busy"
            assert read is not None
            reads.append(read)
            assert bytes(read.view) == b"a" * PAGE
        assert len(env.unpins) == 64
        assert polling_threads and all(t is env.reader._thread for t in polling_threads)
    finally:
        for read in reads:
            read.release()


@pytest.mark.parametrize("operation", ["start", "finish", "capacity", "capture"])
def test_gate_wait_expires_while_the_owner_keeps_the_gate(env, operation):
    env.reader.config.rdma_timeout_s = 0.01
    request = env.start()
    env.reader.progress()

    def call():
        if operation == "start":
            return env.reader.start(env.outcome(), 0, env.unpins.extend)
        if operation == "finish":
            return request.result()
        return getattr(env.reader, operation)()

    with ThreadPoolExecutor(1) as threads, env.reader.gate:
        result = threads.submit(call).result(5)
    if operation == "start":
        assert result.result() is None and result.reason == "gate_busy"
    elif operation == "finish":
        assert result is None and request.reason == "gate_busy"
    else:
        assert result == (0 if operation == "capacity" else None)
    request.cancel()
    request.result()
    env.reader.progress()
    assert env.reader.capacity() == env.reader.slot_count


def test_idle_progress_does_not_acquire_the_gate(env, monkeypatch):
    class IdleGate:
        def acquire(self, *args, **kwargs):
            pytest.fail("idle progress acquired the gate")

    with monkeypatch.context() as patch:
        patch.setattr(env.reader, "gate", IdleGate())
        env.reader.progress()


def test_engine_release_does_not_wait_for_read_post_gate(env, client):
    pending = client.start_retrieve(["key"])
    env.reader.progress()
    reads = pending.result()
    assert reads[0] is not None
    entered, finished = threading.Event(), threading.Event()

    def release():
        entered.set()
        client.release_retrieved(reads)
        finished.set()

    env.reader.gate.acquire()
    releasing = threading.Thread(target=release)
    try:
        releasing.start()
        assert entered.wait(1)
        returned_without_gate = finished.wait(1)
    finally:
        env.reader.gate.release()
        releasing.join(1)
    assert not releasing.is_alive()
    assert returned_without_gate
    assert not reads[0]._released
    assert reads[0] in reads[0].flight.consumers
    assert bytes(reads[0].view) == b"a" * PAGE
    assert env.reader.capacity() == 3
    env.reader.progress()
    assert reads[0]._released
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("ending", ["progress", "stop", "close"])
def test_deferred_release_keeps_joined_consumers_safe(env, ending):
    env.agent.stall = True
    first, second = env.start(), env.start()
    env.agent.finish_stalled()
    env.reader.progress()
    a, b = first.result(), second.result()
    assert a.flight is b.flight
    with env.reader.gate:
        a.release()
        a.release()
    assert not a._released and not b._released
    assert env.reader.capacity() == 3
    if ending == "stop":
        unpins = list(env.unpins)
        env.reader.stop()
        env.reader.progress()
        b.release()
        assert not a._released and not b._released
        assert a.flight.consumers == {a, b}
        assert bytes(a.view) == bytes(b.view) == b"a" * PAGE
        assert env.unpins == unpins
        assert not env.reader.close()
    elif ending == "close":
        assert not env.reader.close()
        assert env.reader in _KEPT_UNTIL_EXIT
        assert env.reader.transport._registrations
        assert not a._released and not b._released
        assert bytes(a.view) == bytes(b.view) == b"a" * PAGE
    else:
        env.reader.progress()
        assert a._released and not b._released
        assert bytes(b.view) == b"a" * PAGE
        assert env.reader.capacity() == 3
        b.release()
        env.reader.progress()
        assert env.reader.capacity() == 4
        assert len(set(env.reader._free)) == 4


def test_post_holds_the_gate_lock_from_check_to_post(env, monkeypatch):
    entered, leave = threading.Event(), threading.Event()
    original = env.agent.transfer

    def pause(handle):
        entered.set()
        assert leave.wait(2)
        return original(handle)

    monkeypatch.setattr(env.agent, "transfer", pause)
    requests = []
    posting = threading.Thread(target=lambda: requests.append(env.start()))
    posting.start()
    assert entered.wait(1)
    assert not env.reader.gate.acquire(False)
    buffer = env.reader.alloc_write(None, PAGE)
    assert buffer is not None
    busy = env.reader.start(
        env.outcome(), 0, env.unpins.extend, deadline=time.monotonic()
    )
    assert busy.done() and busy.result() is None
    advancing = threading.Thread(target=env.reader.advance)
    advancing.start()
    assert advancing.is_alive()
    leave.set()
    posting.join(2)
    advancing.join(2)
    assert not posting.is_alive() and not advancing.is_alive()
    assert take(env, requests[0]) is None
    env.reader.release_write(buffer)


def test_cuda_error_during_post_must_not_disappear(env, monkeypatch):
    original = env.agent.transfer

    def stop(handle):
        env.reader.stop()
        return original(handle)

    monkeypatch.setattr(env.agent, "transfer", stop)
    request = env.start()
    assert request.result() is None
    assert env.unpins == []
    assert not env.reader._free or len(env.reader._free) == 3
    assert env.reader._flights
    assert not env.reader.close()
    assert env.reader in _KEPT_UNTIL_EXIT


@pytest.mark.parametrize(
    "notice", ["boot", "unknown", "registration", "disconnect", "removed"]
)
def test_peer_notice_misses_a_done_but_undecided_read(env, notice):
    request = env.start()
    env.reader.progress()
    changed = dataclasses.replace(env.peer)
    if notice == "boot":
        changed.boot = "boot:2"
    elif notice == "unknown":
        changed.generation_known = False
    elif notice == "registration":
        changed.pools = [dataclasses.replace(env.pool, pool_registration=8)]
    else:
        changed.conn_gen = 2
    env.reader.notify_peers([] if notice == "removed" else [changed])
    assert request.result() is None
    assert env.reader.capacity() == 4
    assert env.unpins == [request.outcome.pin_id]


@pytest.mark.parametrize("boundary", ["check", "view"])
@pytest.mark.parametrize("recover", [False, True])
def test_notice_waits_for_hit_handoff_and_invalidates_the_joiner(
    env, monkeypatch, boundary, recover
):
    env.agent.stall = True
    request = env.start(deadline=time.monotonic() + 2)
    joiner = env.start(deadline=request.deadline)
    assert joiner.flight is request.flight
    assert env.agent.finish_stalled() == 1
    env.reader.progress()
    owner, method = (
        (env.reader, "_valid") if boundary == "check" else (env.reader.staging, "view")
    )
    original = getattr(owner, method)
    checked, resume = threading.Event(), threading.Event()
    notifying = threading.Event()

    def pause_after_check(*args):
        result = original(*args)
        checked.set()
        assert resume.wait(1)
        return result

    def change_peer():
        notifying.set()
        env.reader.notify_peers([dataclasses.replace(env.peer, generation_known=False)])
        if recover:
            env.reader.notify_peers([env.peer])

    monkeypatch.setattr(owner, method, pause_after_check)
    with ThreadPoolExecutor(max_workers=2) as threads:
        finishing = threads.submit(request.result)
        try:
            assert checked.wait(1)
            assert not request.decided and not request.flight.consumers
            notice = threads.submit(change_peer)
            assert notifying.wait(1)
            with pytest.raises(TimeoutError):
                notice.result(0.1)
        finally:
            resume.set()
        read = finishing.result(1)
        notice.result(1)
    assert bytes(read.view) == b"a" * PAGE
    assert joiner.result() is None and joiner.reason == "generation"
    assert env.unpins == [request.outcome.pin_id, joiner.outcome.pin_id]
    read.release()
    assert env.reader.capacity() == 4


def test_notice_between_check_and_post_cannot_be_lost(env, monkeypatch):
    original = env.agent.transfer

    def notice(handle):
        # Inject a stale peer directly to exercise the post's final check.
        env.reader._peers = {}
        result = original(handle)
        return result

    monkeypatch.setattr(env.agent, "transfer", notice)
    request = env.start()
    assert request.reason == "generation"
    assert take(env, request) is None


def test_same_pool_new_registration_is_a_miss(env):
    hit = dataclasses.replace(env.outcome(), pool_registration=6)
    request = env.start(hit)
    assert request.result() is None
    assert request.reason == "stale_reg"
    assert env.reader.capacity() == 4


def test_generation_unknown_blocks_reads(env):
    env.reader.notify_peers([dataclasses.replace(env.peer, generation_known=False)])
    assert env.start().result() is None
    assert env.reader.capacity() == 4


def test_conn_lost_misses_now_and_a_stale_notice_spares_new_reads(env):
    newer = dataclasses.replace(env.peer, conn_gen=2)
    env.reader.notify_peers([newer])
    request = env.start()
    env.reader.progress()
    env.reader.notify_peers([env.peer])
    read = request.result()
    assert read is not None
    read.release()


def test_read_posted_before_the_reopen_never_hits_after_it(env):
    request = env.start()
    env.reader.progress()
    env.reader.advance()
    assert request.result() is None
    assert env.reader.capacity() == 4


def test_post_stalled_after_the_answer(env):
    generation = env.reader.capture()
    env.reader.advance()
    request = env.reader.start(env.outcome(), generation, env.unpins.extend)
    assert request.result() is None and request.reason == "generation"
    assert env.reader.capacity() == 4


def test_err_keeps_its_slot_until_the_staging_registration_ends(env):
    env.agent.fail_endpoint(env.remote._agent.name)
    request = env.start()
    env.reader.progress()
    assert request.result() is None
    assert request.flight.pending.finished and not request.flight.pending.completed
    assert env.reader.capacity() == 3
    env.reader.progress()
    assert env.reader.capacity() == 3
    assert not env.reader.close()
    assert env.reader.transport._registrations


def test_deadline_keeps_the_slot_until_the_late_done(env, monkeypatch):
    now = 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    env.agent.stall = True
    request = env.start(deadline=now + 1)
    assert request.flight.pending is not None
    now += 1
    assert request.result() is None
    assert env.reader.capacity() == 3
    env.agent.finish_stalled()
    env.reader.progress()
    assert env.reader.capacity() == 4


def test_kept_limit_misses_then_recovers_on_late_done(env, monkeypatch):
    now = 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    env.agent.stall = True
    for offset in (0, PAGE):
        request = env.start(env.outcome(offset), deadline=now + 1)
        assert request.flight.pending is not None
        now += 1
        assert request.result() is None
    request = env.start()
    assert request.result() is None and request.reason == "kept_limit"
    env.agent.finish_stalled()
    env.reader.progress()
    assert env.reader.capacity() == 4
    env.agent.stall = False
    take(env).release()


def test_cancel_releases_only_an_unissued_gpu_copy(env):
    env.agent.stall = True
    first, second = env.start(), env.start()
    first.cancel()
    assert first.result() is None
    assert env.reader.capacity() == 3
    env.agent.finish_stalled()
    read = take(env, second)
    second.cancel()
    assert env.reader.capacity() == 3
    read.release()
    assert env.reader.capacity() == 4


def test_close_keeps_bytes_until_gpu_copy_ends(env):
    read = take(env)
    assert not env.reader.close()
    assert bytes(read.view) == b"a" * PAGE
    assert env.reader.transport._registrations
    read.release()
    assert env.reader.transport._registrations


def test_pr0_stop_gives_nothing_back(env):
    read = take(env)
    unpins = list(env.unpins)
    env.reader.stop()
    read.release()
    assert not read._released
    assert env.unpins == unpins
    assert bytes(read.view) == b"a" * PAGE
    assert not env.reader.close()


@pytest.fixture
def writer(env):
    name = f"write-{uuid.uuid4().hex}"
    transport = NixlTransport(name, agent=FakeNixlAgent(name))
    reg = transport.register(buffer_address(env.memory), len(env.memory))
    pool = dataclasses.replace(
        env.pool, metadata=transport.metadata(), pool_registration=17
    )
    domain = WriteDomain("gpu", "gpu-run", "instance", 1)
    agent = WriteAgent(domain, name, transport.metadata(), [pool])
    credit = env.outcome().location
    assert env.reader.bind_credits([credit], agent, "gpu", "gpu-run")
    yield transport, reg, agent, credit
    transport.close()


def test_a_write_is_published_after_done(env, writer, with_slot_contention):
    _, _, agent, credit = writer
    buffer = with_slot_contention(env.reader.alloc_write, credit, PAGE)
    assert buffer is not None
    buffer.view[:] = b"w" * PAGE
    assert env.reader.write(buffer) == TransferEnd.DONE
    assert env.memory[:PAGE] == b"w" * PAGE
    assert buffer.agent.domain == agent.domain
    assert env.reader.capacity() == 4


@pytest.mark.parametrize(
    "env", [{"extra_pages": 1, "load_reserve": 0.5}], indirect=True
)
@pytest.mark.parametrize("reads_first", [0, 2, 3])
def test_concurrent_reads_and_writes_share_staging(env, writer, reads_first):
    reader = env.reader
    _, _, agent, _ = writer
    credits = [env.outcome(i * PAGE).location for i in range(3)]
    assert reader.bind_credits(credits, agent, "gpu", "gpu-run")
    reads = [take(env) for _ in range(reads_first)]
    writes = []
    try:
        available = min(2, 4 - reads_first)
        for credit in credits[:available]:
            buffer = reader.alloc_write(credit, PAGE)
            assert buffer is not None
            writes.append(buffer)
        assert reader.alloc_write(credits[available], PAGE) is None
        assert reader.alloc_write(None, PAGE, wait_s=None) is None
        if reads_first > 2:
            reads.pop().release()
            buffer = reader.alloc_write(credits[available], PAGE)
            assert buffer is not None
            writes.append(buffer)
        while len(reads) < 2:
            reads.append(take(env))
        assert all(read is not None for read in reads)
        assert reader.capacity() == 0
        for buffer in writes:
            assert reader.write(buffer) == TransferEnd.DONE
    finally:
        for read in reads:
            if read is not None:
                read.release()
        for buffer in writes:
            reader.release_write(buffer)
    assert reader.capacity() == reader.slot_count


def test_a_unknown_write_fences_its_domain_and_the_worker_gets_a_new_one(env, writer):
    transport, registration, agent, credit = writer
    env.agent.stall = True
    buffer = env.reader.alloc_write(credit, PAGE)
    buffer.view[:] = b"w" * PAGE
    assert env.reader.write(buffer) == TransferEnd.UNKNOWN
    env.reader.release_write(buffer)
    assert not buffer.released and env.reader.capacity() == 3
    # A timeout sends UNKNOWN; it does not reclaim the memory-node page.
    assert env.reader.alloc_write(credit, PAGE) is None
    transport.deregister(registration)
    env.agent.finish_stalled()
    assert env.memory[:PAGE] == b"a" * PAGE
    env.reader.progress()
    assert env.reader.capacity() == 4
    assert agent.domain in env.reader._retired_domains


def test_a_fence_revokes_the_domains_own_registration(env, writer):
    transport, registration, _, credit = writer
    transport.deregister(registration)
    buffer = env.reader.alloc_write(credit, PAGE)
    assert env.reader.write(buffer) == TransferEnd.UNKNOWN
    # The independent read registration still works after the write fence.
    read = take(env)
    assert bytes(read.view) == b"a" * PAGE
    read.release()


def test_a_stopped_writer_keeps_its_credit_until_exit(env, writer):
    _, _, _, credit = writer
    buffer = env.reader.alloc_write(credit, PAGE)
    env.reader.stop()
    assert env.reader.write(buffer) == TransferEnd.NOT_POSTED
    env.reader.release_write(buffer)
    assert not buffer.released
    assert env.reader._writing == {buffer}
    assert not env.reader.close()


@pytest.mark.parametrize(
    "field,value",
    [("instance", "other"), ("node_epoch", "old"), ("node_id", "other"), ("number", 0)],
)
def test_credit_is_bound_to_the_instance_domain(env, writer, field, value):
    _, _, agent, credit = writer
    bad = dataclasses.replace(
        agent, domain=dataclasses.replace(agent.domain, **{field: value})
    )
    assert not env.reader.bind_credits([credit], bad, "gpu", "gpu-run")


def test_peer_notice_does_not_revoke_a_decided_copy(env):
    read = take(env)
    env.reader.notify_peers([dataclasses.replace(env.peer, generation_known=False)])
    assert bytes(read.view) == b"a" * PAGE
    assert env.reader.capacity() == 3
    read.release()
    assert env.reader.capacity() == 4


def test_ref_is_owned_before_hit_handoff_is_visible(env, monkeypatch):
    request = env.start()
    env.reader.progress()
    observed = []

    def unpin(pins):
        observed.append((len(request.flight.consumers), env.reader.gate.locked()))
        env.unpins.extend(pins)

    request.unpin = unpin
    read = request.result()
    assert observed == [(1, False)]
    read.release()


@pytest.mark.parametrize("env", [{}, {"staged": True}], indirect=True)
def test_unknown_post_keeps_the_slot_until_late_done(env, monkeypatch):
    env.agent.stall = True
    post = env.agent.transfer

    def uncertain(handle):
        post(handle)
        raise RuntimeError("post outcome unknown")

    monkeypatch.setattr(env.agent, "transfer", uncertain)
    request = env.start()
    if env.conn:
        env.reader.progress()
    assert request.result() is None
    assert env.reader.capacity() == 3
    env.agent.finish_stalled()
    env.reader.progress()
    assert env.reader.capacity() == 4


def test_busy_finish_and_late_done_keep_existing_consumer(env):
    env.agent.stall = True
    a, b = env.start(), env.start()
    env.agent.finish_stalled()
    read = take(env, a)
    b.deadline = time.monotonic()
    with env.reader.gate:
        assert b.result() is None
    env.reader.progress()
    assert env.reader.capacity() == 3
    assert bytes(read.view) == b"a" * PAGE
    read.release()
    assert env.reader.capacity() == 4


def test_two_domains_cannot_share_a_write_agent(env, writer):
    _, _, agent, _ = writer
    new = dataclasses.replace(agent, domain=dataclasses.replace(agent.domain, number=2))
    assert not env.reader.bind_credits(
        [env.outcome(PAGE).location], new, "gpu", "gpu-run"
    )


def test_old_credit_keeps_its_own_write_registration(env, writer):
    _, _, agent, credit = writer
    buffer = env.reader.alloc_write(credit, PAGE)
    agent.agent_name = "new-agent"
    agent.pools[0].base = 1
    assert buffer.agent.agent_name != agent.agent_name
    assert env.reader.write(buffer) == TransferEnd.DONE


@pytest.fixture
def client(env, writer):
    from types import SimpleNamespace

    from maru_common.node_protocol import AttachResponse, Budgets, CreditResponse
    from maru_common.storage_types import Status
    from maru_handler.client.maru_client import MaruClient
    from maru_handler.client.storage_conn import OpTracker
    from tests.unit.remote_fakes import FakeStorageControl

    _, _, agent, credit = writer
    c = MaruClient(env.reader.config)
    c._rdma = env.reader
    c._connected = True
    c.node_epoch = "gpu-run"
    c._ops = OpTracker(c.identity.incarnation, c.node_epoch)
    c.credits.reset(c.node_epoch)
    c.attach_info = AttachResponse(
        Status.OK,
        node_id="gpu",
        node_epoch=c.node_epoch,
        page_size=PAGE,
        budgets=Budgets(PAGE, PAGE, PAGE, PAGE, PAGE),
    )
    c._storage = FakeStorageControl(
        CreditResponse(Status.OK, credits=[credit], write_agent=agent)
    )
    c._rdma.attach_connection(c._storage, drop_credits=False)
    c._rdma.notify_peers([env.peer], c._storage)
    c._server = SimpleNamespace(
        session="session",
        server_epoch="server",
        session_node_epoch=c.node_epoch,
        lookup_and_pin=lambda keys: (
            answer(env.outcome() for k in keys),
            "server",
            c.node_epoch,
        ),
        unpin=lambda pins, *, epoch=None: env.unpins.extend(pins),
        freeze=lambda: None,
    )
    yield c
    c._server = None
    c._storage = None


def test_client_start_retrieve_and_release_preserve_gpu_ownership(env, client):
    pending = client.start_retrieve(["key"])
    assert not pending.done()
    env.reader.progress()
    assert pending.done()
    reads = pending.result()
    assert bytes(reads[0].view) == b"a" * PAGE
    assert env.reader.capacity() == 3
    client.release_retrieved(reads)
    assert env.reader.capacity() == 4


def test_a_failed_reservation_returns_the_batch_slots_and_pins(
    env, client, monkeypatch
):
    client._server.lookup_and_pin = lambda keys: (
        answer(env.outcome(0 if k == "a" else PAGE, pin=k) for k in keys),
        "server",
        client.node_epoch,
    )
    reserve, calls = env.reader._reserve, []

    def fail_second(*args):
        calls.append(args)
        if len(calls) == 2:
            raise RuntimeError("injected")
        return reserve(*args)

    monkeypatch.setattr(env.reader, "_reserve", fail_second)
    with pytest.raises(RuntimeError, match="injected"):
        client.start_retrieve(["a", "b"])
    env.reader.progress()
    assert env.reader.capacity() == 4
    assert sorted(env.unpins) == ["a", "b"]


@pytest.mark.parametrize("end", ["success", "cancel", "late"])
@pytest.mark.parametrize("env", [{"slots": 8}], indirect=True)
def test_simultaneous_read_batches_keep_independent_slots_and_pins(
    env, client, end, monkeypatch
):
    monkeypatch.setattr(time, "monotonic", lambda: 100.0)
    transport = env.reader.transport
    client._server.lookup_and_pin = lambda keys: (
        answer(env.outcome(0 if k.startswith("a") else PAGE, pin=k) for k in keys),
        "server",
        client.node_epoch,
    )
    transport.stall()
    first = client.start_retrieve(["a1", "a2"])
    held = {flight.slot for flight in env.reader._flights}
    transport.stall(False)
    second = client.start_retrieve(["b1", "b2"])
    env.reader.progress()
    assert len(held) == 2 and env.reader.capacity() == 4
    assert not first.done() and second.done() and not env.unpins
    live = second.result()
    assert env.unpins == ["b1", "b2"]
    if end != "success":
        first.cancel()
        env.reader.progress()
        assert env.unpins == ["b1", "b2"]
        assert env.reader.capacity() == 4

    if end == "late":
        assert transport.fail_stalled(late=True) == 1
        env.reader.progress()
        assert env.reader.snapshot()["kept_slots"] == 2
        assert not (held & set(env.reader._free))
        assert transport.deliver_late() == 1
        env.reader.progress()
        assert all(bytes(env.reader.staging.view(slot)) == b"a" * PAGE for slot in held)
        assert env.unpins == ["b1", "b2"]
    else:
        assert transport.finish_stalled() == 1
        env.reader.progress()
        if end == "success":
            reads = first.result()
            assert all(bytes(read.view) == b"a" * PAGE for read in reads)
            client.release_retrieved(reads)
        assert env.unpins == ["b1", "b2", "a1", "a2"]

    assert all(bytes(read.view) == b"b" * PAGE for read in live)
    client.release_retrieved(live)
    assert env.reader.capacity() == (6 if end == "late" else 8)


@pytest.mark.parametrize("busy", ["gate_busy", "transport_busy"])
def test_simultaneous_read_batches_report_their_own_misses(
    env, client, busy, monkeypatch
):
    monkeypatch.setattr(time, "monotonic", lambda: 100.0)
    client._server.lookup_and_pin = lambda keys: (
        answer(
            ItemOutcome(ItemResult.MISS, reason=MissReason.ABSENT)
            if k == "missing"
            else env.outcome(0 if k == "a" else PAGE)
            for k in keys
        ),
        "server",
        client.node_epoch,
    )
    env.reader.transport.stall()
    first = client.start_retrieve(["missing", "a"])
    assert client.last_retrieve_misses() == {"lookup:absent": 1}
    post = env.reader.post_reads
    lock = env.reader.gate if busy == "gate_busy" else env.reader.transport._lock

    def busy_post(batch):
        with lock:
            post(batch)

    monkeypatch.setattr(env.reader, "post_reads", busy_post)
    second = client.start_retrieve(["b"])
    assert not client.last_retrieve_misses()
    env.reader.transport.finish_stalled()
    env.reader.progress()
    client._server.server_epoch = "new"
    assert first.result() == [None, None]
    assert client.last_retrieve_misses() == {"lookup:absent": 1, "reader:generation": 1}
    assert second.result() == [None]
    assert client.last_retrieve_misses() == {f"reader:{busy}": 1}
    assert env.reader.capacity() == env.reader.slot_count


def test_client_generation_is_captured_before_the_lookup(env, client):
    original = client._server.lookup_and_pin

    def lookup(keys):
        result = original(keys)
        env.reader.advance()
        return result

    client._server.lookup_and_pin = lookup
    assert client.batch_retrieve(["key"]) == [None]
    assert env.reader.capacity() == 4
    assert client.last_retrieve_misses() == {"reader:generation": 1}


def test_client_cancel_keeps_the_slot_until_the_late_done(env, client):
    env.agent.stall = True
    pending = client.start_retrieve(["key"])
    pending.cancel()
    assert env.reader.capacity() == 3
    env.agent.finish_stalled()
    env.reader.progress()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("failure", ["result", "unpin"])
def test_client_result_error_releases_collected_reads_and_finishes_the_rest(
    env, client, monkeypatch, failure
):
    monkeypatch.setattr("maru_handler.client.maru_client.MAX_BATCH", 3)
    pending = client.start_retrieve(["a", "b", "c", "d"])
    first, failed, same_chunk, next_chunk = [
        r for chunk in pending._chunks for r in chunk.remote.values()
    ]
    env.reader.progress()

    def fail_unpin(pins):
        env.unpins.extend(pins)
        raise RuntimeError("unpin failed")

    if failure == "unpin":
        monkeypatch.setattr(failed, "unpin", fail_unpin)
    else:
        monkeypatch.setattr(
            failed, "result", Mock(side_effect=RuntimeError("result failed"))
        )

    with pytest.raises(RuntimeError, match=f"{failure} failed"):
        pending.result()

    assert first.decided and not first.reason and failed.decided
    for request in (same_chunk, next_chunk):
        assert request.decided and request.reason == "cancelled"
    assert env.unpins == [
        r.outcome.pin_id for r in (first, failed, same_chunk, next_chunk)
    ]
    assert env.reader.capacity() == env.reader.slot_count


@pytest.mark.parametrize("option", ["read_hints", "read_batch_hints"])
def test_client_cancel_finishes_all_requests_and_raises_the_first_error(
    env, client, monkeypatch, option
):
    monkeypatch.setattr("maru_handler.client.maru_client.MAX_BATCH", 2)
    setattr(client.config, option, True)
    client.attach_info.capabilities.append(HINT_CAPABILITY)
    hints = Mock()
    monkeypatch.setattr(client, "_hints", hints)
    pending = client.start_retrieve(["a", "b", "c"])
    first, second, third = [r for c in pending._chunks for r in c.remote.values()]
    env.reader.progress()

    def fail_cancel():
        raise RuntimeError("cancel failed")

    def fail_unpin(pins):
        env.unpins.extend(pins)
        raise ValueError("unpin failed")

    monkeypatch.setattr(first, "cancel", fail_cancel)
    monkeypatch.setattr(second, "unpin", fail_unpin)
    with pytest.raises(RuntimeError, match="cancel failed"):
        pending.cancel()

    if option == "read_hints":
        hints.hint.assert_called_once_with(pending.hint_id, ["a", "b", "c"])
        hints.hint_ranges.assert_not_called()
        assert not pending.batch_hint_id
        hints.end.assert_called_once_with(pending.hint_id)
    else:
        # One READ batch hint per lookup batch, with its ranges in post order
        assert [c.args for c in hints.hint_ranges.call_args_list] == [
            (
                pending.batch_hint_id,
                [("node", [r.outcome.location for r in (first, second)])],
            ),
            (pending.batch_hint_id, [("node", [third.outcome.location])]),
        ]
        assert all(c.kwargs == {"batch": True} for c in hints.hint_ranges.mock_calls)
        hints.hint.assert_not_called()
        assert not pending.hint_id
        hints.end.assert_called_once_with(pending.batch_hint_id)
    assert all(r.decided for r in (first, second, third))
    assert second.reason == third.reason == "cancelled"
    assert env.unpins == [r.outcome.pin_id for r in (first, second, third)]
    assert env.reader.capacity() == env.reader.slot_count


@pytest.mark.parametrize("option", ["read_hints", "read_batch_hints"])
def test_client_ends_read_hint_when_start_and_cleanup_fail(
    env, client, monkeypatch, option
):
    monkeypatch.setattr("maru_handler.client.maru_client.MAX_BATCH", 1)
    setattr(client.config, option, True)
    client.attach_info.capabilities.append(HINT_CAPABILITY)
    hints = Mock()
    monkeypatch.setattr(client, "_hints", hints)

    def lookup(keys):
        if keys[0] == "a":
            return answer([env.outcome(pin="a")]), "server", client.node_epoch
        env.reader.progress()
        raise RuntimeError("lookup failed")

    def fail_unpin(pins):
        env.unpins.extend(pins)
        raise ValueError("unpin failed")

    client._server.lookup_and_pin = lookup
    client._server.unpin = fail_unpin
    with pytest.raises(RuntimeError, match="lookup failed"):
        client.start_retrieve(["a", "b"])

    if option == "read_hints":
        hint_id, keys = hints.hint.call_args.args
        assert hint_id and keys == ["a", "b"]
    else:
        # The first batch was hinted with its READ; the failed lookup's was not
        ((hint_id, groups),) = [c.args for c in hints.hint_ranges.call_args_list]
        assert hint_id and [len(ranges) for _, ranges in groups] == [1]
    hints.end.assert_called_once_with(hint_id)
    assert env.unpins == ["a"]
    assert env.reader.capacity() == env.reader.slot_count


def test_connector_window_miss_keeps_cancelled_read_pinned_until_done(
    env, client, monkeypatch
):
    pytest.importorskip("torch")
    pytest.importorskip("vllm")
    from tests.unit.test_vllm_node import async_loader, run, submit

    worker, stream, _, _ = async_loader(monkeypatch, pipeline=2)
    worker._handler = client
    (meta,) = submit(worker, "r1", chunks=3)
    missing, hit, stalled = worker._slice_chunk_keys(meta)
    transport = env.reader.transport
    monkeypatch.setattr(time, "monotonic", lambda: 100.0)

    def lookup(keys):
        if keys == [missing, hit]:
            outcomes = [
                ItemOutcome(ItemResult.MISS, reason=MissReason.ABSENT),
                env.outcome(pin=hit),
            ]
        else:
            assert keys == [stalled]
            env.reader.progress()
            transport.stall()
            outcomes = [env.outcome(PAGE, pin=stalled)]
        return answer(outcomes), "server", client.node_epoch

    client._server.lookup_and_pin = lookup
    run(worker, meta)
    env.reader.progress()
    assert worker.take_failed_load_blocks() == set(meta.block_ids)
    assert worker.get_finished_loading() == {"r1"} and not stream.events
    assert env.unpins == [hit]
    (waiter,) = env.reader._pin_waiters
    assert waiter.outcome.pin_id == stalled and waiter.reason == "cancelled"
    assert env.reader.snapshot()["kept_slots"] == 1
    assert env.reader.capacity() == env.reader.slot_count - 1

    assert transport.finish_stalled() == 1
    env.reader.progress()
    assert env.unpins == [hit, stalled]
    assert env.reader.capacity() == env.reader.slot_count


def run_sender(client):
    task = client._sends.popleft()
    task()


@pytest.mark.parametrize(
    ("end", "mixed_domains"),
    [
        (TransferEnd.DONE, False),
        (TransferEnd.NOT_POSTED, False),
        (TransferEnd.UNKNOWN, False),
        pytest.param(TransferEnd.UNKNOWN, True, id="unknown-mixed-domains"),
    ],
)
def test_client_reports_every_range_of_a_batched_write(
    env, client, writer, monkeypatch, end, mixed_domains
):
    from maru_common.node_protocol import NodeMessageType
    from maru_common.storage_types import Key

    control = client._storage
    credits = [writer[3], env.outcome(PAGE).location]
    control.credit_response.credits = credits
    assert client._refill_once()
    domains = [writer[2].domain, writer[2].domain]
    if mixed_domains:
        # Model a peer name shared by two domains at the WRITE boundary.
        binding = env.reader.bind_credits(
            credits[1:], writer[2], "gpu", "gpu-run", control
        )
        domains[1] = dataclasses.replace(domains[0], number=2)
        binding.domain = domains[1]
    handles = [client.alloc(PAGE), client.alloc(PAGE // 2)]
    keys = ["first", "second"]
    for handle, value in zip(handles, (b"x", b"y"), strict=True):
        handle.buf[:] = value * handle.size
    old_bytes = bytes(env.memory)
    expected = [
        (
            env.reader.staging.addr(h.remote.slot),
            buffer_address(env.memory) + h.location.offset,
            h.size,
        )
        for h in handles
    ]
    post = env.reader.transport.post_locked
    submitted = []
    now = 100.0
    monkeypatch.setattr(time, "monotonic", lambda: now)

    def post_write(op, peer, pairs):
        nonlocal now
        submitted.append((op, peer, pairs))
        if end == TransferEnd.NOT_POSTED:
            raise RuntimeError("cannot prepare WRITE")
        pending = post(op, peer, pairs)
        if end == TransferEnd.UNKNOWN:
            now += env.reader.config.rdma_timeout_s
        return pending

    env.reader.transport.stall(end == TransferEnd.UNKNOWN)
    monkeypatch.setattr(env.reader.transport, "post_locked", post_write)
    stored = client.store_async(keys, handles)
    run_sender(client)
    assert submitted == [("WRITE", writer[2].agent_name, expected)]
    assert client.stats["store_skipped_write_not_posted"] == (
        len(handles) if end == TransferEnd.NOT_POSTED else 0
    )
    assert client.stats["store_skipped_write_unknown"] == (
        len(handles) if end == TransferEnd.UNKNOWN else 0
    )
    assert not control.published
    if end == TransferEnd.NOT_POSTED:
        assert stored.result(1) == [False, False]
        run_sender(client)
        assert control.requests[-1][0] == NodeMessageType.ABORT
        assert control.requests[-1][1].credits == [h.location for h in handles]
        assert not control.writes
    else:
        assert not stored.done()
        items = control.writes[0][0].items
        assert [(i.key, i.credit, i.domain, i.end) for i in items] == [
            (Key("ns", k), h.location, domain, end)
            for k, h, domain in zip(keys, handles, domains, strict=True)
        ]
        control.commit()
        assert stored.result(1) == [end == TransferEnd.DONE] * 2
    if end == TransferEnd.DONE:
        assert env.memory == b"x" * PAGE + b"y" * (PAGE // 2) + b"b" * (PAGE // 2)
        assert control.published == {Key("ns", k) for k in keys}
    else:
        assert bytes(env.memory) == old_bytes
        assert not control.published
    for domain in domains:
        assert env.reader.domain_retired(domain) == (end == TransferEnd.UNKNOWN)
    if end == TransferEnd.UNKNOWN:
        assert env.reader.capacity() == env.reader.slot_count - 2
        env.reader.transport.finish_stalled()
        env.reader.progress()
    assert env.reader.capacity() == env.reader.slot_count
    assert client.credits.unused_bytes == 0


def test_client_keeps_credit_when_staging_is_temporarily_full(env, client, monkeypatch):
    from maru_handler.client.maru_client import CreditUnavailableError

    assert client._refill_once()
    entered, resume = threading.Event(), threading.Event()
    transfer = env.agent.transfer

    def post(handle):
        entered.set()
        resume.wait()
        return transfer(handle)

    monkeypatch.setattr(env.agent, "transfer", post)
    staging = [
        env.reader.alloc_write(None, PAGE) for _ in range(env.reader.slot_count - 1)
    ]
    with ThreadPoolExecutor(max_workers=2) as threads:
        read = threads.submit(env.start)
        try:
            assert entered.wait(5)
            with pytest.raises(CreditUnavailableError, match="no remote staging slot"):
                threads.submit(client.alloc, PAGE).result(5)
            env.reader.release_write(staging.pop())
            handle = threads.submit(client.alloc, PAGE).result(5)
        finally:
            resume.set()
        take(env, read.result(5)).release()
    for buffer in staging:
        env.reader.release_write(buffer)
    client.free(handle)
    again = client.alloc(PAGE)
    assert again.location == handle.location
    client.free(again)
    assert env.reader.capacity() == env.reader.slot_count


def test_client_discards_remaining_credit_of_a_retired_domain(env, client, writer):
    from maru_handler.client.maru_client import CreditUnavailableError

    assert client._refill_once()
    _, _, agent, _ = writer
    other = env.outcome(PAGE).location
    assert env.reader.bind_credits([other], agent, "gpu", "gpu-run", client._storage)
    assert client.credits.put([other], client.node_epoch)
    env.reader._retired_domains.add(agent.domain)
    with pytest.raises(CreditUnavailableError, match="write domain ended"):
        client.alloc(PAGE)
    assert client.credits.unused_bytes == 0
    assert client._refill_wake.is_set()
    assert not env.reader._credit_agents
    assert env.reader.capacity() == env.reader.slot_count
    assert len(client._storage.requests) == 1


@pytest.mark.parametrize("boundary", ["allocated", "credit_view", "staged_register"])
def test_client_stop_returns_no_reads_slots_or_credit(
    env, client, monkeypatch, boundary
):
    from maru_common.storage_types import (
        STAGED_STORE_CAPABILITY,
        StorageUnavailableError,
    )

    if boundary == "staged_register":
        client.attach_info.capabilities.append(STAGED_STORE_CAPABILITY)
    else:
        assert client._refill_once()
    reads = client.start_retrieve(["key"])
    env.reader.progress()
    read = reads.result()[0]
    before = list(client._storage.requests)
    if boundary == "credit_view":
        view = env.reader.staging.view

        def stop_at_view(slot):
            client.stop()
            return view(slot)

        monkeypatch.setattr(env.reader.staging, "view", stop_at_view)
    elif boundary == "staged_register":

        class StopAtEpochCheck(str):
            def __eq__(self, other):
                matches = super().__eq__(other)
                client.stop()
                return matches

        client.node_epoch = StopAtEpochCheck(client.node_epoch)

    if boundary == "allocated":
        handle = client.alloc(PAGE)
        client.stop()
        client.free(handle)
        assert handle.state == "writing"
    else:
        with pytest.raises(StorageUnavailableError):
            client.alloc(PAGE)
        assert client.local_stats()["allocations"] == 0
    client.release_retrieved([read])
    client.close()
    assert not read._released
    assert list(client._storage.requests) == before
    assert client.credits.unused_bytes == 0
    assert env.reader.snapshot()["free_slots"] == env.reader.slot_count - 2


def test_peers_notification_uses_the_uds_sequence_zero(env):
    import socket

    from maru_common.node_protocol import (
        NODE_MESSAGE_CLASSES,
        NodeMessageType,
        Peers,
        send_frame,
    )
    from maru_common.serializer import Serializer
    from maru_handler.client.storage_conn import StorageConn

    local, remote = socket.socketpair()
    received, pulling, resume, pulled, withdrawn = (threading.Event() for _ in range(5))

    def notify(message, conn):
        if message.version is not None:
            pulling.set()
            assert resume.wait(5)
            env.reader.notify_peers([env.peer], conn, append=True)
            pulled.set()
        else:
            env.reader.notify_peers(message.peers, conn)
            (received if message.peers else withdrawn).set()

    conn = StorageConn("unused", on_notify=notify, on_lost=lambda _: None)
    env.reader.attach_connection(conn, drop_credits=False)
    conn._sock = local
    conn._receiver = threading.Thread(target=conn._receive_loop)
    conn._notifier = threading.Thread(target=conn._notify_loop)
    conn._receiver.start()
    conn.start_notifications()
    try:
        send_frame(
            remote,
            Serializer(NODE_MESSAGE_CLASSES).encode(
                NodeMessageType.PEERS, Peers([env.peer]), seq=0
            ),
        )
        assert received.wait(1)
        pending = env.start()
        env.reader.progress()
        serializer = Serializer(NODE_MESSAGE_CLASSES)
        send_frame(
            remote,
            serializer.encode(NodeMessageType.PEERS, Peers([], version=2), seq=0),
        )
        assert pulling.wait(3)
        send_frame(remote, serializer.encode(NodeMessageType.PEERS, Peers([]), seq=0))
        from tests.unit.ms_node_helpers import wait_until

        wait_until(lambda: conn.peers_withdrawn, what="withdrawal received")
        assert not conn.closed and pending.result() is None
        resume.set()
        assert pulled.wait(3) and take(env) is None
        assert withdrawn.wait(3)
    finally:
        resume.set()
        conn.close()
        remote.close()
        conn._receiver.join(1)
        conn._notifier.join(1)


@pytest.mark.parametrize("page", [PAGE, 32 << 20])
def test_default_staging_holds_one_gib_or_sixty_four_pages(page):
    config = MaruConfig(
        maru_node="/unused",
        engine_id="engine",
        cache_namespace="ns",
        auto_connect=False,
        chunk_size_bytes=page,
    )
    name = uuid.uuid4().hex
    reader = WorkerRdma(
        config,
        page,
        progress=False,
        transport_factory=lambda _: NixlTransport(name, agent=FakeNixlAgent(name)),
    )
    try:
        assert reader.staging.nbytes == max(1 << 30, 64 * page)
        assert reader.slot_count >= 64
    finally:
        assert reader.close()


def test_post_and_notifications_under_real_thread_contention(env):
    errors = []
    start = threading.Barrier(3)

    def reads():
        try:
            start.wait()
            for _ in range(100):
                request = env.start(deadline=time.monotonic() + 0.03)
                env.reader.progress()
                read = request.result()
                if read is not None:
                    assert bytes(read.view) == b"a" * PAGE
                    read.release()
        except BaseException as error:
            errors.append(error)

    def notices():
        try:
            start.wait()
            for i in range(100):
                env.reader.notify_peers(
                    [dataclasses.replace(env.peer, boot=f"boot:{i}")]
                )
                env.reader.advance()
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=reads), threading.Thread(target=notices)]
    for thread in threads:
        thread.start()
    start.wait()
    for thread in threads:
        thread.join(3)
    assert not any(t.is_alive() for t in threads)
    assert not errors
    env.reader.progress()
    assert env.reader.capacity() == 4


@pytest.mark.parametrize(
    "settings",
    [
        {"UCX_TLS": "tcp"},
        {"UCX_TLS": "all"},
        {"UCX_TLS": "rc,tcp"},
        {"UCX_TLS": "cuda_copy"},
        {"UCX_TLS": "rc", "UCX_RCACHE_ENABLE": "y"},
    ],
)
def test_worker_registration_requires_checked_transport(settings):
    from maru_remote.checked import UncheckedTransportError, require_checked_transport

    with pytest.raises(UncheckedTransportError):
        require_checked_transport(settings)


def test_checked_settings_precede_agent_creation(env, monkeypatch):
    import maru_remote.native_agent
    from maru_handler.client.worker_rdma import _transport

    observed = []

    def native(name, **kwargs):
        import os

        observed.append(
            (
                os.environ["UCX_TLS"],
                os.environ["UCX_RCACHE_ENABLE"],
                os.environ.get("UCX_IB_PCI_RELAXED_ORDERING"),
            )
        )
        return FakeNixlAgent(name)

    monkeypatch.setenv("UCX_TLS", "")
    monkeypatch.setenv("UCX_RCACHE_ENABLE", "")
    monkeypatch.delenv("UCX_IB_PCI_RELAXED_ORDERING", raising=False)
    monkeypatch.setattr(maru_remote.native_agent, "NativeNixlAgent", native)
    transport = _transport(env.reader.config, uuid.uuid4().hex)
    try:
        assert observed == [("rc,dc,cuda_copy", "n", None)]
    finally:
        transport.close()


def test_a_dead_writer_is_fenced_before_its_pages_are_reclaimed(env, writer):
    old_transport, old_registration, agent, credit = writer
    env.agent.stall = True
    old = env.reader.alloc_write(credit, PAGE)
    old.view[:] = b"o" * PAGE
    assert env.reader.write(old) == TransferEnd.UNKNOWN
    assert env.reader.alloc_write(credit, PAGE) is None
    # The receiver revokes the old domain before reusing this address.
    old_transport.deregister(old_registration)
    name = f"new-domain-{uuid.uuid4().hex}"
    new_transport = NixlTransport(name, agent=FakeNixlAgent(name))
    new_transport.register(buffer_address(env.memory), len(env.memory))
    successor = dataclasses.replace(
        agent,
        domain=dataclasses.replace(agent.domain, number=2),
        agent_name=name,
        agent_metadata=new_transport.metadata(),
        pools=[dataclasses.replace(env.pool, pool_registration=18)],
    )
    new_credit = dataclasses.replace(credit, generation=2, allocation_id="next-life")
    try:
        assert env.reader.bind_credits([new_credit], successor, "gpu", "gpu-run")
        env.agent.stall = False
        current = env.reader.alloc_write(new_credit, PAGE)
        current.view[:] = b"n" * PAGE
        assert env.reader.write(current) == TransferEnd.DONE
        env.agent.finish_stalled()
        env.reader.progress()
        assert env.memory[:PAGE] == b"n" * PAGE
        read = take(env)
        assert bytes(read.view) == b"n" * PAGE
        read.release()
    finally:
        new_transport.close()


def test_remote_only_staging_reports_cuda_registration(env, client, monkeypatch):
    assert client.pools.pool_ids() == []
    monkeypatch.setattr(env.reader.staging, "cuda_registered", True)
    assert client.storage_gpu_accessible()


def test_read_post_runs_on_the_calling_thread(env, monkeypatch):
    posted = []
    original = env.agent.transfer

    def post(handle):
        posted.append(threading.get_ident())
        return original(handle)

    monkeypatch.setattr(env.agent, "transfer", post)
    request = env.start()
    assert posted == [threading.get_ident()]
    take(env, request).release()


@pytest.mark.parametrize("boundary", ["post", "hit"])
def test_catalog_restart_done_before_notice_is_valid_after_notice_a_miss(
    env, client, boundary
):
    if boundary == "post":
        lookup = client._server.lookup_and_pin

        def restart(keys):
            result = lookup(keys)
            client._server.server_epoch = "new-server"
            return result

        client._server.lookup_and_pin = restart
        assert client.batch_retrieve(["key"]) == [None]
    else:
        request = client.start_retrieve(["key"])
        env.reader.progress()
        client._server.server_epoch = "new-server"
        assert request.result() == [None]
    assert env.reader.capacity() == 4


def test_same_run_refresh_moves_pins_without_invalidating_the_read(env, client):
    pending = client.start_retrieve(["key"])
    env.reader.progress()
    client._server.session = "refreshed-session"
    read = pending.result()[0]
    assert bytes(read.view) == b"a" * PAGE
    client.release_retrieved([read])
    assert env.reader.capacity() == 4


def test_close_waits_for_a_post_in_progress(env, monkeypatch):
    entered, leave, closed = threading.Event(), threading.Event(), threading.Event()
    original = env.agent.transfer
    requests = []

    def post(handle):
        entered.set()
        assert leave.wait(2)
        return original(handle)

    monkeypatch.setattr(env.agent, "transfer", post)
    posting = threading.Thread(target=lambda: requests.append(env.start()))
    posting.start()
    assert entered.wait(1)

    def close():
        env.reader.close()
        closed.set()

    closing = threading.Thread(target=close)
    closing.start()
    assert not closed.is_set()
    leave.set()
    posting.join(2)
    closing.join(2)
    assert closed.is_set()
    assert requests[0].result() is None
    assert env.reader.transport._registrations


def test_a_read_batch_hint_that_cannot_be_queued_leaves_the_retrieve(
    env, client, monkeypatch
):
    client.config.read_batch_hints = True
    client.attach_info.capabilities.append(HINT_CAPABILITY)
    hints = Mock()
    hints.hint_ranges.side_effect = RuntimeError("can't start new thread")
    monkeypatch.setattr(client, "_hints", hints)
    pending = client.start_retrieve(["a"])
    env.reader.progress()
    (request,) = [r for c in pending._chunks for r in c.remote.values()]
    assert not request.reason
    pending.cancel()
    hints.end.assert_called_once_with(pending.batch_hint_id)


@pytest.mark.parametrize("env", [{"staged": True, "max_frame_items": 1}], indirect=True)
@pytest.mark.parametrize(
    "result",
    [
        "done",
        "send_busy",
        "unstage_busy",
        "unstage_unanswered",
        "next_load",
        "reconnect",
        "busy",
        "expired",
    ],
)
def test_remote_stage_frames_and_release_on_a_new_connection(env, monkeypatch, result):
    from maru_handler.client import remote_stage, staging_reader

    now = [time.monotonic()]
    clock = SimpleNamespace(monotonic=lambda: now[0])
    monkeypatch.setattr(remote_stage, "time", clock)
    monkeypatch.setattr(staging_reader, "time", clock)
    if result == "next_load":
        submit = env.conn.submit_ssd
        resume = threading.Event()

        def delayed(code, make, **kwargs):
            if code == NodeMessageType.UNSTAGE:
                assert resume.wait(5)
            return submit(code, make, **kwargs)

        monkeypatch.setattr(env.conn, "submit_ssd", delayed)
        try:
            for offset in (0, PAGE):
                with env.reader.stages.load():
                    read = take(env, env.start(env.outcome(offset)))
                    assert bytes(read.view) == bytes(env.memory[offset : offset + PAGE])
                    read.release()
            assert env.conn.frames[1].unstage == [
                peer_wire.Unstaged(env.peer.node_epoch, 1, 0, peer_wire.UnstageEnd.DONE)
            ]
        finally:
            resume.set()
        assert env.conn.releases.get(timeout=2).offset == PAGE
        return
    if result == "busy":

        def busy(code, make, *, nowait, inline=False):
            req = make()
            env.conn.frames.append(req)
            future = Future()
            future.set_result(
                RemoteStageResponse(
                    Status.BUSY,
                    op=req.seq,
                    items=[
                        peer_wire.StageAnswer(
                            peer_wire.StageEnd.CANCELLED, reason="busy"
                        )
                    ],
                )
            )
            return future

        monkeypatch.setattr(env.conn, "submit_ssd", busy)
    if result == "send_busy":
        submit = env.conn.submit_ssd
        held = [True]

        def contended(code, make, **kwargs):
            if code == NodeMessageType.REMOTE_STAGE and held:
                held.clear()  # another sender holds the send lock once
                assert kwargs["inline"]
                return SSD_BUSY
            return submit(code, make, **kwargs)

        monkeypatch.setattr(env.conn, "submit_ssd", contended)
    delivered = ("done", "send_busy", "unstage_busy", "unstage_unanswered")
    refused = []
    if result.startswith("unstage_"):
        unstage = env.conn.submit

        class Unanswered:
            def result(self, timeout=None):
                raise TimeoutError

        def first_refused(code, req, *, deadline):
            if refused:
                return unstage(code, req, deadline=deadline)
            refused.extend(req.items)
            if result == "unstage_unanswered":
                return Unanswered()
            answer = Future()
            answer.set_result(peer_wire.UnstageResponse(Status.BUSY))
            return answer

        monkeypatch.setattr(env.conn, "submit", first_refused)
    batch = []
    requests = [env.start(env.outcome(offset), batch=batch) for offset in (0, PAGE)]
    env.reader.post_reads(batch)
    if result in delivered:
        now[0] += env.reader.config.rdma_timeout_s / 2
    if result == "expired":
        now[0] += env.reader.config.rdma_timeout_s + 1
    env.agent.stall = result == "reconnect"
    env.reader.progress()
    conn = env.conn
    if result == "reconnect":
        env.reader.connection_lost(conn)
        env.agent.finish_stalled()
        conn = StageConnection(1)
        env.reader.attach_connection(conn, drop_credits=True)
        env.reader.notify_peers([env.peer], conn)
    env.reader.progress()
    if result == "send_busy":
        env.reader.progress()
    reads = [req.result() for req in requests]
    if result in delivered:
        assert [bytes(r.view) for r in reads] == [b"a" * PAGE, b"b" * PAGE]
        for r in reads:
            r.release()
        first, second = env.conn.frames
        # A frame held back by a busy send lock goes out with the later budget.
        assert 0 < second.budget_ms <= first.budget_ms
        assert (second.budget_ms < first.budget_ms) == (result != "send_busy")
        assert not first.unstage and second.unstage == [
            peer_wire.Unstaged(env.peer.node_epoch, 1, 0, peer_wire.UnstageEnd.DONE)
        ]
        released = conn.releases.get(timeout=2)
        assert released.offset == PAGE
        if refused:
            # A return refused or unanswered goes again unchanged
            assert [released] == refused
    else:
        assert reads == [None, None]
        assert len(env.conn.frames) == 1
        if result != "busy":
            evidence = (
                peer_wire.UnstageEnd.DONE
                if result == "reconnect"
                else peer_wire.UnstageEnd.NOT_POSTED
            )
            assert conn.releases.get(timeout=2) == peer_wire.Unstaged(
                env.peer.node_epoch, 1, 0, evidence
            )
    assert set(env.unpins) == {r.outcome.pin_id for r in requests}
    assert env.reader.capacity() == 4


@pytest.mark.parametrize("env", [{"staged": True}], indirect=True)
def test_unstage_in_flight_keeps_its_queue_slots(env, monkeypatch):
    from maru_handler.client import remote_stage

    monkeypatch.setattr(remote_stage, "UNSTAGE_QUEUE_MAX", 2)
    returns = [
        peer_wire.Unstaged(env.peer.node_epoch, n, n * PAGE, peer_wire.UnstageEnd.DONE)
        for n in range(3)
    ]
    unstage, sending, refuse = env.conn.submit, threading.Event(), threading.Event()

    def first_refused(code, req, *, deadline):
        if sending.is_set():
            return unstage(code, req, deadline=deadline)
        sending.set()
        assert refuse.wait(5)
        answer = Future()
        answer.set_result(peer_wire.UnstageResponse(Status.BUSY))
        return answer

    monkeypatch.setattr(env.conn, "submit", first_refused)
    stages = env.reader.stages
    stages.release_all(returns[:1])
    assert sending.wait(2)
    # One slot is left beside the return in flight
    stages.release_all(returns[1:])
    assert env.reader.snapshot()["unstage_dropped"] == 1
    refuse.set()
    assert [env.conn.releases.get(timeout=2) for _ in range(2)] == returns[:2]


@pytest.mark.parametrize("env", [{"staged": True}], indirect=True)
@pytest.mark.parametrize(
    "fault", ["lost_answer", "refused_session", "not_posted", "read_error"]
)
def test_stage_miss_returns_only_resources_with_evidence(env, monkeypatch, fault):
    current = True
    if fault == "lost_answer":
        submit = env.conn.submit_ssd

        def lost(code, make, **kwargs):
            if code == NodeMessageType.UNSTAGE:
                return submit(code, make, **kwargs)
            req = make()
            future = Future()
            future.set_result(
                RemoteStageResponse(
                    Status.REJECTED,
                    op=req.seq,
                    known=False,
                    items=[
                        peer_wire.StageAnswer(
                            peer_wire.StageEnd.CANCELLED, reason="lost"
                        )
                    ],
                )
            )
            return future

        monkeypatch.setattr(env.conn, "submit_ssd", lost)
    elif fault == "not_posted":
        monkeypatch.setattr(env.reader.transport, "post_locked", lambda *args: None)
    elif fault == "read_error":
        env.agent.fail_next = True
    request = env.start(current=lambda: current)
    if fault == "refused_session":
        current = False
        env.reader.invalidate_reads()
    env.reader.progress()
    assert request.result() is None
    assert env.unpins == [request.outcome.pin_id]
    assert env.reader.snapshot()["free_slots"] == (3 if fault == "read_error" else 4)
    if fault in ("refused_session", "not_posted"):
        assert env.conn.releases.get(timeout=2).end == peer_wire.UnstageEnd.NOT_POSTED
    elif fault == "lost_answer":
        assert env.conn.releases.get(timeout=2) == peer_wire.Unstaged(
            env.peer.node_epoch, 0, 0, peer_wire.UnstageEnd.NO_ANSWER, 1
        )
