# SPDX-License-Identifier: Apache-2.0
"""Credit ownership, COMMIT boundaries and registration revocation."""

import collections
import dataclasses
import queue
import socket
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import pytest

from maru_common.remote_protocol import (
    CancelRequest,
    FenceDomainRequest,
    FenceResult,
    HelloRefusal,
    PingRequest,
    ReaderExitRequest,
    RemoteMessageType,
    RemoteWriteDoneRequest,
    ReserveRequest,
    RoomLimit,
    StageEnd,
    StageItem,
    StageRequest,
    TransferEnd,
    Unstaged,
    UnstageEnd,
    UnstageRequest,
    Written,
    peer_origin,
)
from maru_common.storage_types import MAX_BATCH, ItemResult, Key, Status
from maru_remote.transport import TransferState
from maru_storage_service.grant_turns import GrantTurns
from maru_storage_service.pool_manager import PageRef, PageState
from tests.unit.ms_node_helpers import PAGE, wait_until
from tests.unit.remote_fakes import FakeNixlAgent
from tests.unit.remote_transport_fakes import FakeTransport, mapped
from tests.unit.ssd_harness import pool_file as pool_file
from tests.unit.test_ms_gpu_remote import pause_call
from tests.unit.test_ms_memory_role import DOMAIN, A, call
from tests.unit.test_ms_memory_role import memory as memory
from tests.unit.test_ms_memory_role import refill_done as refill_done


def ask_progress(memory, domain, worker, pages, notify):
    origin = peer_origin(domain.node_id, domain.node_epoch)
    op = memory.op(origin)
    return call(
        partial(memory.ops.reserve, progress=notify),
        origin,
        ReserveRequest(op, pages, domain=domain, worker=worker, progress_seq=op.seq),
    )


def state(memory, location):
    return memory.node.pools.page(
        PageRef(location.pool_id, location.offset // PAGE, location.generation)
    ).state


def fence(memory, domain=DOMAIN):
    return call(
        memory.ops.fence_domain,
        peer_origin(domain.node_id, domain.node_epoch),
        FenceDomainRequest(memory.op(), domain),
    )


def fail_fence(memory, monkeypatch, domain=DOMAIN):
    transport = memory.parts._writers[domain].transport
    monkeypatch.setattr(
        transport,
        "deregister",
        lambda _: (_ for _ in ()).throw(RuntimeError("NIC busy")),
    )


def test_reserve_tracks_credit_per_origin_across_instance_domains(memory):
    a = memory.reserve(3)
    other = dataclasses.replace(DOMAIN, instance="instance-b")
    b = memory.reserve(8, other)
    assert len(a.credits) == 3 and len(b.credits) == 5
    assert memory.node.pools.held_bytes(A) == 8 * PAGE
    assert memory.reserve(1, dataclasses.replace(DOMAIN, number=2)).credits == []
    assert a.write_agent.agent_name != b.write_agent.agent_name
    assert memory.reserve(1, dataclasses.replace(DOMAIN, node_id="gpu-b")).credits == []
    memory.node.pools.check()


@pytest.mark.parametrize("ranks", [1, 4])
def test_backlogged_gpu_runs_share_new_grant_bytes(memory, monkeypatch, ranks):
    other = dataclasses.replace(DOMAIN, node_id="gpu-b")
    memory.node.pools.budgets.commit_pending_max_bytes = PAGE
    first = memory.reserve().credits
    original = memory.reserve(domain=other)
    origin_b = peer_origin(other.node_id, other.node_epoch)
    assert (
        call(
            memory.ops.cancel,
            origin_b,
            CancelRequest(
                memory.op(origin_b), locations=original.credits, domain=other
            ),
        ).freed
        == 1
    )
    ready = queue.Queue()
    asks = collections.defaultdict(list)

    def ask(domain, worker):
        reply = ask_progress(
            memory,
            domain,
            worker,
            8,
            lambda error=None: ready.put((domain, worker, error)),
        )
        asks[domain, worker].append(memory.seq)
        return reply

    with ThreadPoolExecutor(max_workers=1) as executor:
        with pause_call(monkeypatch, memory.node.store.metadata, "commit") as (
            entered,
            _,
            _,
        ):
            settling = executor.submit(memory.write, first)
            assert entered.wait(5)
            for domain, count in ((DOMAIN, ranks), (other, 1)):
                for rank in range(count):
                    short = ask(domain, str(rank))
                    assert short.waiting and not short.credits
        assert settling.result(5).items[0].result == ItemResult.ADDED
    granted = Counter()
    seen = set()
    for _ in range(2 * max(ranks, 2)):
        domain, worker, error = ready.get(timeout=5)
        assert error is None
        reply = ask(domain, worker)
        assert reply.credits and reply.waiting
        seen.add((domain, worker))
        granted[domain] += sum(c.length for c in reply.credits)
        quantum = memory.node.pools.budgets.credit_total_max_bytes // 2
        assert PAGE < len(reply.credits) * PAGE <= quantum
        assert abs(granted[DOMAIN] - granted[other]) <= PAGE + quantum
        origin = peer_origin(domain.node_id, domain.node_epoch)
        assert call(
            memory.ops.cancel,
            origin,
            CancelRequest(memory.op(origin), locations=reply.credits, domain=domain),
        ).freed == len(reply.credits)
    assert len(seen) == ranks + 1
    leaving, worker, _ = ready.get(timeout=5)
    origin = peer_origin(leaving.node_id, leaving.node_epoch)
    *earlier, current = asks[leaving, worker]
    # A late cancel of an earlier negotiation keeps the current one
    stale = CancelRequest(memory.op(origin), worker=worker, progress_seq=earlier[-1])
    assert call(memory.ops.cancel, origin, stale).status == Status.OK
    assert ready.empty()
    cancel = CancelRequest(memory.op(origin), worker=worker, progress_seq=current)
    assert call(memory.ops.cancel, origin, cancel).status == Status.OK
    next_domain, next_worker, _ = ready.get(timeout=5)
    assert (leaving, worker) != (next_domain, next_worker)
    assert ask(next_domain, next_worker).credits


def test_byte_turns_carry_deficit_to_a_larger_page_and_drop_idle_demand():
    turns = GrantTurns(PAGE)
    strides = {"small": PAGE, "large": PAGE * 3}
    selected = queue.SimpleQueue()
    issued = Counter()

    def ask(group):
        return turns.request(
            group, "worker", strides[group], 24, 1, lambda: selected.put(group)
        )

    first, _ = ask("small")
    _, pages = ask("large")
    assert pages == 0
    turns.finish(first, 1, more=True, ready=lambda: selected.put("small"))
    issued["small"] = PAGE
    while min(issued[group] for group in strides) < 9 * PAGE:
        group = selected.get_nowait()
        demand, pages = ask(group)
        assert pages > 0
        issued[group] += pages * strides[group]
        assert abs(issued["small"] - issued["large"]) <= strides["large"]
        turns.finish(demand, pages, more=True, ready=lambda g=group: selected.put(g))
    turns.cancel("small")
    assert ask("large")[1] == 24


@pytest.mark.parametrize("end", ["worker_cancel", "domain_close", "unanswered_notice"])
def test_an_unclaimed_turn_releases_the_other_run(end):
    now = 0
    turns = GrantTurns(PAGE, clock=lambda: now)
    ready = threading.Event()
    other_ready = threading.Event()
    first, pages = turns.request("A", "a", PAGE, 4, 10, ready.set)
    assert pages == 4
    _, pages = turns.request("B", "b", PAGE, 4, 20, other_ready.set, domain=DOMAIN)
    assert pages == 0
    turns.finish(first, 4)
    assert other_ready.is_set()
    _, pages = turns.request("A", "a", PAGE, 4, 11, ready.set)
    assert pages == 0
    if end == "worker_cancel":
        turns.cancel("B", "b")
    elif end == "domain_close":
        turns.cancel("B", domain=DOMAIN)
    else:
        now += 30
        turns.release_unclaimed(30)
    assert ready.is_set()
    assert turns.request("A", "a", PAGE, 4, 12, ready.set)[1] == 4


def test_losing_the_grant_connection_releases_its_selected_turn(memory):
    old, _ = memory.connect(grant_progress=True)
    ready = threading.Event()
    old.on_grant_ready = lambda notice: ready.set()
    other = dataclasses.replace(DOMAIN, node_id="gpu-b")
    other_origin = peer_origin(other.node_id, other.node_epoch)
    seed = memory.reserve(domain=other).credits
    assert call(
        memory.ops.cancel,
        other_origin,
        CancelRequest(memory.op(other_origin), domain=other, locations=seed),
    ).freed
    seed = memory.reserve().credits
    op = memory.op()
    request = ReserveRequest(op, 12, domain=DOMAIN, worker="old", progress_seq=op.seq)
    granted = memory.send(old, RemoteMessageType.RESERVE, request)
    assert granted.waiting and granted.credits
    assert memory.send(
        old,
        RemoteMessageType.CANCEL,
        CancelRequest(memory.op(), domain=DOMAIN, locations=seed),
    ).freed
    assert ready.wait(5)
    next_run = threading.Event()
    assert (
        ask_progress(
            memory, other, "live", 1, lambda error=None: next_run.set()
        ).short_reason
        == "turn"
    )
    _, duplicate = memory.connect(grant_progress=True)
    assert duplicate.refusal == HelloRefusal.DUPLICATE and not next_run.is_set()
    old.close()
    assert next_run.wait(5)
    assert ask_progress(memory, other, "live", 1, lambda error=None: None).credits
    opened = []

    def reconnected():
        conn, hello = memory.connect(grant_progress=True)
        opened.append(conn)
        return hello.status == Status.OK

    wait_until(reconnected)
    replay = memory.send(opened[-1], RemoteMessageType.RESERVE, request)
    assert replay.credits == granted.credits and not replay.waiting


@pytest.mark.parametrize("memory", ["", "ssd"], indirect=True)
def test_hello_keeps_a_live_run_and_waits_for_the_old_cleanup(memory):
    first, hello = memory.connect()
    assert hello.status == Status.OK
    _, duplicate = memory.connect()
    assert duplicate.status == Status.REJECTED
    assert duplicate.refusal == HelloRefusal.DUPLICATE
    assert duplicate.node_id == hello.node_id
    grant = memory.send(
        first, RemoteMessageType.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    assert grant.credits
    _, waiting = memory.connect(node_epoch="run-b")
    assert waiting.refusal == HelloRefusal.NOT_READY
    wait_until(lambda: first.closed)
    wait_until(lambda: memory.connect(node_epoch="run-b")[1].status == Status.OK)
    assert memory.connect()[1].refusal == HelloRefusal.RETIRED


@pytest.mark.parametrize("memory", ["", "ssd"], indirect=True)
def test_every_memory_node_acknowledges_a_lease_release(memory):
    conn, _ = memory.connect()
    for code, request in (
        (RemoteMessageType.UNSTAGE, UnstageRequest("worker", [])),
        (RemoteMessageType.READER_EXIT, ReaderExitRequest("worker")),
    ):
        assert conn.call(code, request, 3).status == Status.OK


def test_new_run_waits_for_a_writer_revocation_already_running(memory, monkeypatch):
    conn, _ = memory.connect()
    grant = memory.send(
        conn, RemoteMessageType.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    assert grant.credits
    transport = memory.parts._writers[DOMAIN].transport
    deregister = transport.deregister
    revoking, release = threading.Event(), threading.Event()

    def held(*args):
        revoking.set()
        assert release.wait(5)
        return deregister(*args)

    monkeypatch.setattr(transport, "deregister", held)
    fence = FenceDomainRequest(memory.op(), DOMAIN)
    with ThreadPoolExecutor(max_workers=1) as pool:
        fencing = pool.submit(memory.send, conn, RemoteMessageType.FENCE_DOMAIN, fence)
        try:
            assert revoking.wait(5)
            # Both before the revocation ends, however far the cleanup got
            _, first = memory.connect(node_epoch="run-b")
            _, second = memory.connect(node_epoch="run-b")
        finally:
            release.set()
        with pytest.raises(ConnectionError):
            fencing.result(5)
    assert first.refusal == second.refusal == HelloRefusal.NOT_READY
    wait_until(lambda: memory.connect(node_epoch="run-b")[1].status == Status.OK)


def test_a_reserve_run_after_its_connection_was_lost_grants_nothing(
    memory, monkeypatch
):
    conn, _ = memory.connect()
    (lost,) = [c for c in memory.parts.server._connections if c.hello]
    req = ReserveRequest(memory.op(), 1, domain=DOMAIN)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with pause_call(monkeypatch, memory.ops, "reserve") as (held, go, _):
            first = pool.submit(memory.send, conn, RemoteMessageType.RESERVE, req)
            assert held.wait(5)
            lost.close()
            # The loss cleanup waits for the RESERVE the reader took
            assert memory.connect()[1].refusal == HelloRefusal.NOT_READY
            go.set()
        with pytest.raises(ConnectionError):
            first.result(5)
    again = []

    def reconnected():
        new, hello = memory.connect()
        again.append(new)
        return hello.status == Status.OK

    wait_until(reconnected)
    replay = memory.send(again[-1], RemoteMessageType.RESERVE, req)
    assert not replay.credits
    assert memory.node.pools.bytes_in(PageState.CREDITED) == 0


@pytest.mark.parametrize("memory", ["", "ssd"], indirect=True)
def test_nothing_after_an_accepted_goodbye_is_taken(memory, monkeypatch):
    from maru_common.remote_protocol import AgentsRequest, GoodbyeRequest
    from maru_common.serializer import op_digest

    conn, _ = memory.connect()
    grant = memory.send(
        conn, RemoteMessageType.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    key = Key("ns", "after-goodbye")
    write = RemoteWriteDoneRequest(
        memory.op(), [Written(key, grant.credits[0], PAGE, TransferEnd.DONE)], DOMAIN
    )
    write = dataclasses.replace(
        write, op=dataclasses.replace(write.op, digest=op_digest(write))
    )
    received = []
    seen = memory.ops.peer_received

    def count(origin):
        received.append(origin)
        seen(origin)

    monkeypatch.setattr(memory.ops, "peer_received", count)
    answers = queue.Queue()
    with pause_call(monkeypatch, memory.ops, "agents") as (entered, go, _):
        conn.submit(RemoteMessageType.AGENTS, AgentsRequest(), answers.put)
        if memory.config.top.store == "ssd":
            assert entered.wait(5)  # the control lane is busy
        conn.submit(RemoteMessageType.GOODBYE, GoodbyeRequest(), answers.put)
        conn.submit(RemoteMessageType.WRITE_DONE, write, answers.put)
        conn._sock.shutdown(socket.SHUT_WR)  # the answers are still read
        if memory.config.top.store == "ssd":
            wait_until(lambda: len(received) >= 2)  # GOODBYE was taken
        go.set()
        replies = [answers.get(timeout=5) for _ in range(3)]
    assert replies[0].status == Status.OK and replies[1].status == Status.OK
    assert isinstance(replies[2], ConnectionError)
    if memory.config.top.store == "ssd":
        # The untaken credit is fenced with the retired run, never persisted
        regions = memory.node.staging_regions
        wait_until(
            lambda: regions.stats()["write_kept_bytes"].get(DOMAIN.node_id) == PAGE
        )
        assert not memory.fake.server.ms_service.catalog.locations(key)
    else:
        wait_until(lambda: state(memory, grant.credits[0]) == PageState.FREE)
        assert key not in memory.fake.keys()


def add_pool(memory, name):
    parts = memory.parts
    (pool_id,) = memory.node.pools.pool_ids()
    info = dataclasses.replace(memory.node.pools.pool_info(pool_id), pool_id=name)
    mapping, _ = mapped(info.capacity)
    parts.attach(info.pool_id, mapping)
    registration = max(p.pool_registration for p in parts.remote_pools()) + 1
    return parts.publish(info, registration)


def test_first_reserve_uses_ranges_registered_before_domain_setup(
    memory, monkeypatch, refill_done
):
    (pool_id,) = memory.node.pools.pool_ids()
    info = add_pool(memory, "added")
    ready = {
        name: set(agent.registered) for name, agent in FakeNixlAgent.registry.items()
    }
    with pause_call(monkeypatch, memory.parts, "_make_transport") as (entered, _, _):
        first = memory.reserve()
        assert first.credits and entered.wait(5)
        writer = first.write_agent
        assert {p.pool_id for p in writer.pools} == {pool_id, info.pool_id}
        assert ready[writer.agent_name] == {(p.base, p.capacity) for p in writer.pools}
        assert fence(memory).result == FenceResult.SUCCESS
        assert FakeNixlAgent.registry[writer.agent_name].closed
        added = add_pool(memory, "during-refill")
    assert refill_done.wait(5)
    ready = {
        name
        for name, agent in FakeNixlAgent.registry.items()
        if (added.base, added.capacity) in agent.registered
    }
    other = memory.reserve(domain=dataclasses.replace(DOMAIN, number=2))
    assert other.credits and other.write_agent.agent_name in ready
    assert {p.pool_id for p in other.write_agent.pools} == {
        pool_id,
        info.pool_id,
        added.pool_id,
    }


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
def test_unconfirmed_ssd_writer_registration_keeps_staging(
    memory, refill_done, monkeypatch
):
    import time
    from types import SimpleNamespace

    from maru_common.remote_protocol import DEFAULT_WRITER_SETUP_TIMEOUT_S

    now = time.monotonic()
    monkeypatch.setattr(
        "maru_storage_service.memory_node.time", SimpleNamespace(monotonic=lambda: now)
    )
    mapping = memory.node.staging_regions.write.mapping
    with pause_call(monkeypatch, FakeTransport, "register") as (registering, _, _):
        assert memory.reserve().credits and registering.wait(5)
        now += DEFAULT_WRITER_SETUP_TIMEOUT_S
        memory.node.stop()
        assert memory.node.teardown_failed and not mapping.closed
    assert refill_done.wait(5)
    assert not mapping.closed


@pytest.mark.parametrize("pages", [0, -1, MAX_BATCH + 1])
def test_reserve_bounds(memory, pages):
    assert memory.reserve(pages).status == Status.REJECTED


@pytest.mark.parametrize(
    "domain",
    [
        None,
        dataclasses.replace(DOMAIN, node_epoch="wrong"),
        dataclasses.replace(DOMAIN, instance=""),
    ],
)
def test_domain_is_required_and_bound_to_the_origin(memory, domain):
    response = call(
        memory.ops.reserve, A, ReserveRequest(memory.op(), 1, domain=domain)
    )
    assert response.status == Status.REJECTED


def test_done_commits_and_duplicate_frees_only_the_offer(memory):
    first = memory.reserve().credits
    assert memory.write(first).items[0].result == ItemResult.ADDED
    second = memory.reserve().credits
    outcome = memory.write(second).items[0]
    assert outcome.result == ItemResult.DUPLICATE
    assert outcome.location.allocation_id == first[0].allocation_id
    assert state(memory, first[0]) == PageState.READY
    assert state(memory, second[0]) == PageState.FREE


def test_wrong_domain_and_wrong_allocation_do_not_release_credit(memory):
    (credit,) = memory.reserve().credits
    other = dataclasses.replace(DOMAIN, number=2)
    memory.reserve(domain=other)
    assert memory.write([credit], other).items[0].result == ItemResult.REJECTED
    invalid = dataclasses.replace(credit, allocation_id="wrong")
    assert memory.write([invalid]).items[0].result == ItemResult.REJECTED
    assert state(memory, credit) == PageState.CREDITED


@pytest.mark.parametrize("stopping", [False, True])
def test_write_done_answers_only_after_catalog_commit(memory, monkeypatch, stopping):
    from maru_storage_service.ports import ReplyError

    store = memory.node.store
    committed, stopping_now = threading.Event(), threading.Event()
    if stopping:
        commit = store.metadata.commit
        stop = store.metadata.stop

        def lose_reply(items):
            commit(items)
            committed.set()
            assert stopping_now.wait(5)
            raise ReplyError("COMMIT result unknown")

        def stop_metadata():
            stopping_now.set()
            stop()

        monkeypatch.setattr(store.metadata, "commit", lose_reply)
        monkeypatch.setattr(store.metadata, "stop", stop_metadata)
    (credit,) = memory.reserve().credits
    memory.fake.pause()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(memory.write, [credit])
        try:
            wait_until(lambda: state(memory, credit) == PageState.PENDING)
            assert not future.done()
            assert not memory.fake.by_loc
        finally:
            memory.fake.resume()
        if stopping:
            assert committed.wait(5)
            store.stop()
            # The run ends and the connection closes without a reply
            assert future.result(5) is None
            assert state(memory, credit) == PageState.PENDING
        else:
            assert future.result(5).items[0].result == ItemResult.ADDED
            assert state(memory, credit) == PageState.READY


def test_cancel_locations_and_reserve_sequence_return_only_never_posted(memory):
    op = memory.op()
    credits = call(memory.ops.reserve, A, ReserveRequest(op, 3, domain=DOMAIN)).credits
    assert memory.write(credits[:1]).items[0].result == ItemResult.ADDED
    req = CancelRequest(
        memory.op(), reserve_seq=op.seq, locations=[credits[1]], domain=DOMAIN
    )
    assert call(memory.ops.cancel, A, req).freed == 2
    assert (
        call(memory.ops.cancel, A, dataclasses.replace(req, op=memory.op())).freed == 0
    )
    assert state(memory, credits[0]) == PageState.READY


def test_cancel_before_reserve_tombstones_and_ack_forgets(memory):
    req = CancelRequest(memory.op(), reserve_seq=30, domain=DOMAIN)
    assert call(memory.ops.cancel, A, req).freed == 0
    op = dataclasses.replace(memory.op(), seq=30)
    assert (
        call(memory.ops.reserve, A, ReserveRequest(op, 1, domain=DOMAIN)).credits == []
    )
    op = dataclasses.replace(memory.op(), seq=31, ack=30)
    assert call(memory.ops.reserve, A, ReserveRequest(op, 1, domain=DOMAIN)).credits
    assert not memory.ops._tombstones


@pytest.mark.parametrize("quarantined_pool", [False, True])
def test_fence_precedes_reuse_and_rejects_old_domain(
    memory, monkeypatch, quarantined_pool
):
    (credit,) = memory.reserve().credits
    pools = memory.node.pools
    pools.budgets.transfer_reserve_bytes["dram"] = 15 * PAGE
    other = dataclasses.replace(DOMAIN, node_id="gpu-b")
    ready = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        with pause_call(monkeypatch, memory.parts, "fence") as (fencing, _, _):
            result = pool.submit(fence, memory)
            assert fencing.wait(5)
            assert state(memory, credit) == PageState.QUARANTINED
            assert pools.bytes_in(PageState.FREE) == 15 * PAGE
            waiting = ask_progress(memory, other, "waiting", 1, ready.set)
            assert waiting.waiting and waiting.short_reason == "space"
            if quarantined_pool:
                pools.quarantine_pool(credit.pool_id)
        assert result.result(5).result == FenceResult.SUCCESS
    assert ready.wait(5)
    if quarantined_pool:
        assert state(memory, credit) == PageState.QUARANTINED
        refused = ask_progress(memory, other, "waiting", 1, ready.set)
        assert not refused.waiting and not refused.credits
    else:
        assert state(memory, credit) == PageState.FREE
    assert memory.write([credit]).status == Status.REJECTED
    rejected = memory.reserve()
    assert rejected.status == Status.REJECTED and rejected.domain_fenced
    assert fence(memory).result == FenceResult.SUCCESS


def test_a_fence_of_one_instance_preserves_other_writers_and_shared_reads(memory):
    a = memory.reserve()
    other = dataclasses.replace(DOMAIN, instance="other")
    b = memory.reserve(domain=other)
    shared = memory.parts.exporter.exports()
    assert fence(memory).result == FenceResult.SUCCESS
    assert memory.parts.exporter.exports() == shared
    assert memory.write(b.credits, other).items[0].result == ItemResult.ADDED
    assert state(memory, a.credits[0]) == PageState.FREE


def test_fence_holds_commit_pending_until_the_result(memory):
    credits = memory.reserve(2).credits
    memory.fake.pause()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(memory.write, credits[:1])
        try:
            wait_until(lambda: state(memory, credits[0]) == PageState.PENDING)
            assert fence(memory).result == FenceResult.SUCCESS
            assert state(memory, credits[0]) == PageState.PENDING
            assert state(memory, credits[1]) == PageState.FREE
            assert not future.done()
        finally:
            memory.fake.resume()
        assert future.result(5).items[0].result == ItemResult.ADDED
    assert state(memory, credits[0]) == PageState.READY


def test_commit_response_loss_during_fence_never_frees_published_page(memory):
    from maru_common.protocol import MessageType

    (credit,) = memory.reserve().credits
    memory.fake.drop_responses(MessageType.COMMIT, 10)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(memory.write, [credit])
        try:
            wait_until(lambda: bool(memory.fake.by_loc))
            assert state(memory, credit) == PageState.PENDING
            assert fence(memory).result == FenceResult.SUCCESS
            assert state(memory, credit) == PageState.PENDING and not future.done()
        finally:
            memory.fake._drop_responses[MessageType.COMMIT] = 0
        assert future.result(5).items[0].result == ItemResult.ADDED


@pytest.mark.parametrize("trigger", ["explicit", "ttl"])
def test_fence_failure_is_q2_and_time_or_late_done_never_releases_it(
    memory, monkeypatch, trigger
):
    (credit,) = memory.reserve().credits
    with monkeypatch.context() as patch:
        fail_fence(memory, patch)
        if trigger == "ttl":
            memory.ops._clock = lambda: 10**20
            assert memory.ops.sweep() == 1
        else:
            assert fence(memory).result == FenceResult.FAILURE
        assert state(memory, credit) == PageState.QUARANTINED
        memory.ops._clock = lambda: 10**20
        assert memory.ops.sweep() == 0
        assert memory.write([credit]).status == Status.REJECTED
        rejected = memory.reserve()
        assert rejected.status == Status.REJECTED and not rejected.domain_fenced
        assert (
            call(
                memory.ops.cancel,
                A,
                CancelRequest(memory.op(), locations=[credit], domain=DOMAIN),
            ).freed
            == 0
        )
        assert memory.ops.quarantined[DOMAIN.node_id] == PAGE
    assert fence(memory).result == FenceResult.SUCCESS
    assert state(memory, credit) == PageState.FREE
    assert memory.ops.quarantined[DOMAIN.node_id] == 0


def test_quarantine_cap_is_by_gpu_node_across_runs(memory, monkeypatch):
    credits = memory.reserve(2).credits
    with monkeypatch.context() as patch:
        fail_fence(memory, patch)
        assert (
            memory.write(credits, end=TransferEnd.UNKNOWN).items[0].result
            == ItemResult.OK
        )
        replacement = dataclasses.replace(DOMAIN, node_epoch="run-b")
        denied = memory.reserve(domain=replacement)
        assert denied.credits == [] and denied.limit == RoomLimit.QUARANTINE
        assert not memory.reserve(
            domain=dataclasses.replace(DOMAIN, node_id="gpu-b")
        ).limit
        assert memory.ops.quarantined[DOMAIN.node_id] == 2 * PAGE
    fence(memory)


@pytest.mark.parametrize("can_grow", [True, False])
def test_a_capped_reserve_retires_only_strides_that_cannot_grow(
    memory, monkeypatch, can_grow
):
    ops = memory.ops
    retired = []
    growth = type(
        "Growth",
        (),
        {
            "can_grow": lambda self, stride: can_grow,
            "request": lambda self, stride, n: True,
        },
    )()
    monkeypatch.setattr(ops.pools, "growth", growth)
    monkeypatch.setattr(ops.pools, "available_pool", lambda *args: None)
    monkeypatch.setattr(ops.pools, "grade_room", lambda *args: 0)
    monkeypatch.setattr(
        ops.manager, "request_remote_retire", lambda *args: retired.append(args) or True
    )
    request = ReserveRequest(memory.op(), 2, domain=DOMAIN)
    answer = dataclasses.replace(
        memory.reserve(1), status=Status.OK, credits=[], short_reason="node_cap"
    )
    key = ops._wait_key(A, request, answer, 0)
    assert key == (("growth", PAGE) if can_grow else ("space", PAGE))
    assert bool(retired) is not can_grow


@pytest.mark.parametrize("memory", ["dram", "ssd"], indirect=True)
def test_unknown_fences_the_entire_domain_but_preserves_accepted_done(memory):
    credits = memory.reserve(2).credits
    request = RemoteWriteDoneRequest(
        memory.op(),
        [
            Written(Key("ns", "known"), credits[0], PAGE, TransferEnd.DONE),
            Written(Key("ns", "unknown"), credits[1], PAGE, TransferEnd.UNKNOWN),
        ],
        DOMAIN,
    )
    response = call(memory.ops.write_done, A, request)
    assert [i.result for i in response.items] == [ItemResult.ADDED, ItemResult.OK]
    if memory.config.top.store == "ssd":
        assert response.consumed == [0]
        assert (
            memory.reserve(domain=dataclasses.replace(DOMAIN, number=2)).credits == []
        )
        assert memory.node.pools.bytes_in(PageState.FREE) == 15 * PAGE
    else:
        assert state(memory, credits[0]) == PageState.READY
        assert state(memory, credits[1]) == PageState.FREE
        assert memory.ops.quarantined[DOMAIN.node_id] == 0


@pytest.mark.parametrize("trigger", ["lost", "retired", "ttl"])
def test_connection_loss_retirement_and_silence_fence_before_reuse(
    memory, monkeypatch, trigger
):
    now = 0.0
    monkeypatch.setattr(memory.ops, "_clock", lambda: now)
    (credit,) = memory.reserve().credits
    original = memory.parts.fence
    observed = []

    def checked(domain):
        observed.append(state(memory, credit))
        original(domain)

    monkeypatch.setattr(memory.parts, "fence", checked)
    if trigger == "ttl":
        now = memory.ops.reserve_ttl_s - 1
        assert memory.ops.sweep() == 0
        now += 1
        assert memory.ops.sweep() == 1
    else:
        getattr(memory.ops, f"peer_{trigger}")(A)
    assert observed == [PageState.QUARANTINED]
    assert state(memory, credit) == PageState.FREE
    assert memory.reserve().status == Status.REJECTED


def test_pings_preserve_idle_domains_and_later_write_succeeds(memory, monkeypatch):
    now = 0.0
    monkeypatch.setattr(memory.ops, "_clock", lambda: now)
    conn, hello = memory.connect()
    assert hello.status == Status.OK
    first = memory.send(
        conn,
        RemoteMessageType.RESERVE,
        ReserveRequest(memory.op(), 1, domain=DOMAIN),
    )
    other_domain = dataclasses.replace(DOMAIN, instance="other")
    other = memory.send(
        conn,
        RemoteMessageType.RESERVE,
        ReserveRequest(memory.op(), 1, domain=other_domain),
    )
    (credit,) = first.credits
    (idle,) = other.credits
    for _ in range(8):
        now += memory.ops.reserve_ttl_s / 2
        assert conn.call(RemoteMessageType.PING, PingRequest(), 3).status == Status.OK
        assert memory.ops.sweep() == 0
        assert state(memory, credit) == state(memory, idle) == PageState.CREDITED

    worker = FakeTransport("idle-writer")
    data, addr = mapped(PAGE, 7)
    try:
        worker.register(addr, PAGE)
        peer = worker.add_peer(first.write_agent.agent_metadata)
        remote = first.write_agent.pools[0].base + credit.offset
        assert (
            worker.post("WRITE", peer, [(addr, remote, PAGE)]).poll_state()
            == TransferState.DONE
        )
        answer = memory.send(
            conn,
            RemoteMessageType.WRITE_DONE,
            RemoteWriteDoneRequest(
                memory.op(),
                [Written(Key("ns", "after-idle"), credit, PAGE, TransferEnd.DONE)],
                DOMAIN,
            ),
        )
        assert answer.status == Status.OK
        assert answer.items[0].result == ItemResult.ADDED
        assert state(memory, credit) == PageState.READY
        pool = memory.parts._maps[credit.pool_id]
        assert pool[credit.offset : credit.offset + PAGE] == bytes([7]) * PAGE
    finally:
        worker.close()
        data.close()

    now += memory.ops.reserve_ttl_s - 1
    assert memory.ops.sweep() == 0
    now += 1
    assert memory.ops.sweep() == 1
    assert state(memory, idle) == PageState.FREE
    assert state(memory, credit) == PageState.READY


@pytest.mark.parametrize("setup", ["granted", "failed", "writer_limit", "cancelled"])
def test_writer_setup_starts_credit_ttl_at_completion(memory, monkeypatch, setup):
    now = 0
    ops = memory.ops
    monkeypatch.setattr(ops, "_clock", lambda: now)
    monkeypatch.setattr(ops, "reserve_ttl_s", 10)
    (same_origin,) = memory.reserve(
        domain=dataclasses.replace(DOMAIN, instance="b")
    ).credits
    (silent,) = memory.reserve(
        domain=dataclasses.replace(DOMAIN, node_id="gpu-b")
    ).credits
    writer = memory.parts.writer

    op = memory.op()

    def slow(domain, deadline):
        nonlocal now
        now += 13
        assert ops.sweep() == 1
        assert state(memory, silent) == PageState.FREE
        assert state(memory, same_origin) == PageState.CREDITED
        if setup == "failed":
            raise OSError("NIC registration failed")
        if setup == "writer_limit":
            memory.parts.domains_max = 1
        if setup == "cancelled":
            cancel = CancelRequest(memory.op(), reserve_seq=op.seq, domain=domain)
            assert call(ops.cancel, A, cancel).status == Status.OK
        return writer(domain, deadline)

    monkeypatch.setattr(memory.parts, "writer", slow)

    swept = []

    def reserve(origin, req, done):
        def before_reply(reply):
            swept.append(ops.sweep())
            done(reply)

        ops.reserve(origin, req, before_reply)

    answer = call(reserve, A, ReserveRequest(op, 1, domain=DOMAIN))
    assert swept == [0]
    if setup == "granted":
        assert answer.status == Status.OK
        assert state(memory, answer.credits[0]) == PageState.CREDITED
    else:
        assert not answer.credits and answer.write_agent is None
        assert answer.status == (Status.REJECTED if setup == "failed" else Status.OK)
    now += 9
    assert ops.sweep() == 0
    now += 1
    assert ops.sweep() == 1 + len(answer.credits)
    assert state(memory, same_origin) == PageState.FREE
    assert not answer.credits or memory.reserve().domain_fenced


@pytest.mark.parametrize("memory", ["dram", "ssd_two_kept"], indirect=True)
def test_grant_rechecks_quarantine_after_setup(memory, monkeypatch):
    if memory.config.top.store == "ssd":
        assert memory.reserve().credits
        successor = memory.successor()
        memory.node.stop()
        successor.start()
        memory.node, memory.parts, memory.ops = (
            successor,
            successor.role.parts,
            successor.role.ops,
        )
        other = dataclasses.replace(DOMAIN, instance="other")
        assert memory.reserve(domain=other).credits
        writer = memory.parts.writer

        def fence_during_setup(domain, deadline):
            agent = writer(domain, deadline)
            assert fence(memory, other).result == FenceResult.SUCCESS
            return agent

        monkeypatch.setattr(memory.parts, "writer", fence_during_setup)
        reply = memory.reserve(2)
        assert reply.limit == RoomLimit.QUARANTINE and not reply.credits
        assert memory.node.staging_regions.stats()["write_kept_bytes"] == {
            DOMAIN.node_id: 2 * PAGE
        }
        assert memory.node.pools.bytes_in(PageState.FREE) == 16 * PAGE
        return

    old = dataclasses.replace(DOMAIN, instance="old")
    (issued,) = memory.reserve(domain=old).credits
    other = dataclasses.replace(DOMAIN, node_id="gpu-b")
    quarantined = memory.reserve(2, other).credits
    memory.ops.quarantine_max = 2 * PAGE
    writer = memory.parts.writer
    unissued = []

    def reach_limit(domain, deadline):
        agent = writer(domain, deadline)
        unissued.extend(memory.ops._domains[domain].credits.values())
        assert fence(memory, other).result == FenceResult.FAILURE
        return agent

    with monkeypatch.context() as patch:
        fail_fence(memory, patch, other)
        patch.setattr(memory.parts, "writer", reach_limit)
        answer = memory.reserve(2)
    assert answer.status == Status.OK and answer.limit == RoomLimit.QUARANTINE
    assert answer.room == 0 and not answer.credits and answer.write_agent is None
    assert len(unissued) == 2 and all(
        state(memory, c) == PageState.FREE for c in unissued
    )
    assert state(memory, issued) == PageState.CREDITED
    assert all(state(memory, c) == PageState.QUARANTINED for c in quarantined)
    assert not memory.ops._domains[DOMAIN].credits
    assert all(d != DOMAIN for d, _ in memory.ops._reserves.values())
    assert fence(memory, other).result == FenceResult.SUCCESS
    assert memory.reserve().credits


def test_writer_setup_exception_fences_and_answers(memory, monkeypatch, caplog):
    def check():
        if threading.current_thread().name.startswith("maru-writer-setup"):
            raise OSError("generation read failed")
        return True

    monkeypatch.setattr(memory.ops, "check_memory", check)
    reply = memory.reserve(2)
    assert reply.status == Status.REJECTED and reply.domain_fenced
    assert not reply.credits and reply.write_agent is None
    assert "write registration failed" in caplog.text
    assert "OSError: generation read failed" in caplog.text
    assert not memory.parts._writers
    assert memory.node.pools.bytes_in(PageState.FREE) == 16 * PAGE


@pytest.mark.parametrize("constructor", ["NixlExporter", "ConnectProgress"])
def test_writer_construction_failure_closes_private_transport(
    memory, monkeypatch, constructor
):
    built = []

    def record(name):
        transport = FakeTransport(name)
        built.append(transport.agent)
        return transport

    def fail(_):
        raise ValueError("could not construct writer")

    with (
        pause_call(monkeypatch, memory.parts, "_make_transport") as (entered, _, _),
        monkeypatch.context() as patch,
    ):
        assert memory.reserve().credits and entered.wait(5)
        patch.setattr(memory.parts, "_make_transport", record)
        patch.setattr(f"maru_storage_service.memory_node.{constructor}", fail)
        other = dataclasses.replace(DOMAIN, number=2)
        assert memory.reserve(domain=other).status == Status.REJECTED
        assert built and all(agent.closed for agent in built)
        assert fence(memory, other).result == FenceResult.SUCCESS


@pytest.mark.parametrize("stop", [False, True])
def test_stalled_private_writer_cannot_hold_shutdown_past_its_deadline(
    memory, monkeypatch, stop
):
    parts = memory.parts
    other = dataclasses.replace(DOMAIN, instance="published")
    assert memory.reserve(domain=other).credits
    entered, resume = threading.Event(), threading.Event()
    agent = parts._agent

    def stall(domain, entry):
        entered.set()
        assert resume.wait(5)
        return agent(domain, entry)

    monkeypatch.setattr(parts, "_agent", stall)
    req = ReserveRequest(memory.op(), 1, domain=DOMAIN, writer_setup_timeout_s=0.3)
    answers = []
    memory.ops.reserve(A, req, answers.append)
    try:
        assert entered.wait(2)
        with pytest.raises(TimeoutError):
            if stop:
                memory.node.role.stop_workers()
            else:
                parts.revoke()
        assert not parts._writers and not parts.exporter.exports()
        assert all(not mapping.closed for mapping in parts._maps.values())
    finally:
        resume.set()
    wait_until(lambda: answers)
    assert not answers[0].credits and not parts._pending


def test_write_wait_exception_returns_valid_grant_once(memory, caplog):
    def fail(_):
        raise OSError("extension unavailable")

    replies = []
    req = ReserveRequest(memory.op(), 1, domain=DOMAIN, wait_ms=1)
    memory.ops.reserve(A, req, replies.append, write_wait=fail)
    wait_until(lambda: replies)
    assert len(replies) == 1 and len(replies[0].credits) == 1
    assert state(memory, replies[0].credits[0]) == PageState.CREDITED
    assert "extension unavailable" in caplog.text


def test_writer_setup_logs_a_reply_error_once(memory, caplog):
    replies = []

    def done(reply):
        replies.append(reply)
        raise OSError("reply failed")

    memory.ops.reserve(A, ReserveRequest(memory.op(), 1, domain=DOMAIN), done)
    memory.ops._setup.shutdown(wait=True)
    assert len(replies) == 1 and replies[0].status == Status.OK
    assert "OSError: reply failed" in caplog.text
    assert state(memory, replies[0].credits[0]) == PageState.CREDITED
    assert DOMAIN in memory.parts._writers


def test_cancel_during_writer_setup_suppresses_the_grant(memory, monkeypatch):
    entered, resume = threading.Event(), threading.Event()
    writer = memory.parts.writer

    def slow(domain, deadline):
        agent = writer(domain, deadline)
        entered.set()
        assert resume.wait(5)
        return agent

    monkeypatch.setattr(memory.parts, "writer", slow)
    reserve = ReserveRequest(memory.op(), 2, domain=DOMAIN)
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(call, memory.ops.reserve, A, reserve)
        try:
            assert entered.wait(5)
            cancel = CancelRequest(
                memory.op(), reserve_seq=reserve.op.seq, domain=DOMAIN
            )
            assert call(memory.ops.cancel, A, cancel).status == Status.OK
        finally:
            resume.set()
        answer = first.result(5)
    assert answer.status == Status.OK and not answer.credits
    assert memory.node.pools.bytes_in(PageState.FREE) == 16 * PAGE


@pytest.mark.parametrize("end", ["fence", "lost", "retired", "stop", "revoke"])
def test_domain_ending_during_setup_never_grants_credit(memory, monkeypatch, end):
    parts = memory.parts
    entered, resume = threading.Event(), threading.Event()
    agent = parts._agent
    built = []

    def slow(domain, entry):
        built.append(entry.transport)
        entered.set()
        assert resume.wait(5)
        return agent(domain, entry)

    monkeypatch.setattr(parts, "_agent", slow)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(memory.reserve)
        try:
            assert entered.wait(5)
            assert not memory.reserve().credits and len(built) == 1
            if end == "stop":
                stopping = executor.submit(memory.ops.stop)
                wait_until(lambda: DOMAIN in parts._closed_domains)
                assert not stopping.done()
            elif end == "revoke":
                revoking = executor.submit(parts.revoke)
                wait_until(lambda: parts._closed)
                assert not revoking.done()
            elif end == "fence":
                fencing = executor.submit(fence, memory)
                wait_until(lambda: DOMAIN in parts._closed_domains)
                assert not fencing.done()
            else:
                # The run's cleanup ends once the deferred revocation has
                ending = executor.submit(getattr(memory.ops, f"peer_{end}"), A)
                wait_until(lambda: DOMAIN in parts._closed_domains)
                assert not ending.done()
            assert DOMAIN not in parts._writers
            assert memory.node.pools.bytes_in(PageState.FREE) == 15 * PAGE
        finally:
            resume.set()
        reply = first.result(5)
        if end == "fence":
            assert fencing.result(5).result == FenceResult.SUCCESS
        if end == "revoke":
            revoking.result(5)
        if end == "stop":
            stopping.result(5)
        if end in ("lost", "retired"):
            ending.result(5)
    assert reply.status == Status.REJECTED and not reply.credits
    if end in ("lost", "retired"):
        assert A not in memory.ops._last_received
    assert DOMAIN not in parts._writers and not built[0].agent.regs
    assert memory.node.pools.bytes_in(PageState.FREE) == 16 * PAGE


@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_private_revocation_keeps_pages_held_while_another_gpu_pings(
    memory, monkeypatch, cleanup_fails
):
    other, hello = memory.connect(node_id="gpu-b")
    assert hello.status == Status.OK
    parts = memory.parts
    registered, resume = threading.Event(), threading.Event()
    revoking, finish = threading.Event(), threading.Event()
    agent = parts._agent

    def pause(domain, entry):
        deregister = entry.transport.deregister

        def delayed(registration):
            first_attempt = not revoking.is_set()
            revoking.set()
            assert finish.wait(5)
            if cleanup_fails and first_attempt:
                raise RuntimeError("NIC busy")
            deregister(registration)

        monkeypatch.setattr(entry.transport, "deregister", delayed)
        result = agent(domain, entry)
        registered.set()
        assert resume.wait(5)
        return result

    monkeypatch.setattr(parts, "_agent", pause)
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(memory.reserve)
        try:
            assert registered.wait(5)
            (page,) = memory.ops._domains[DOMAIN].credits.values()
            replies = []

            def request_fence():
                memory.ops.fence_domain(
                    A, FenceDomainRequest(memory.op(), DOMAIN), replies.append
                )

            request_fence()
            assert not replies
            resume.set()
            assert revoking.wait(5)
            assert (
                other.call(RemoteMessageType.PING, PingRequest(), 0.5).status
                == Status.OK
            )
            assert state(memory, page) == PageState.CREDITED
            assert not memory.ops.quarantined[DOMAIN.node_id]
            request_fence()
            assert not replies
        finally:
            resume.set()
            finish.set()
        reply = first.result(5)
    assert (
        reply.status == Status.REJECTED
        and not reply.credits
        and reply.write_agent is None
    )
    expected = FenceResult.FAILURE if cleanup_fails else FenceResult.SUCCESS
    assert [answer.result for answer in replies] == [expected, expected]
    if cleanup_fails:
        assert not reply.domain_fenced
        assert fence(memory).result == FenceResult.FAILURE
        assert state(memory, page) == PageState.QUARANTINED
    else:
        assert reply.domain_fenced and state(memory, page) == PageState.FREE


def test_requests_from_another_peer_do_not_extend_a_silent_peers_ttl(
    memory, monkeypatch
):
    now = 0.0
    monkeypatch.setattr(memory.ops, "_clock", lambda: now)
    (silent,) = memory.reserve().credits
    domain = dataclasses.replace(DOMAIN, node_id="gpu-b")
    conn, hello = memory.connect(node_id=domain.node_id)
    assert hello.status == Status.OK
    reserved = memory.send(
        conn,
        RemoteMessageType.RESERVE,
        ReserveRequest(
            memory.op(peer_origin(domain.node_id, domain.node_epoch)), 1, domain=domain
        ),
    )
    assert reserved.status == Status.OK
    (active,) = reserved.credits
    now = memory.ops.reserve_ttl_s
    assert conn.call(RemoteMessageType.PING, PingRequest(), 3).status == Status.OK
    assert memory.ops.sweep() == 1
    assert state(memory, silent) == PageState.FREE
    assert state(memory, active) == PageState.CREDITED


def test_late_packets_cannot_write_a_reused_page_after_fence(memory):
    first = memory.reserve()
    worker = FakeTransport("late-writer")
    data, addr = mapped(PAGE, 9)
    worker.register(addr, PAGE)
    peer = worker.add_peer(first.write_agent.agent_metadata)
    remote = first.write_agent.pools[0].base + first.credits[0].offset
    worker.stall()
    pending = worker.post("WRITE", peer, [(addr, remote, PAGE)])
    worker.fail_stalled(late=True)
    assert pending.poll_state() == TransferState.ERR
    assert fence(memory).result == FenceResult.SUCCESS
    pool = memory.parts._maps[first.credits[0].pool_id]
    offset = first.credits[0].offset
    pool[offset : offset + PAGE] = bytes([3]) * PAGE
    assert worker.deliver_late() == 0
    assert pool[offset : offset + PAGE] == bytes([3]) * PAGE
    worker.close()
    data.close()


@pytest.mark.parametrize("memory", ["", "ssd"], indirect=True)
@pytest.mark.parametrize("conflict", ["unknown_first", "done_first", "done_twice"])
def test_conflicting_items_for_one_credit_never_publish(memory, conflict):
    credit, other = memory.reserve(2).credits
    done = Written(Key("ns", "conflict"), credit, PAGE, TransferEnd.DONE)
    second = dataclasses.replace(
        done, end=TransferEnd.DONE if conflict == "done_twice" else TransferEnd.UNKNOWN
    )
    items = [second, done] if conflict == "unknown_first" else [done, second]
    items.append(Written(Key("ns", "other"), other, PAGE, TransferEnd.DONE))
    answer = call(
        memory.ops.write_done, A, RemoteWriteDoneRequest(memory.op(), items, DOMAIN)
    )
    expected = {
        "unknown_first": [ItemResult.OK, ItemResult.REJECTED],
        "done_first": [ItemResult.REJECTED, ItemResult.OK],
        "done_twice": [ItemResult.REJECTED, ItemResult.REJECTED],
    }[conflict]
    assert [item.result for item in answer.items] == [*expected, ItemResult.ADDED]
    assert answer.consumed == [2]
    if memory.config.top.store != "ssd":
        assert set(memory.fake.keys()) == {Key("ns", "other")}
        assert state(memory, credit) == (
            PageState.CREDITED if conflict == "done_twice" else PageState.FREE
        )


@pytest.mark.parametrize("full", [False, True])
def test_write_done_cannot_cross_a_fence_in_progress(memory, monkeypatch, full):
    other = dataclasses.replace(DOMAIN, node_id="gpu-b")
    origin = peer_origin(other.node_id, other.node_epoch)
    for domain in (DOMAIN, other):
        holder = peer_origin(domain.node_id, domain.node_epoch)
        initial = memory.reserve(domain=domain).credits
        assert call(
            memory.ops.cancel,
            holder,
            CancelRequest(memory.op(holder), domain=domain, locations=initial),
        ).freed
    if full:
        pools = memory.node.pools
        pools.budgets.transfer_reserve_bytes["dram"] = (
            pools.bytes_in(PageState.FREE) - PAGE
        )
    (credit,) = ask_progress(
        memory, DOMAIN, "writer", 1, lambda error=None: None
    ).credits
    before, during = threading.Event(), threading.Event()
    if full:
        assert ask_progress(
            memory, other, "before", 1, lambda error=None: before.set()
        ).waiting
    entered, release = threading.Event(), threading.Event()
    transport = memory.parts._writers[DOMAIN].transport
    original = transport.deregister

    def blocked(registration):
        entered.set()
        assert release.wait(5)
        original(registration)

    monkeypatch.setattr(transport, "deregister", blocked)
    with ThreadPoolExecutor(max_workers=2) as executor:
        fencing = executor.submit(fence, memory)
        try:
            assert entered.wait(5)
            assert state(memory, credit) == PageState.QUARANTINED
            assert memory.write([credit]).status == Status.REJECTED
            if full:
                short = ask_progress(
                    memory, other, "during", 1, lambda error=None: during.set()
                )
                assert short.waiting and not short.credits
                assert not before.is_set() and not during.is_set()
            else:
                independent = memory.reserve(domain=other)
                assert (
                    memory.write(independent.credits, other).items[0].result
                    == ItemResult.ADDED
                )
        finally:
            release.set()
        assert fencing.result(5).result == FenceResult.SUCCESS
        assert state(memory, credit) == PageState.FREE
    if full:
        assert before.wait(5)
        granted = ask_progress(memory, other, "before", 1, lambda error=None: None)
        assert granted.credits
        assert call(
            memory.ops.cancel,
            origin,
            CancelRequest(memory.op(origin), domain=other, locations=granted.credits),
        ).freed
        assert during.wait(5)
        assert ask_progress(memory, other, "during", 1, lambda error=None: None).credits


@pytest.mark.parametrize(
    "memory,evidence",
    [
        ("ssd", UnstageEnd.DONE),
        ("ssd", UnstageEnd.NOT_POSTED),
        ("ssd", UnstageEnd.NO_ANSWER),
        ("ssd", "exit"),
        ("ssd_read_pair", "held"),
    ],
    indirect=["memory"],
)
def test_ssd_read_page_needs_matching_evidence(memory, evidence):
    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == ItemResult.ADDED
    loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
    req = StageRequest(
        1,
        "reader",
        hello.stage.ssd_registration,
        [StageItem(key, loc)],
        5000,
        worker_seq=7,
    )
    ready = conn.call(RemoteMessageType.STAGE, req, 3).items[0]
    assert ready.end == StageEnd.READY
    release = Unstaged(hello.node_epoch, ready.lease, ready.offset, UnstageEnd.DONE)
    unanswered = Unstaged(hello.node_epoch, 0, 0, UnstageEnd.NO_ANSWER, 7)
    if evidence == "held":
        frame = dataclasses.replace(req, seq=2, items=req.items * 2, worker_pages=2)
        reply = conn.call(RemoteMessageType.STAGE, frame, 3)
        first, last = reply.items
        assert reply.status == Status.OK and first.end == StageEnd.READY
        assert first.offset != ready.offset
        assert last.end == StageEnd.CANCELLED and last.reason == "read_budget"
        return
    if evidence == UnstageEnd.DONE:
        for wrong in (
            dataclasses.replace(release, epoch="old"),
            dataclasses.replace(release, offset=-1),
            dataclasses.replace(unanswered, worker_seq=8),
        ):
            conn.call(RemoteMessageType.UNSTAGE, UnstageRequest("reader", [wrong]), 3)
        conn.call(RemoteMessageType.UNSTAGE, UnstageRequest("other", [release]), 3)
        other, _ = memory.connect(node_id="other")
        other.call(RemoteMessageType.UNSTAGE, UnstageRequest("reader", [release]), 3)
        assert (
            conn.call(
                RemoteMessageType.STAGE, dataclasses.replace(req, seq=2), 3
            ).status
            == Status.BUSY
        )
        renewed = conn.call(
            RemoteMessageType.STAGE,
            dataclasses.replace(req, seq=3, unstage=[release]),
            3,
        )
        assert renewed.items[0].end == StageEnd.READY
        return
    if evidence == "exit":
        conn.call(RemoteMessageType.READER_EXIT, ReaderExitRequest("reader"), 3)
        assert (
            conn.call(
                RemoteMessageType.STAGE, dataclasses.replace(req, seq=3), 3
            ).status
            == Status.REJECTED
        )
    else:
        conn.call(
            RemoteMessageType.UNSTAGE,
            UnstageRequest(
                "reader",
                [
                    unanswered
                    if evidence == UnstageEnd.NO_ANSWER
                    else dataclasses.replace(release, end=evidence)
                ],
            ),
            3,
        )
    assert (
        conn.call(
            RemoteMessageType.STAGE, dataclasses.replace(req, worker="next", seq=4), 3
        )
        .items[0]
        .end
        == StageEnd.READY
    )


def reconnected(memory):
    conn, hello = memory.connect()
    if hello.status == Status.OK:
        return conn
    conn.close()
    return None


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
@pytest.mark.parametrize("fault", ["exit", "read_error", "link_lost", "queued_lost"])
def test_ssd_pread_keeps_charge_until_io_finishes(memory, monkeypatch, fault):
    from maru_common.remote_protocol import StageResponse
    from maru_storage_service import remote_server
    from maru_storage_service.drivers import ssd_extents

    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == ItemResult.ADDED
    loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
    req = StageRequest(
        1,
        "worker",
        hello.stage.ssd_registration,
        [StageItem(key, loc)],
        5000,
        worker_seq=1,
    )
    with ThreadPoolExecutor() as threads, monkeypatch.context() as patch:
        if fault == "read_error":

            def fail(*args, **kwargs):
                raise OSError("read failed")

            patch.setattr(ssd_extents, "transfer", fail)
        if fault == "queued_lost":
            posted, held, go = (threading.Event() for _ in range(3))
            post = remote_server._Connection.post_response
            send = remote_server.send_frame

            def observed(connection, header, response, **kwargs):
                result = post(connection, header, response, **kwargs)
                if isinstance(response, StageResponse) and any(
                    i.end == StageEnd.READY for i in response.items
                ):
                    posted.set()
                return result

            def held_send(sock, frame):
                if not held.is_set():
                    held.set()
                    assert go.wait(5)
                return send(sock, frame)

            patch.setattr(remote_server._Connection, "post_response", observed)
        with pause_call(monkeypatch, ssd_extents, "transfer") as (entered, _, _):
            first = threads.submit(conn.call, RemoteMessageType.STAGE, req, 3)
            assert entered.wait(2)
            if fault == "exit":
                conn.call(RemoteMessageType.READER_EXIT, ReaderExitRequest("worker"), 3)
            next_req = dataclasses.replace(req, seq=2, worker="other")
            if fault == "queued_lost":
                # The writer holds the BUSY answer: the READY queues behind it
                patch.setattr(remote_server, "send_frame", held_send)
                threads.submit(conn.call, RemoteMessageType.STAGE, next_req, 3)
                assert held.wait(2)
            else:
                assert (
                    conn.call(RemoteMessageType.STAGE, next_req, 3).status
                    == Status.BUSY
                )
            if fault == "link_lost":
                # The answer has no way to the GPU node once the read ends
                conn.close()
                conn = wait_until(lambda: reconnected(memory))
                # Nor does the worker's NO_ANSWER free a page still being read
                lost = Unstaged(hello.node_epoch, 0, 0, UnstageEnd.NO_ANSWER, 1)
                conn.call(
                    RemoteMessageType.UNSTAGE, UnstageRequest("worker", [lost]), 3
                )
                next_req.seq = 3
                assert (
                    conn.call(RemoteMessageType.STAGE, next_req, 3).status
                    == Status.BUSY
                )
        if fault == "queued_lost":
            try:
                assert posted.wait(2)
                conn.close()  # the link ends before the writer takes the READY
                conn = wait_until(lambda: reconnected(memory))
            finally:
                go.set()
        if fault in ("link_lost", "queued_lost"):
            with pytest.raises(ConnectionError):
                first.result(3)
            stats = memory.node.staging_regions.stats
            wait_until(lambda: not stats()["read_held_bytes"].get("gpu-a"))
        else:
            assert first.result(3).items[0].end == (
                StageEnd.CANCELLED if fault == "exit" else StageEnd.ERR
            )
    assert (
        conn.call(RemoteMessageType.STAGE, dataclasses.replace(next_req, seq=4), 3)
        .items[0]
        .end
        == StageEnd.READY
    )


@pytest.mark.parametrize(
    "memory,persist_pages", [("ssd", 2), ("ssd", 4)], indirect=["memory"]
)
def test_ssd_grant_reserves_persist_until_write_finishes(
    memory, monkeypatch, persist_pages
):
    from maru_storage_service.drivers import ssd_extents
    from tests.unit.ssd_harness import pause_call as pause_writes

    first = memory.reserve(1)
    assert len(first.credits) == 1 and first.room == 3 * PAGE
    short = memory.reserve(4)
    assert len(short.credits) == 3 and short.space_limited
    full = memory.reserve(1)
    assert not full.credits and full.space_limited
    entered, resume = pause_writes(monkeypatch, ssd_extents, "transfer")
    with ThreadPoolExecutor() as threads:
        new = (first.credits + short.credits)[:persist_pages]
        write = threads.submit(memory.write, new)
        try:
            assert entered.wait(2)
            changed = threading.Event()
            previous = memory.op().seq
            short = ask_progress(
                memory, DOMAIN, "waiting", 1, lambda error=None: changed.set()
            )
            assert short.waiting and not short.credits
            stale = CancelRequest(memory.op(), worker="waiting", progress_seq=previous)
            assert call(memory.ops.cancel, A, stale).status == Status.OK
            cancel = CancelRequest(memory.op(), locations=new, domain=DOMAIN)
            assert call(memory.ops.cancel, A, cancel).freed == 0
            if persist_pages == 2:
                assert fence(memory).result == FenceResult.SUCCESS
                assert changed.is_set()
        finally:
            resume.set()
        assert changed.wait(3)
        results = [item.result for item in write.result(3).items]
        assert results == [ItemResult.ADDED] * persist_pages
        if persist_pages == 4:
            assert ask_progress(
                memory, DOMAIN, "waiting", 1, lambda error=None: None
            ).credits


@pytest.mark.parametrize(
    "memory,fault",
    [("", "commit"), ("ssd", "write"), ("ssd", "commit"), ("ssd", "publish")],
    indirect=["memory"],
)
def test_write_done_failure_reports_only_known_outcomes(memory, monkeypatch, fault):
    from maru_storage_service.drivers import ssd_extents
    from maru_storage_service.ports import ReplyError

    conn, _ = memory.connect()
    grant = memory.send(
        conn, RemoteMessageType.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    req = RemoteWriteDoneRequest(
        memory.op(),
        [Written(Key("ns", "bad"), grant.credits[0], 100, TransferEnd.DONE)],
        DOMAIN,
    )
    if fault == "commit":

        def fail(*args):
            raise ReplyError("unknown result")

        monkeypatch.setattr(memory.node.server, "commit", fail)
    elif fault == "publish":

        def fail(*args, **kwargs):
            raise RuntimeError("publication uncertain")

        monkeypatch.setattr(memory.node.tier("ssd").executor, "submit_batch", fail)
    else:

        def fail(*args, **kwargs):
            raise OSError("write failed")

        monkeypatch.setattr(ssd_extents, "transfer", fail)
    if fault == "write":
        reply = memory.send(conn, RemoteMessageType.WRITE_DONE, req)
        assert reply.items[0].result == ItemResult.REJECTED and reply.consumed == [0]
        assert memory.node.pools.bytes_in(PageState.FREE) == 16 * PAGE
    else:
        with pytest.raises(ConnectionError):
            memory.send(conn, RemoteMessageType.WRITE_DONE, req)
        assert memory.node.wait_finished(3)
        held = PageState.PENDING if fault == "commit" else PageState.TRANSFER
        assert memory.node.pools.bytes_in(held) == PAGE
        if fault == "publish":
            assert (
                memory.node.staging_regions.stats()["write_kept_bytes"][DOMAIN.node_id]
                == PAGE
            )


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
@pytest.mark.parametrize(
    "code",
    [
        RemoteMessageType.RESERVE,
        RemoteMessageType.WRITE_DONE,
        RemoteMessageType.CANCEL,
        RemoteMessageType.FENCE_DOMAIN,
        RemoteMessageType.AGENTS,
    ],
    ids=lambda code: code.name,
)
def test_full_control_lane_leaves_the_op_unadmitted(memory, monkeypatch, code):
    from maru_common.remote_protocol import (
        OP_WINDOW_FULL,
        AgentMetadata,
        AgentsRequest,
    )
    from maru_storage_service import remote_server

    conn, _ = memory.connect()
    grant = memory.send(
        conn, RemoteMessageType.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    req = {
        RemoteMessageType.RESERVE: ReserveRequest(memory.op(), 1, domain=DOMAIN),
        RemoteMessageType.WRITE_DONE: RemoteWriteDoneRequest(
            memory.op(),
            [Written(Key("ns", "k"), grant.credits[0], PAGE, TransferEnd.DONE)],
            DOMAIN,
        ),
        RemoteMessageType.CANCEL: CancelRequest(
            memory.op(), locations=grant.credits, domain=DOMAIN
        ),
        RemoteMessageType.FENCE_DOMAIN: FenceDomainRequest(memory.op(), DOMAIN),
        RemoteMessageType.AGENTS: AgentsRequest(
            add=[AgentMetadata("reader", FakeTransport("reader").metadata())]
        ),
    }[code]
    with monkeypatch.context() as patch:
        patch.setattr(remote_server, "_MAX_PENDING_HINTS", 0)
        full = (
            conn.call(code, req, 3)
            if code == RemoteMessageType.AGENTS
            else (memory.send(conn, code, req))
        )
    # Not admitted: a ledger op is sent again, AGENTS stays unapplied
    assert full.status == Status.BUSY
    assert (full.error == OP_WINDOW_FULL) == (code != RemoteMessageType.AGENTS)
    if code == RemoteMessageType.AGENTS:
        peers = memory.parts.transport.agent.peers
        assert "reader" not in peers
        assert conn.call(code, req, 3).status == Status.OK
        assert "reader" in peers
        return
    done = memory.send(conn, code, req)
    if code == RemoteMessageType.WRITE_DONE:
        assert done.items[0].result == ItemResult.ADDED
    elif code == RemoteMessageType.CANCEL:
        assert done.freed == 1
    elif code == RemoteMessageType.FENCE_DOMAIN:
        assert done.result == FenceResult.SUCCESS
    else:
        assert done.status == Status.OK
