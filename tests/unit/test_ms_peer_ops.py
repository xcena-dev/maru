# SPDX-License-Identifier: Apache-2.0
"""Credit ownership, COMMIT boundaries and registration revocation."""

import dataclasses
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from maru_common.remote_protocol import (
    CancelRequest,
    FenceDomainRequest,
    FenceResult,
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
from maru_storage_service.pool_manager import PageRef, PageState
from tests.unit.ms_node_helpers import PAGE, wait_until
from tests.unit.remote_transport_fakes import FakeTransport, mapped
from tests.unit.ssd_harness import pool_file as pool_file
from tests.unit.test_ms_memory_role import DOMAIN, A, call
from tests.unit.test_ms_memory_role import memory as memory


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


def test_write_done_answers_only_after_catalog_commit(memory):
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


def test_fence_precedes_reuse_and_rejects_old_domain(memory, monkeypatch):
    (credit,) = memory.reserve().credits
    original = memory.parts.fence
    observed = []

    def checked(domain):
        observed.append(state(memory, credit))
        assert memory.node.pools.bytes_in(PageState.FREE) == 15 * PAGE
        original(domain)

    monkeypatch.setattr(memory.parts, "fence", checked)
    assert fence(memory).result == FenceResult.SUCCESS
    assert observed == [PageState.QUARANTINED]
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
        for _ in range(2):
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
    make = memory.parts._make_transport
    closed = []

    def record(name):
        transport = make(name)
        close = transport.close

        def close_once():
            close()
            closed.append(name)

        transport.close = close_once
        return transport

    def fail(_):
        raise ValueError("could not construct writer")

    monkeypatch.setattr(memory.parts, "_make_transport", record)
    monkeypatch.setattr(f"maru_storage_service.memory_node.{constructor}", fail)
    assert memory.reserve().status == Status.REJECTED
    assert len(closed) == 1 and not memory.parts._pending


@pytest.mark.parametrize("stop", [False, True])
def test_stalled_private_writer_cannot_hold_shutdown_past_its_deadline(
    memory, monkeypatch, stop
):
    parts = memory.parts
    other = dataclasses.replace(DOMAIN, instance="published")
    assert memory.reserve(domain=other).credits
    entered, resume = threading.Event(), threading.Event()
    make = parts._make_transport

    def stall(name):
        entered.set()
        assert resume.wait(5)
        return make(name)

    monkeypatch.setattr(parts, "_make_transport", stall)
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
    make = parts._make_transport
    built = []

    def slow(name):
        transport = make(name)
        built.append(transport)
        entered.set()
        assert resume.wait(5)
        return transport

    monkeypatch.setattr(parts, "_make_transport", slow)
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
                getattr(memory.ops, f"peer_{end}")(A)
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


@pytest.mark.parametrize("unknown_first", [False, True])
def test_conflicting_done_and_unknown_for_the_same_credit_never_publish(
    memory, unknown_first
):
    (credit,) = memory.reserve().credits
    done = Written(Key("ns", "conflict"), credit, PAGE, TransferEnd.DONE)
    unknown = dataclasses.replace(done, end=TransferEnd.UNKNOWN)
    items = [unknown, done] if unknown_first else [done, unknown]
    answer = call(
        memory.ops.write_done, A, RemoteWriteDoneRequest(memory.op(), items, DOMAIN)
    )
    assert sorted(item.result for item in answer.items) == [
        ItemResult.OK,
        ItemResult.REJECTED,
    ]
    assert not memory.fake.keys()
    assert state(memory, credit) == PageState.FREE


def test_write_done_cannot_cross_a_fence_in_progress(memory, monkeypatch):
    (credit,) = memory.reserve().credits
    entered, release = threading.Event(), threading.Event()
    original = memory.parts.fence

    def blocked(domain):
        entered.set()
        assert release.wait(5)
        original(domain)

    monkeypatch.setattr(memory.parts, "fence", blocked)
    with ThreadPoolExecutor(max_workers=2) as executor:
        fencing = executor.submit(fence, memory)
        try:
            assert entered.wait(5)
            assert state(memory, credit) == PageState.QUARANTINED
            writing = executor.submit(memory.write, [credit])
            assert not writing.done()
        finally:
            release.set()
        assert fencing.result(5).result == FenceResult.SUCCESS
        assert writing.result(5).status == Status.REJECTED
    assert not memory.fake.keys()


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
@pytest.mark.parametrize("evidence", [UnstageEnd.DONE, UnstageEnd.NOT_POSTED, "exit"])
def test_ssd_read_page_needs_matching_evidence(memory, evidence):
    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == ItemResult.ADDED
    loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
    req = StageRequest(
        1, "reader", hello.stage.ssd_registration, [StageItem(key, loc)], 5000
    )
    ready = conn.call(RemoteMessageType.STAGE, req, 3).items[0]
    assert ready.end == StageEnd.READY
    release = Unstaged(hello.node_epoch, ready.lease, ready.offset, UnstageEnd.DONE)
    for wrong in (
        dataclasses.replace(release, epoch="old"),
        dataclasses.replace(release, offset=-1),
    ):
        conn.call(RemoteMessageType.UNSTAGE, UnstageRequest("reader", [wrong]), 3)
    conn.call(RemoteMessageType.UNSTAGE, UnstageRequest("other", [release]), 3)
    other, _ = memory.connect(node_id="other")
    other.call(RemoteMessageType.UNSTAGE, UnstageRequest("reader", [release]), 3)
    assert (
        conn.call(RemoteMessageType.STAGE, dataclasses.replace(req, seq=2), 3).status
        == Status.BUSY
    )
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
            UnstageRequest("reader", [dataclasses.replace(release, end=evidence)]),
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


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
@pytest.mark.parametrize("fault", ["exit", "read_error"])
def test_ssd_pread_keeps_charge_until_io_finishes(memory, monkeypatch, fault):
    from maru_storage_service.drivers import ssd_extents
    from tests.unit.ssd_harness import pause_call

    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == ItemResult.ADDED
    loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
    req = StageRequest(
        1, "worker", hello.stage.ssd_registration, [StageItem(key, loc)], 5000
    )
    if fault == "read_error":
        transfer = ssd_extents.transfer

        def fail(*args, **kwargs):
            monkeypatch.setattr(ssd_extents, "transfer", transfer)
            raise OSError("read failed")

        monkeypatch.setattr(ssd_extents, "transfer", fail)
    entered, resume = pause_call(monkeypatch, ssd_extents, "transfer")
    with ThreadPoolExecutor() as threads:
        first = threads.submit(conn.call, RemoteMessageType.STAGE, req, 3)
        try:
            assert entered.wait(2)
            if fault == "exit":
                conn.call(RemoteMessageType.READER_EXIT, ReaderExitRequest("worker"), 3)
            next_req = dataclasses.replace(req, seq=2, worker="other")
            assert conn.call(RemoteMessageType.STAGE, next_req, 3).status == Status.BUSY
        finally:
            resume.set()
        assert first.result(3).items[0].end == (
            StageEnd.CANCELLED if fault == "exit" else StageEnd.ERR
        )
        assert (
            conn.call(RemoteMessageType.STAGE, dataclasses.replace(next_req, seq=3), 3)
            .items[0]
            .end
            == StageEnd.READY
        )


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
def test_ssd_full_executor_consumes_credit_and_keeps_store_usable(memory, monkeypatch):
    from maru_storage_service.drivers import ssd_extents
    from tests.unit.ssd_harness import pause_call

    credit = memory.reserve().credits
    executor = memory.node.tier("ssd").executor
    with monkeypatch.context() as patch:
        patch.setattr(executor, "has_room", lambda n: False)
        refused = memory.write(credit)
    assert refused.consumed == [0] and refused.items[0].result == ItemResult.REJECTED
    new = memory.reserve().credits
    entered, resume = pause_call(monkeypatch, ssd_extents, "transfer")
    with ThreadPoolExecutor() as threads:
        write = threads.submit(memory.write, new)
        try:
            assert entered.wait(2)
            cancel = CancelRequest(memory.op(), locations=credit + new, domain=DOMAIN)
            assert call(memory.ops.cancel, A, cancel).freed == 0
            memory.ops.peer_lost(A)
        finally:
            resume.set()
        assert write.result(3).items[0].result == ItemResult.ADDED


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
@pytest.mark.parametrize("fault", ["write", "commit", "publish"])
def test_ssd_persist_failure_reports_only_known_outcomes(memory, monkeypatch, fault):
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
