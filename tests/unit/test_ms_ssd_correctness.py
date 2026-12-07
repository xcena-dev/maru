# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Service I/O, worker lifetime and ordering on real local sockets and memfds."""

import gc
import select
import socket
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

import pytest

from maru_storage_service.gpu import ssd_ops
from maru_storage_service.gpu.ssd_staging import StagingBusyError
from maru_storage_service.page_table import PageState
from tests.unit.ssd_harness import BASELINE, PAGE, STAGING, Peer, Service


@pytest.fixture
def service(monkeypatch):
    with tempfile.TemporaryDirectory(prefix="ss") as directory:
        svc = Service(Path(directory) / "s")
        monkeypatch.setattr(ssd_ops, "transfer", svc.io)
        svc.claim()
        svc.start()
        try:
            yield svc
        finally:
            svc.shutdown()


@pytest.fixture
def peer(service):
    p = Peer(service.path)
    try:
        yield p
    finally:
        p.close()


def test_slow_item_late_done_and_other_batch(service, peer):
    service.block_offset = PAGE
    peer.start(offsets=(0, PAGE), slots=(0, 1))
    assert service.started_io.wait(3) and service.fast_done.wait(3)
    assert not select.select([peer.sock], [], [], 0)[0]
    other = Peer(service.path)
    try:
        other.start(slots=(2,))
        assert other.finish(other.recv())[0] == 67
        other.mapping.events -= 1
        service.resume_io.set()
        reply = peer.recv()
        assert reply[1]["items"] == ["DONE", "DONE"]
        assert peer.finish(reply, expired=True) is None
        assert peer.mapping.events == 0 and service.final_count == 2
    finally:
        other.close()


def test_blocked_socket_writer_allows_other_read_and_commit(service, peer, monkeypatch):
    conn = next(iter(service.stages))
    conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 2048)
    entered, sent = threading.Event(), threading.Event()
    send_rest, post = conn._send_rest, conn.post_response

    def send(tail):
        entered.set()
        send_rest(tail)
        sent.set()

    def large_reply(header, reply):
        post(header, {**reply, "padding": "x" * (256 * 1024)})

    monkeypatch.setattr(conn, "_send_rest", send)
    monkeypatch.setattr(conn, "post_response", large_reply)
    peer.start()
    assert entered.wait(3)
    other = Peer(service.path)
    try:
        other.start()
        assert other.recv()[1]["items"] == ["DONE"]
        service.writes[other.owner] = service.pm.credit(other.owner, PAGE)
        other.start("write")
        assert other.recv()[1]["items"] == ["ADDED"]
        assert not sent.is_set()
        assert peer.recv()[1]["items"] == ["DONE"] and sent.wait(3)
    finally:
        other.close()


def test_dequeued_write_stop_and_consecutive_drains(service, peer):
    credit = service.pm.credit(peer.owner, PAGE)[0]
    service.writes[peer.owner] = [credit]
    peer.mapping.view()[:] = b"W" * PAGE
    service.block_offset = credit.offset
    peer.start("write")
    assert service.started_io.wait(3)
    service.ops.stop()
    assert not service.drain.drained and service.pm.io_ref_count == 1
    assert not service.pm.abort(peer.owner, credit)[0]
    service.pm.quarantine_holder(peer.owner)
    assert service.pm.bytes_in(PageState.TRANSFER) == PAGE
    assert not service.drain.drained
    service.resume_io.set()
    assert peer.recv()[1]["items"] == ["ADDED"]
    assert service.disk[credit.offset] == b"W" * PAGE


def test_stop_after_commit_send(service, peer):
    credit = service.pm.credit(peer.owner, PAGE)[0]
    service.writes[peer.owner] = [credit]
    service.apply.clear()
    peer.start("write")
    assert service.commit.wait(3)
    assert service.pm.bytes_in(PageState.PENDING) == PAGE
    assert service.pm.bytes_in(PageState.READY) == 4 * PAGE
    service.ops.stop()
    peer.close()
    assert not service.pm.abort(peer.owner, credit)[0]
    with service.executor._cv:
        assert service.executor._cv.wait_for(lambda: service.drain.drained, 3)
    new = Service(Path(service.path).with_name("r2"), epoch=2)
    try:
        new_credit = new.pm.credit(peer.owner, PAGE)[0]
        assert (
            new_credit.offset == credit.offset
            and new_credit.generation != credit.generation
        )
        service.apply.set()
        service.commit_threads[0].join(3)
        assert service.pm.bytes_in(PageState.READY) == 5 * PAGE
        assert new.pm.bytes_in(PageState.READY) == 4 * PAGE
        assert new.pm.abort(peer.owner, new_credit)[0]
    finally:
        new.shutdown()


@pytest.mark.parametrize("point", ["before_mark", "append_failed", "after_post"])
def test_exception_closes_without_page_return(service, peer, monkeypatch, point):
    orig = service.executor.submit_batch
    service.block_offset = 0

    def fault(jobs, *, write, publishing):
        if point == "append_failed":
            publishing()
        elif point == "after_post":
            assert orig(jobs, write=write, publishing=publishing)
        raise OSError("injected publication failure")

    monkeypatch.setattr(service.executor, "submit_batch", fault)
    peer.start()
    assert peer.recv() is None and not service.final_count and service.errors
    if point == "before_mark":
        assert not service.pm.io_ref_count
    else:
        assert service.pm.io_ref_count == 1
        service.ops.stop()
        assert not service.drain.drained
        service.resume_io.set()


@pytest.mark.parametrize("bad", ["overlap", "overlap_and_range", "duplicate_credit"])
def test_malformed_write_has_no_final_answer(service, peer, bad):
    service.block_offset = 0
    peer.start()
    assert service.started_io.wait(3)
    credit = service.pm.credit(peer.owner, PAGE)[0]
    service.writes[peer.owner] = [credit, service.sources[1]]
    offsets = {
        "overlap": (0,),
        "overlap_and_range": (0, STAGING),
        "duplicate_credit": (PAGE, 2 * PAGE),
    }[bad]
    slots = (
        (1,) if bad == "overlap" else (0, 0) if bad == "duplicate_credit" else (0, 1)
    )
    peer.start("write", offsets, slots)
    assert peer.recv() is None
    assert service.pm.io_ref_count == 1 and service.final_count == 0 and service.errors
    if bad == "duplicate_credit":
        assert isinstance(service.errors[0], ssd_ops.InvalidBatchError)
        assert service.pm.check_credit(peer.owner, credit)[0] is not None
    service.resume_io.set()


def test_read_error_retains_ready_and_retire_waits(service, peer):
    service.block_offset = 0
    del service.disk[0]
    peer.start()
    assert service.started_io.wait(3)
    ref = service.pm.find_allocation(
        service.info.pool_id, "0", service.sources[0].generation
    )
    service.resume_io.set()
    assert peer.recv()[1]["items"] == ["ERR"]
    assert ref in service.pm.pages_in(service.info.pool_id, PageState.READY)
    service.started_io.clear()
    service.resume_io.clear()
    peer.start()
    assert service.started_io.wait(3)
    service.pm.retired(ref)
    assert not service.pm.reclaim(ref)
    service.resume_io.set()
    assert peer.recv()[1]["items"] == ["ERR"]
    peer.start()
    reply = peer.recv()[1]
    assert reply["status"] == "REJECTED" and reply["items"] == ["CANCELLED"]
    assert service.pm.reclaim(ref)


def test_completed_item_stays_reserved_until_batch_finishes(service, peer, monkeypatch):
    st = next(iter(service.stages.values()))
    first_finished = threading.Event()
    release = st.release_if_idle

    def observe():
        release()
        first_finished.set()

    monkeypatch.setattr(st, "release_if_idle", observe)
    service.block_offset = PAGE
    peer.start(offsets=(0, PAGE), slots=(0, 1))
    try:
        assert service.started_io.wait(3) and first_finished.wait(3)
        assert service.pm.io_ref_count == 1
        peer.start(offsets=(0,), slots=(2,))
        assert peer.recv() is None and not service.final_count
        assert isinstance(service.errors[0], ssd_ops.InvalidBatchError)
    finally:
        service.resume_io.set()


def test_closed_admission_rejects_whole_frame(service, peer):
    service.ops.stop()
    peer.start(offsets=(0, PAGE), slots=(0, 1))
    reply = peer.recv()[1]
    assert reply["status"] == "REJECTED" and reply["reason"] == "drained"
    assert reply["items"] == ["CANCELLED", "CANCELLED"]


@pytest.mark.parametrize("kind", ["catalog", "run", "session"])
@pytest.mark.parametrize("first", ["reject", "done", "lease"])
def test_rejection_done_orders(service, peer, kind, first):
    # Each refusal is delivered with the identity of the original lookup.
    peer.start()

    def reject():
        peer.rejection(kind, "X", "R", 1)

    if first == "reject":
        reject()
    reply = peer.recv()
    if first == "done":
        reject()
    lease = peer.finish(reply)
    if first == "lease":
        reject()
        assert bytes(lease) == b"A" * PAGE
        peer.mapping.events -= 1
    else:
        assert lease is None and peer.mapping.events == 0


def test_same_location_distinct_sessions(service, peer):
    service.block_offset = 0
    a = peer.start()
    assert service.started_io.wait(3)
    peer.session = 2
    b = peer.start(offsets=(PAGE,))
    assert a != b
    peer.rejection("session", "X", "R", 2)
    service.resume_io.set()
    replies = {r[0]: r for r in (peer.recv(), peer.recv())}
    assert peer.finish(replies[b]) is None
    assert bytes(peer.finish(replies[a])) == b"A" * PAGE
    peer.mapping.events -= 1


def test_done_between_storage_close_and_on_lost(service, peer):
    peer.start()
    reply = peer.recv()
    entered = threading.Event()
    resume = threading.Event()

    def lost(_):
        entered.set()
        assert resume.wait(3)
        peer.mapping.retire()

    peer.conn._on_lost = lost
    failure = threading.Thread(target=peer.conn._fail, args=("EOF",))
    failure.start()
    try:
        assert entered.wait(3) and peer.conn.closed and peer.mapping.live
        assert peer.finish(reply) is None and peer.mapping.events == 0
    finally:
        resume.set()
        failure.join(3)


def test_contradictory_reply_closes_original(service, peer):
    service.contradict = True
    peer.start()
    assert peer.finish(peer.recv()) is None and peer.conn.closed
    assert peer.mapping.events == 0


def test_old_reply_delivered_on_replacement(service, peer):
    peer.start()
    old = peer.recv()
    peer.close()
    assert peer.mapping.closed.wait(3)
    new = Peer(service.path, peer.owner, seq=2)
    try:
        new.start()
        assert peer.finish(old) is None and peer.conn.closed
        assert not new.conn.closed and new.mapping.events == 0
        assert bytes(new.finish(new.recv())) == b"A" * PAGE
        new.mapping.events -= 1
    finally:
        new.close()


@pytest.mark.parametrize(
    "where",
    ["before_finish", "after_finish", "reserved", "posted", "d2h", "after_event"],
)
def test_reattach_preserves_original_mapping(service, peer, where):
    m = peer.mapping
    reservation = peer.reserve()
    lease = None
    if where in ("before_finish", "after_finish", "posted"):
        if where == "posted":
            service.block_offset = 0
        assert peer.post_reserved(reservation)
        if where == "posted":
            assert service.started_io.wait(3)
        else:
            reply = peer.recv()
        if where == "after_finish":
            lease = peer.finish(reply)
            assert peer.replace() is None
            assert bytes(lease) == b"A" * PAGE
            m.events = 0
    elif where in ("d2h", "after_event"):
        lease = m.view()
        m.events = 1
        lease[:4] = b"orig"
        if where == "d2h":
            assert peer.replace() is None and not m.live
            lease[:4] = b"done"
        m.events = 0
    new = peer.replace()
    assert new is not None
    try:
        assert new.ident != peer.ident
        if where == "before_finish":
            assert peer.finish(reply) is None
        elif where == "posted":
            assert service.pm.io_ref_count == 1
            service.resume_io.set()
            service.block_offset = None
            new.start(slots=(1,), offsets=(PAGE,))
            assert bytes(new.finish(new.recv())) == b"B" * PAGE
            new.mapping.events -= 1
        assert peer.post_reserved(reservation, "write") is None
        assert new.mapping.view()[0] == 0 and not new.pending
        del lease
        m.recheck()
        assert m.closed.wait(3) and m.count == 1
    finally:
        new.close()


@pytest.mark.parametrize("kind", ["lease", "write_handle", "derived", "cycle"])
def test_backing_lifetime_actual_views_and_gc(service, peer, kind):
    if kind in ("lease", "write_handle"):
        torch = pytest.importorskip("torch")
    m = peer.mapping
    # The calibration probe owns exactly one backing reference.
    local = m.backing
    assert m.refs() == BASELINE + 1
    del local
    if kind == "lease":
        peer.start()
        view = peer.finish(peer.recv())
    else:
        view = m.view()
    if kind in ("lease", "write_handle"):
        consumer = torch.frombuffer(view, dtype=torch.uint8)
    elif kind == "derived":
        consumer = view[1:]
    else:
        consumer = [view]
        consumer.append(consumer)
    del view
    m.retire()
    m.events = 0
    assert not m.recheck().result(3)
    del consumer
    gc.collect()
    assert m.recheck().result(3) and m.closed.wait(3) and m.count == 1


def test_overlapping_close_progress_and_blocked_closer(service, peer):
    m = peer.mapping
    m.retire()
    entered, resume = threading.Event(), threading.Event()

    def blocked(mapping, addr):
        entered.set()
        assert resume.wait(3)
        mapping.unmap(addr)

    assert m.recheck(blocked).result(3) and entered.wait(3)
    try:
        peer.close()
        assert not m.recheck().result(3)
        new = Peer(service.path, peer.owner, seq=2, mapped={peer.ident: STAGING})
        try:
            new.start()
            assert bytes(new.finish(new.recv())) == b"A" * PAGE
            new.mapping.events -= 1
        finally:
            new.close()
        assert m.count == 0
    finally:
        resume.set()
        assert m.closed.wait(3)
    assert m.count == 1


def test_eight_shares_reattach(service):
    peers = []
    try:
        peers.extend(Peer(service.path) for _ in range(8))
        old = peers[0]
        old.start()
        lease = old.finish(old.recv())
        old.mapping.retire()
        with pytest.raises(StagingBusyError):
            Peer(service.path, old.owner, 2, {old.ident: STAGING})
        assert old.mapping.events == 1 and service.ledger.used == 8 * STAGING
        del lease
        old.mapping.events = 0
        old.close()
        assert old.mapping.closed.wait(3)
        peers[0] = Peer(service.path, old.owner, 3)
        assert service.ledger.used == 8 * STAGING
        for p in peers:
            p.start()
            assert p.finish(p.recv())[0] == 65
            p.mapping.events -= 1
    finally:
        for p in peers:
            p.close()


def test_fork_then_fresh_attach(service):
    script = Path(__file__).with_name("ssd_harness.py")
    result = subprocess.run(
        [sys.executable, str(script), service.path], timeout=15, check=False
    )
    assert result.returncode == 0


@pytest.mark.parametrize("skip", [False, True], ids=["drain", "skip_drain"])
def test_old_syscall_cannot_overwrite_new_run(
    service, peer, tmp_path, monkeypatch, skip
):
    from maru_storage_service.drivers import ssd
    from maru_storage_service.ownership import NodeOwnership

    # Only file metadata is simulated; the fence, queues, socket and mappings are real.
    monkeypatch.setattr(ssd, "_open", lambda *_: service.ops.file)
    monkeypatch.setattr(
        ssd,
        "_advance",
        lambda f: replace(
            f, info=replace(f.info, pool_generation=f.info.pool_generation + 1)
        ),
    )
    ownership = NodeOwnership(str(tmp_path), "node")
    node_file = ssd.SsdFile(ownership)

    def open_run(drain):
        return node_file.start_run(str(tmp_path), "n", 16 * PAGE, PAGE, drain)

    # Bind the test file identity to the identical node configuration of both runs.
    from dataclasses import replace

    service.ops.file = replace(
        service.ops.file, info=replace(service.info, path=str(tmp_path / "pool.data"))
    )
    assert open_run(service.drain)
    new = Service(Path(service.path).with_name("r2"), epoch=2)
    new.claim()
    new.start()
    new.disk = service.disk
    # Dispatch each callback to its own run, even though the offset is reused.
    old_io = service.ops._io

    def gated(staging, item, write, deadline):
        if write:
            service.started_io.set()
            assert service.resume_io.wait(4)
        old_io(staging, item, write, deadline)

    monkeypatch.setattr(service.ops, "_io", gated)
    replacement = None
    try:
        old = service.pm.credit(peer.owner, PAGE)[0]
        service.writes[peer.owner] = [old]
        peer.mapping.view()[:] = b"O" * PAGE
        peer.start("write")
        assert service.started_io.wait(3)
        service.ops.stop()
        if skip:
            monkeypatch.setattr(ssd.SsdDrain, "drained", property(lambda self: True))
        borrowed = open_run(new.drain)
        if borrowed:
            replacement = Peer(new.path)
            target = new.pm.credit(replacement.owner, PAGE)[0]
            assert borrowed.info.pool_generation == 2
            assert old.offset == target.offset and old.generation != target.generation
            new.writes[replacement.owner] = [target]
            replacement.mapping.view()[:] = b"N" * PAGE
            replacement.start("write")
            assert replacement.recv()[1]["items"] == ["ADDED"]
            assert new.disk[target.offset] == b"N" * PAGE
        else:
            assert not skip
        service.resume_io.set()
        assert peer.recv()[1]["items"] == ["ADDED"]
        corrupted = borrowed is not None and new.disk[old.offset] != b"N" * PAGE
        assert corrupted is skip
    finally:
        service.resume_io.set()
        if replacement:
            replacement.close()
        new.shutdown()
        ownership.close()


def test_cuda_stop_returns_nothing(service, peer):
    peer.start()
    reply = peer.recv()
    peer.stopped = True
    assert peer.finish(reply) is None and peer.reserve() is None
    assert peer.replace() is None
    peer.close()
    assert peer.mapping.count == 0 and peer.mapping.events == 0
    # The harness now simulates process exit.
    peer.stopped = False
    peer.close()


def test_commit_unknown_discards_frame_and_holds_pending(service, peer):
    credit = service.pm.credit(peer.owner, PAGE)[0]
    service.writes[peer.owner] = [credit]
    service.unknown = True
    peer.start("write")
    assert peer.recv() is None
    assert service.pm.bytes_in(PageState.PENDING) == PAGE
    assert (
        service.final_count == 0 and not service.pm.credit_return(peer.owner, credit)[0]
    )


def test_busy_gate_does_not_wait(peer):
    from concurrent.futures import ThreadPoolExecutor

    reservation = peer.reserve()
    peer.start()
    reply = peer.recv()
    with ThreadPoolExecutor(1) as engine, peer.mapping.gate:
        assert engine.submit(peer.reserve).result(2) is None
        assert engine.submit(peer.post_reserved, reservation).result(2) is None
        assert engine.submit(peer.finish, reply).result(2) is None
    assert peer.mapping.events == 0
