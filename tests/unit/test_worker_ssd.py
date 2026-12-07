# SPDX-License-Identifier: Apache-2.0
"""Exercise worker staging through an attached client and real Catalog RPCs."""

import gc
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from unittest.mock import Mock

import pytest

from maru_common.config import MaruConfig
from maru_common.node_protocol import (
    NodeMessageType,
    SsdWriteResponse,
    StageEnd,
    StageItem,
    StageRequest,
    StageResponse,
)
from maru_common.protocol import LookupAndPinResponse, MessageType, WorkerOpenResponse
from maru_common.storage_types import (
    ItemOutcome,
    ItemResult,
    Key,
    Status,
    StorageUnavailableError,
)
from maru_handler.client.maru_client import CreditUnavailableError, MaruClient
from maru_handler.handler import MaruHandler
from maru_storage_service.config import parse_node_config
from maru_storage_service.gpu import ssd_ops
from maru_storage_service.page_table import PageState
from tests.unit import ms_node_helpers
from tests.unit.ms_node_helpers import MetadataServer, start_node, wait_until
from tests.unit.ssd_harness import PAGE
from tests.unit.test_ms_region_extension import extension_env as extension_env
from tests.unit.test_ms_remote_hints import world as world
from tests.unit.test_ms_ssd_components import pool_file as pool_file


class Attached:
    def __init__(self, config, node, handler):
        self.config, self.node, self.handler = config, node, handler
        self.client = handler._cpu
        self.reader = self.client._ssd
        self.conn = self.reader.conn
        self.endpoint = node.manager.workers.endpoint(self.client.identity.incarnation)

    def store(self, key="k", value=b"hello"):
        wait_until(lambda: self.client.credits.unused_bytes >= PAGE)
        handle = self.client.alloc(len(value))
        handle.buf[: len(value)] = value
        assert self.client.batch_store([key], [handle]) == [True]
        return handle.location

    def read(self, **kwargs):
        return self.client.start_retrieve(["k"], **kwargs)

    def break_connection(self):
        self.endpoint.close()
        wait_until(lambda: self.reader.closed)


@pytest.fixture
def attached(pool_file, request):
    _, root, _, _ = pool_file
    with ExitStack() as stack:
        catalog = MetadataServer()
        stack.callback(catalog.close)
        config = parse_node_config(
            {
                "node_id": "node",
                "page_size": PAGE,
                "socket": str(root / "sock"),
                "state_dir": str(root),
                "server": catalog.address,
                "tiers": [
                    {
                        "store": "ssd",
                        "size": 32 * PAGE,
                        "path": str(root),
                        "io_threads": 2,
                        "staging_size": 4 * PAGE,
                        "staging_max_bytes": 4 * PAGE,
                        **getattr(request, "param", {}),
                    }
                ],
            }
        )
        node = start_node(config)
        stack.callback(node.stop)
        handler = MaruHandler(
            MaruConfig(
                maru_node=config.socket,
                engine_id="worker",
                cache_namespace="ns",
                chunk_size_bytes=PAGE,
                auto_connect=False,
            )
        )
        handler._cpu.reconnect_s = 0.05
        handler.connect()
        stack.callback(handler.close)
        yield Attached(config, node, handler)


def pause_call(monkeypatch, obj, name):
    entered, resume = threading.Event(), threading.Event()
    original = getattr(obj, name)

    def paused(*args, **kwargs):
        entered.set()
        assert resume.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(obj, name, paused)
    return entered, resume


@pytest.mark.parametrize(
    "attached",
    [
        {
            "size": 512 * PAGE,
            "staging_size": 64 * PAGE,
            "staging_max_bytes": 64 * PAGE,
            "io_threads": 8,
        }
    ],
    indirect=True,
)
def test_idle_bulk_store_and_load_split_at_attach_limit(attached, monkeypatch):
    a = attached
    assert a.reader.desc.max_frame_items == 32
    keys = [f"bulk-{i}" for i in range(33)]
    wait_until(lambda: a.client.credits.unused_bytes >= len(keys) * PAGE)
    handles = [a.client.alloc(1) for _ in keys]
    for i, handle in enumerate(handles):
        handle.buf[0] = i
    post = Mock(wraps=a.reader.transport.post)
    monkeypatch.setattr(a.reader.transport, "post", post)
    assert all(a.client.batch_store(keys, handles))
    assert [len(c.args[0]) for c in post.call_args_list] == [32, 1]
    for offthread in (False, True):
        post.reset_mock()
        before = time.monotonic()
        pending = a.client.start_retrieve(keys, offthread=offthread)
        requests = list(pending._chunks[0].remote.values())
        reads = pending.result()
        try:
            assert [bytes(r.view) for r in reads] == [bytes([i]) for i in range(33)]
        finally:
            a.client.release_retrieved(reads)
        first, second = post.call_args_list
        assert [len(first.args[0]), len(second.args[0])] == [32, 1]
        d1, d2 = requests[0].deadline, requests[-1].deadline
        assert before + a.reader.desc.timeout_s <= d1 < d2
        assert all(r.deadline == d1 for r in requests[:-1])
        assert d2 <= time.monotonic() + a.reader.desc.timeout_s


@pytest.mark.parametrize("ratio, reads, writes", [(0.9, 0, 1), (0.5, 2, 2)])
def test_write_reserve_counts_writers(attached, ratio, reads, writes):
    a = attached
    a.client.config.rdma_load_reserve = ratio
    keys = [f"read-{i}" for i in range(reads)]
    for key in keys:
        a.store(key)
    leases = a.client.batch_retrieve(keys)
    assert all(leases)
    wait_until(lambda: a.client.credits.unused_bytes >= (writes + 1) * PAGE)
    handles = [a.client.alloc(1) for _ in range(writes)]
    try:
        with pytest.raises(CreditUnavailableError, match="no SSD staging page"):
            a.client.alloc(1)
    finally:
        for handle in handles:
            a.client.free(handle)
        a.client.release_retrieved(leases)
    assert a.reader.capacity() == 4


@pytest.mark.parametrize(
    "attached", [{"instance_inflight_max_bytes": PAGE}], indirect=True
)
def test_split_frames_do_not_retry_busy_items(attached, monkeypatch):
    a = attached
    keys = ["k", "second"]
    for key in keys:
        a.store(key)
    assert a.reader.desc.max_frame_items == 1
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    held = a.read(offthread=True)
    try:
        assert entered.wait(2)
        post = Mock(wraps=a.reader.transport.post)
        monkeypatch.setattr(a.reader.transport, "post", post)
        assert a.client.batch_retrieve(keys) == [None, None]
        assert [len(c.args[0]) for c in post.call_args_list] == [1, 1]
        assert a.node.pools.io_ref_count == 1 and not held.done()
    finally:
        resume.set()
    (lease,) = held.result()
    lease.release()


@pytest.mark.parametrize("attached", [{"io_inflight_max_bytes": PAGE}], indirect=True)
def test_split_store_owns_keys_and_handles_until_answer(attached, monkeypatch):
    a = attached
    assert a.reader.desc.max_frame_items == 1
    wait_until(lambda: a.client.credits.unused_bytes >= 3 * PAGE)
    handles = [a.client.alloc(1) for _ in range(3)]
    busy = handles.pop()
    keys = ["first", "second"]
    for i, handle in enumerate(handles):
        handle.buf[0] = i
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.client.store_async(keys, handles)
    try:
        assert entered.wait(2)
        keys.clear()
        handles.clear()
        assert a.client.store_async(["busy"], [busy]).result(1) == [False]
    finally:
        resume.set()
    assert pending.result(2) == [True, True]
    leases = a.client.batch_retrieve(["first", "second", "busy"])
    try:
        assert [bytes(r.view) if r else None for r in leases] == [
            b"\x00",
            b"\x01",
            None,
        ]
    finally:
        a.client.release_retrieved(leases)


@pytest.mark.parametrize(
    "attached", [{"instance_inflight_max_bytes": PAGE}], indirect=True
)
def test_close_returns_unsent_write_page_and_credit(attached, monkeypatch):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= 2 * PAGE)
    handles = [a.client.alloc(1), a.client.alloc(1)]
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    draining, finish_close = pause_call(monkeypatch, a.conn, "request")
    request = Mock(wraps=a.conn.request)
    monkeypatch.setattr(a.conn, "request", request)
    pending = a.client.store_async(["first", "unsent"], handles)
    with ThreadPoolExecutor(1) as executor:
        try:
            assert entered.wait(2)
            closed = executor.submit(a.client.close)
            assert draining.wait(3) and a.client._sender_ended
            code, returned, _ = request.call_args.args
            assert code == NodeMessageType.CREDIT_RETURN
            assert returned.credits.count(handles[1].location) == 1
            assert handles[0].location not in returned.credits
            assert a.reader._writing == {handles[0].ssd_page}
            resume.set()
            assert pending.result(2) == [True, False]
        finally:
            resume.set()
            finish_close.set()
        closed.result(3)
    assert not a.reader._writing and a.reader.unmapped.wait(2)


@pytest.mark.parametrize(
    "attached", [{"instance_inflight_max_bytes": PAGE}], indirect=True
)
def test_cuda_stop_keeps_unsent_write_page_and_credit(attached, monkeypatch):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= 2 * PAGE)
    handles = [a.client.alloc(1), a.client.alloc(1)]
    put = Mock(wraps=a.client.credits.put)
    monkeypatch.setattr(a.client.credits, "put", put)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.client.store_async(["first", "unsent"], handles)
    try:
        assert entered.wait(2)
        a.client.stop()
        a.client.close()
        assert pending.result(2) == [False, False]
        assert a.reader._writing == {h.ssd_page for h in handles}
        assert handles[1] in a.client._handles
        assert all(
            handles[1].location not in call.args[0] for call in put.call_args_list
        )
    finally:
        resume.set()


@pytest.mark.parametrize(
    "attached",
    [{"instance_inflight_max_bytes": PAGE, "io_inflight_max_bytes": PAGE}],
    indirect=True,
)
@pytest.mark.parametrize("write", [False, True])
def test_next_frame_admitted_while_reply_callback_returns(attached, monkeypatch, write):
    a = attached
    keys = ["first", "second"]
    if write:
        wait_until(lambda: a.client.credits.unused_bytes >= 2 * PAGE)
        handles = [a.client.alloc(1), a.client.alloc(1)]
    else:
        for key in keys:
            a.store(key, key.encode())
    ops = a.node.local.ssd.ops
    submit = ops.submit
    statuses = []
    second = threading.Event()

    def admitted(*args, **kwargs):
        status = submit(*args, **kwargs)
        statuses.append(status)
        if len(statuses) == 2:
            second.set()
        return status

    monkeypatch.setattr(ops, "submit", admitted)
    post = a.endpoint.post_response
    first_posted, resume = threading.Event(), threading.Event()

    def answer(header, reply):
        first = (
            isinstance(reply, SsdWriteResponse if write else StageResponse)
            and not first_posted.is_set()
        )
        post(header, reply)
        if first:
            first_posted.set()
            assert resume.wait(5)

    monkeypatch.setattr(a.endpoint, "post_response", answer)
    pending = (
        a.client.store_async(keys, handles)
        if write
        else a.client.start_retrieve(keys, offthread=True)
    )
    try:
        assert first_posted.wait(2) and second.wait(2)
        assert statuses == ["OK", "OK"]
    finally:
        resume.set()
    if write:
        assert pending.result(3) == [True, True]
    else:
        reads = pending.result()
        try:
            assert [bytes(r.view) if r else None for r in reads] == [
                k.encode() for k in keys
            ]
        finally:
            a.client.release_retrieved(reads)


@pytest.mark.parametrize(
    "attached", [{"instance_inflight_max_bytes": PAGE}], indirect=True
)
def test_cancel_between_ssd_read_frames(attached, monkeypatch):
    a = attached
    keys = ["one", "two", "three"]
    for key in keys:
        a.store(key)
    assert a.reader.desc.max_frame_items == 1
    post = Mock(wraps=a.reader.transport.post)
    monkeypatch.setattr(a.reader.transport, "post", post)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.client.start_retrieve(keys, offthread=True)
    callbacks_done = threading.Event()
    try:
        assert entered.wait(2) and a.reader.capacity() == 1
        first = pending._chunks[0].remote[0].flight
        first.pending.answer.add_done_callback(lambda _: callbacks_done.set())
        pending.cancel()
        assert a.reader.capacity() == 3 and first.slot not in a.reader._free
        assert a.node.pools.io_ref_count == 1
    finally:
        resume.set()
    assert callbacks_done.wait(2)
    wait_until(lambda: first not in a.reader._flights)
    assert post.call_count == 1
    assert sorted(a.reader._free) == list(range(4))


@pytest.mark.parametrize("cause", ["send_lock", "zero"])
def test_sync_unsent_releases_page_without_progress(attached, monkeypatch, cause):
    from maru_handler.client import storage_conn

    a = attached
    a.store()
    monkeypatch.setattr(a.reader, "progress", lambda: False)
    with ExitStack() as stack:
        if cause == "send_lock":
            stack.enter_context(a.conn._send_lock)
        else:
            monkeypatch.setattr(storage_conn, "send_frame_nowait", lambda *args: 0)
        pending = a.read()
        assert pending._chunks[0].remote[0].ready.is_set()
        assert a.reader.capacity() == 4
        assert pending.result() == [None]
    assert not a.conn.closed


@pytest.mark.parametrize("unknown", [False, True])
def test_write_return_preserves_ref_while_gate_busy(attached, unknown):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(1)
    page = handle.ssd_page
    with ThreadPoolExecutor(1) as executor:
        with a.reader.gate:
            if unknown:

                def release():
                    with a.client._lock:
                        a.client._finish_handle(handle, "unknown")
            else:

                def release():
                    a.client.free(handle)

            executor.submit(release).result(1)
            assert page in a.reader._writing and page.view is not None
            assert page.slot not in a.reader._free
    wait_until(lambda: page not in a.reader._writing)
    assert page.view is None
    assert (page.slot in a.reader._free) == (not unknown)


@pytest.mark.parametrize("attached", [{"timeout_s": 0.15}], indirect=True)
@pytest.mark.parametrize("offthread", [False, True])
def test_late_read_holds_page_until_physical_end(attached, monkeypatch, offthread):
    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    begin = time.monotonic()
    pending = a.read(offthread=offthread)
    try:
        assert entered.wait(2)
        assert pending.result() == [None]
        assert a.reader.desc.timeout_s <= time.monotonic() - begin < 1
        assert pending.misses == {"reader:timeout": 1}
        assert a.reader.capacity() == 3
        assert a.node.pools.io_ref_count == 1
    finally:
        resume.set()
    wait_until(lambda: a.reader.capacity() == 4)
    assert not a.reader._joining


def test_read_error_ends_page_and_preserves_source(attached, monkeypatch):
    a = attached
    a.store()
    monkeypatch.setattr(ssd_ops, "transfer", Mock(side_effect=OSError("read failed")))
    assert a.read().result() == [None]
    assert a.reader.capacity() == 4
    assert a.node.pools.bytes_in(PageState.READY) == PAGE


@pytest.mark.parametrize(
    "change", ["op", "origin", "run", "seq", "count", "contradiction", "unknown_header"]
)
def test_invalid_answer_retires_only_original(attached, monkeypatch, change):
    a = attached
    a.store()
    post = a.endpoint.post_response

    def corrupt(header, reply):
        if isinstance(reply, StageResponse):
            if change == "contradiction":
                reply.status = Status.BUSY
            elif change == "count":
                reply.items.clear()
            elif change == "unknown_header":
                header = replace(header, sequence=header.sequence + 10000)
            else:
                fields = {
                    "op": {"staging_id": "other"},
                    "run": {"run": "old"},
                    "origin": {"origin": "foreign"},
                    "seq": {"seq": reply.op.seq + 1},
                }
                reply.op = replace(reply.op, **fields[change])
        post(header, reply)

    monkeypatch.setattr(a.endpoint, "post_response", corrupt)
    assert a.read().result() == [None]
    assert a.conn.closed
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    (lease,) = a.read().result()
    assert bytes(lease.view) == b"hello"
    lease.release()


@pytest.mark.parametrize("kind", ["lookup", "probe", "run", "epoch", "closed"])
def test_observed_refusal_prevents_unconfirmed_hit(attached, monkeypatch, kind):
    a = attached
    a.store()
    server = a.client.server_conn
    request = a.read()
    wait_until(request.done)
    original_epoch = server.server_epoch
    if kind == "closed":
        a.conn._disconnect()
    else:
        epoch = server.server_epoch if kind != "epoch" else "new-catalog"
        reply = (
            LookupAndPinResponse(status=Status.EPOCH)
            if kind in ("lookup", "probe")
            else WorkerOpenResponse(status=Status.EPOCH, server_epoch=epoch)
        )
        with monkeypatch.context() as m:
            m.setattr(server._rpc, "call", lambda *args, **kwargs: reply)
            if kind == "lookup":
                assert server.lookup_and_pin([Key("ns", "z")]) is None
            elif kind == "probe":
                assert server.probe([Key("ns", "z")]) is None
            else:
                with pytest.raises(StorageUnavailableError):
                    server.open()
    if kind == "epoch":
        assert original_epoch in a.client._ended_epochs
    assert request.result() == [None]


def test_join_only_within_lookup_session(attached, monkeypatch):
    a = attached
    a.store()
    server = a.client.server_conn
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")

    def read():
        return a.read(offthread=True)

    try:
        first = read()
        assert entered.wait(2)
        joined = read()
        assert (
            joined._chunks[0].remote[0].deadline == first._chunks[0].remote[0].deadline
        )
        server.open()
        second = read()
        assert len(a.reader._flights) == 2
        server.suspect_sessions.add(server.session)
        resume.set()
        for pending in (first, joined):
            (lease,) = pending.result()
            assert bytes(lease.view) == b"hello"
            lease.release()
        assert second.result() == [None]
        assert not a.reader._joining
    finally:
        resume.set()


@pytest.mark.parametrize("gate", ["reserve", "post", "finish"])
def test_sync_gate_never_waits(attached, monkeypatch, gate):
    a = attached
    a.store()
    reader = a.reader

    def busy(fn):
        def call(*args, **kwargs):
            with reader.gate:
                return fn(*args, **kwargs)

        return call

    name = {"reserve": "start", "post": "post_reads", "finish": "finish"}[gate]
    monkeypatch.setattr(reader, name, busy(getattr(reader, name)))
    start = time.monotonic()
    assert a.read().result() == [None]
    assert time.monotonic() - start < 0.2


@pytest.mark.parametrize("short", [0, 5])
def test_sync_unsent_or_partial_frame(attached, monkeypatch, short):
    a = attached
    a.store()
    from maru_handler.client import storage_conn

    def send(sock, data):
        if short:
            sock.sendall(data[:short])
        return short

    monkeypatch.setattr(storage_conn, "send_frame_nowait", send)
    assert a.read().result() == [None]
    assert a.conn.closed == bool(short)
    if not short:
        assert a.reader.capacity() == 4


def test_sync_does_not_join_or_wait_behind_sender(attached, monkeypatch):
    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, a.reader.transport, "_send")
    with a.conn._send_lock:  # the read goes to the sender
        first = a.read(offthread=True)
    try:
        assert entered.wait(2)
        assert a.read().result() == [None]
        assert not first.done()
    finally:
        resume.set()
    (lease,) = first.result()
    lease.release()


@pytest.mark.parametrize("attached", [{"timeout_s": 0.15}], indirect=True)
def test_stage_budget_starts_after_loader_and_lookup(attached, monkeypatch):
    a = attached
    a.store()
    a.store("prior")
    server = a.client.server_conn
    monkeypatch.setattr(server, "_lookup_timeout_s", 1)
    rpc = server._rpc.call
    budgets = []

    def lookup(code, request, **kwargs):
        if code == MessageType.LOOKUP_AND_PIN and request.items == [Key("ns", "k")]:
            budgets.append(kwargs["timeout_s"])
            time.sleep(a.reader.desc.timeout_s * 1.2)
        return rpc(code, request, **kwargs)

    monkeypatch.setattr(server._rpc, "call", lookup)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    with ThreadPoolExecutor(1) as loader:
        try:
            prior = loader.submit(a.handler.batch_retrieve, ["prior"], offthread=True)
            assert entered.wait(1)
            queued = loader.submit(a.handler.batch_retrieve, ["k"], offthread=True)
            assert prior.result(1) == [None]
        finally:
            resume.set()
        (lease,) = queued.result(1)
    assert budgets == [server._lookup_timeout_s]
    assert bytes(lease.view) == b"hello"
    lease.release()


def test_sync_waits_only_for_its_own_stage(attached, monkeypatch):
    a = attached
    a.store()
    post = a.endpoint.post_response
    replies = []
    first, second = threading.Event(), threading.Event()

    def hold_stage(header, reply):
        if isinstance(reply, StageResponse):
            replies.append((header, reply))
            (first if len(replies) == 1 else second).set()
        else:
            post(header, reply)

    monkeypatch.setattr(a.endpoint, "post_response", hold_stage)
    other = a.read(offthread=True)
    assert first.wait(1)
    with ThreadPoolExecutor(1) as loader:
        own = loader.submit(a.handler.batch_retrieve, ["k"], offthread=False)
        try:
            assert second.wait(1)
            assert not own.done()
            post(*replies[1])
            (lease,) = own.result(1)
            assert bytes(lease.view) == b"hello"
            lease.release()
            assert not other.done()
        finally:
            post(*replies[0])
    (lease,) = other.result()
    lease.release()


@pytest.mark.parametrize(
    "attached",
    [{"instance_inflight_max_bytes": PAGE, "timeout_s": 0.15}],
    indirect=True,
)
@pytest.mark.parametrize("offthread", [False, True])
def test_split_unanswered_stage_expires_unsent_frames(attached, monkeypatch, offthread):
    a = attached
    keys = ["one", "two", "three"]
    for key in keys:
        a.store(key)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    post = Mock(wraps=a.reader.transport.post)
    monkeypatch.setattr(a.reader.transport, "post", post)
    try:
        pending = a.client.start_retrieve(keys, offthread=offthread)
        assert entered.wait(1)
        wait_until(pending._chunks[0].remote[0].done)
        assert pending.done()
        assert pending.result() == [None] * len(keys)
        assert pending.misses == {"reader:timeout": len(keys)}
        assert a.reader.capacity() == 3
    finally:
        resume.set()
    wait_until(lambda: a.reader.capacity() == 4)
    assert post.call_count == 1


@pytest.mark.parametrize("attached", [{"timeout_s": 0.05}], indirect=True)
def test_expired_at_send_skips_stage(attached, monkeypatch):
    a = attached
    a.store()
    send = Mock(wraps=a.reader.conn._serializer.encode)
    monkeypatch.setattr(a.conn._serializer, "encode", send)
    with a.conn._send_lock:
        assert a.read(offthread=True).result() == [None]
    wait_until(lambda: a.reader.capacity() == 4)
    assert not any(c.args[0] == NodeMessageType.STAGE for c in send.call_args_list)


@pytest.mark.parametrize("consumer", ["lease", "handle", "slice", "cycle"])
def test_external_export_holds_mapping_and_budget(attached, consumer):
    torch = pytest.importorskip("torch")
    a = attached
    a.store()
    if consumer == "handle":
        handle = a.client.alloc(5)
        handle.buf[:5] = b"hello"
        view = handle.buf
        tensor = torch.frombuffer(view, dtype=torch.uint8)
        a.client.free(handle)
    else:
        (lease,) = a.read().result()
        view = lease.view
        tensor = torch.frombuffer(
            view[1:] if consumer == "slice" else view, dtype=torch.uint8
        )
        lease.release()
    del view
    a.break_connection()
    # Re-ATTACH reports the old export and cannot obtain a second share.
    wait_until(lambda: a.client._report_seq > 1)
    assert not a.reader.unmapped.is_set()
    assert a.node.staging_ledger.used == 4 * PAGE
    assert tensor[0].item() == ord("e" if consumer == "slice" else "h")
    if consumer == "cycle":
        cycle = [tensor]
        cycle.append(cycle)
        del cycle
    del tensor
    gc.collect()
    assert a.reader.unmapped.wait(2)
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    assert a.reader.desc.staging_id != a.client._ssd.desc.staging_id


def test_handle_cannot_publish_on_new_mapping(attached):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    h = a.client.alloc(3)
    h.buf[:3] = b"old"
    a.break_connection()
    with pytest.raises(StorageUnavailableError, match="active copies"):
        a.client._attach_request()
    assert a.client.batch_store(["old"], [h]) == [False]
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    assert a.client.batch_exists(["old"]) == [False]
    assert a.node.staging_ledger.used == 4 * PAGE


def test_closer_runs_once_and_does_not_block_new_reads(attached, monkeypatch):
    a = attached
    a.store()
    reader = a.reader
    # A spare share allows a new mapping while the old closer is paused.
    a.node.local.ssd.config = replace(
        a.config.top, options={**a.config.top.options, "staging_max_bytes": 8 * PAGE}
    )
    entered, resume = pause_call(monkeypatch, reader.staging, "unmap")
    threads = []
    unmap = reader.staging.unmap

    def close(addr):
        threads.append(threading.current_thread().name)
        unmap(addr)

    monkeypatch.setattr(reader.staging, "unmap", close)
    try:
        a.break_connection()
        assert entered.wait(2)
        assert not reader.staging.address
        reader.retire()
        wait_until(lambda: a.client.storage_connected and a.client._ssd is not reader)
        (lease,) = a.read().result()
        assert bytes(lease.view) == b"hello"
        lease.release()
    finally:
        resume.set()
    assert reader.unmapped.wait(2)
    assert threads == ["ssd-closer"]


def test_full_slot_padding_and_write_answer_ownership(attached, monkeypatch):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    h = a.client.alloc(3)
    assert len(h.buf) == 3
    slot = h.ssd_page.view
    slot[:] = b"x" * PAGE
    h.buf[:] = b"abc"
    entered, resume = pause_call(monkeypatch, a.node.store, "commit_written")
    try:
        future = a.client.store_async(["pad"], [h])
        assert entered.wait(2)
        assert not future.done() and a.reader.capacity() == 3
        align = a.reader.desc.offset_align
        assert bytes(slot[: align + 1]) == b"abc" + bytes(align - 3) + b"x"
        assert a.node.pools.bytes_in(PageState.PENDING) == PAGE
        assert a.client.batch_exists(["pad"]) == [False]
    finally:
        resume.set()
    assert future.result(2) == [True]
    assert a.reader.capacity() == 4


def test_credit_consumption_is_once(attached, monkeypatch):
    a = attached
    a.client.credits.take_all()
    take = Mock(return_value=None)
    monkeypatch.setattr(a.client.credits, "take", take)
    with pytest.raises(CreditUnavailableError):
        a.client.alloc(1, wait_s=5)
    take.assert_called_once_with()


@pytest.mark.parametrize(
    "bad",
    [
        "run",
        "origin",
        "staging",
        "seq",
        "offset",
        "duplicate",
        "budget",
        "decode",
        "items",
    ],
)
def test_protocol_error_closes_without_answer(attached, bad):
    a = attached
    loc = a.store()
    from maru_common.node_protocol import SsdOp

    op = SsdOp(
        a.reader.run,
        a.reader.origin,
        a.reader.desc.staging_id,
        a.reader.transport.seq + 1,
    )
    if bad in ("run", "origin", "staging", "seq"):
        op = replace(
            op,
            **{{"staging": "staging_id"}.get(bad, bad): 0 if bad == "seq" else "wrong"},
        )
    item = StageItem(Key("ns", "k"), loc, "pin", 1 if bad == "offset" else 0)
    items = [] if bad == "items" else [item, item] if bad == "duplicate" else [item]
    request = StageRequest(op, items, 0 if bad == "budget" else 10)
    if bad == "decode":
        request = {"op": {}}
    with pytest.raises(StorageUnavailableError):
        a.conn.request(NodeMessageType.STAGE, request, 1)
    assert a.conn.closed


def test_cancel_only_unissued_batch(attached, monkeypatch):
    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, a.reader.transport, "_send")
    try:
        with a.conn._send_lock:  # the read goes to the sender
            first = a.read(offthread=True)
        assert entered.wait(2)
        # A new token makes the second lookup reserve a separate page.
        a.client.server_conn.open()
        second = a.read(offthread=True)
        assert a.reader.capacity() == 2 and len(a.reader.transport.reads) == 1
        second.cancel()
        assert not a.reader.transport.reads and a.reader.capacity() == 3
    finally:
        resume.set()
    (lease,) = first.result()
    lease.release()


@pytest.mark.parametrize("unknown", [True, False])
def test_commit_fence_and_no_unknown_answer(attached, monkeypatch, unknown):
    from maru_storage_service.ports import ReplyError

    a = attached
    store = a.node.store
    commit = store.metadata.commit
    sent, resume = threading.Event(), threading.Event()

    def interrupted(items):
        reply = commit(items)
        sent.set()
        assert resume.wait(5)
        if unknown:
            raise ReplyError("lost COMMIT answer")
        return reply

    monkeypatch.setattr(store.metadata, "commit", interrupted)
    monkeypatch.setattr(store, "_on_end", lambda reason: None)
    post = Mock(wraps=a.endpoint.post_response)
    monkeypatch.setattr(a.endpoint, "post_response", post)
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(3)
    handle.buf[:3] = b"new"
    try:
        result = a.client.store_async(["new"], [handle])
        assert sent.wait(2)
        assert not result.done()
        assert a.node.pools.bytes_in(PageState.PENDING) == PAGE
        if not unknown:
            with store._cv:
                store._stopping = True
    finally:
        resume.set()
    assert result.result(2) == [False]
    assert not any(
        call.args[0].msg_type == NodeMessageType.SSD_WRITE
        for call in post.call_args_list
    )
    assert a.node.pools.bytes_in(PageState.PENDING) == PAGE
    assert a.conn.closed


@pytest.mark.parametrize("after_publish", [False, True])
def test_admission_exception_sends_no_answer(attached, monkeypatch, after_publish):
    a = attached
    a.store()
    executor = a.node.tier("ssd").executor
    submit = executor.submit_batch
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")

    def broken(*args, **kwargs):
        if after_publish:
            assert submit(*args, **kwargs)
        raise RuntimeError("admission failed")

    monkeypatch.setattr(executor, "submit_batch", broken)
    post = Mock(wraps=a.endpoint.post_response)
    monkeypatch.setattr(a.endpoint, "post_response", post)
    try:
        assert a.read().result() == [None]
        wait_until(lambda: a.conn.closed)
        assert not any(
            c.args[0].msg_type == NodeMessageType.STAGE for c in post.call_args_list
        )
        if after_publish:
            assert entered.wait(2)
            assert a.node.pools.io_ref_count == 1
    finally:
        resume.set()
    wait_until(lambda: a.node.pools.io_ref_count == 0)


@pytest.mark.parametrize("where", ["reserve", "answer", "consumer"])
def test_read_reattach_keeps_origin(attached, monkeypatch, where):
    a = attached
    a.store()
    if where == "reserve":
        post = a.reader.post_reads

        def retire_then_post(batch):
            a.reader.retire()
            post(batch)

        monkeypatch.setattr(a.reader, "post_reads", retire_then_post)
    pending = a.read()
    wait_until(pending.done)
    if where == "consumer":
        (old,) = pending.result()
    a.break_connection()
    if where == "consumer":
        assert not a.reader.unmapped.is_set() and a.reader.staging.address
        assert bytes(old.view) == b"hello"
        old.release()
    else:
        assert pending.result() == [None]
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    assert a.client._ssd.desc.staging_id != a.reader.desc.staging_id


def test_two_runs_skip_undrained_file(attached, monkeypatch):
    from maru_storage_service.service import StorageService

    a = attached
    initial = a.node
    a.store()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    initial._owns_ownership = False
    try:
        pending = a.read(offthread=True)
        assert entered.wait(2)
        info = initial.tier("ssd").file.info
        initial.stop()
        assert pending.result() == [None]
        for index in range(3):
            if index == 2:
                resume.set()
                wait_until(lambda: initial.ssd_file._drain.drained)
            run = StorageService(a.config)
            run._ownership = initial._ownership
            run._owns_ownership = False
            run.ssd_file = initial.ssd_file
            run.staging_ledger = initial.staging_ledger
            try:
                run.start()
                file = run.tier("ssd").file
                if index < 2:
                    assert file is None and not run.pool_registrations
                    assert run.ssd_file._file.info == info
                else:
                    assert file.info.pool_generation == info.pool_generation + 1
            finally:
                run.stop()
    finally:
        resume.set()
        initial.ssd_file.close()
        initial.staging_ledger.close()
        initial._ownership.close()


@pytest.mark.parametrize(
    "change", ["generation", "allocation", "length", "key", "namespace"]
)
def test_location_and_range_match(attached, change):
    from maru_common.node_protocol import SsdOp

    a = attached
    credit = a.store()
    loc = replace(credit, length=5)
    bad_loc = replace(
        loc,
        **{
            "generation": {"generation": loc.generation + 1},
            "allocation": {"allocation_id": "stale"},
            "length": {"length": 4},
        }.get(change, {}),
    )
    bad_key = Key(
        "foreign" if change == "namespace" else "ns",
        "wrong" if change == "key" else "k",
    )
    op = SsdOp(
        a.reader.run,
        a.reader.origin,
        a.reader.desc.staging_id,
        a.reader.transport.seq + 1,
    )
    reply = a.conn.request(
        NodeMessageType.STAGE,
        StageRequest(
            op,
            [
                StageItem(Key("ns", "k"), loc, "pin", 0),
                StageItem(bad_key, bad_loc, "pin", PAGE),
            ],
            1000,
        ),
    )
    assert (
        reply.status == Status.REJECTED
        and [i.end for i in reply.items] == [StageEnd.CANCELLED] * 2
    )
    assert a.node.pools.io_ref_count == 0


@pytest.mark.parametrize("before", [True, False])
def test_refusal_and_done_orders(attached, monkeypatch, before):
    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.read(offthread=True)
    try:
        assert entered.wait(2)
        if not before:
            resume.set()
            wait_until(pending.done)
        server = a.client.server_conn
        with monkeypatch.context() as m:
            m.setattr(
                server._rpc,
                "call",
                lambda *args, **kw: LookupAndPinResponse(status=Status.EPOCH),
            )
            assert server.lookup_and_pin([Key("ns", "expired")]) is None
        resume.set()
        assert pending.result() == [None]
        server.open()
        (fresh,) = a.read().result()
        assert bytes(fresh.view) == b"hello"
        fresh.release()
    finally:
        resume.set()


@pytest.mark.parametrize("attached", [{"timeout_s": 0.12}], indirect=True)
def test_answered_after_deadline_never_returns_lease(attached):
    a = attached
    a.store()
    p = a.read(offthread=True)
    limit = p._chunks[0].remote[0].deadline
    wait_until(p.done)
    time.sleep(max(0, limit - time.monotonic()))
    assert p.result() == [None]
    assert not any(f.consumers for f in a.reader._flights)


def test_lookup_refusal_returns_while_reader_gate_is_held(attached, monkeypatch):
    a = attached
    a.store()
    result = a.read(offthread=True)
    wait_until(result.done)
    server = a.client.server_conn
    call = server._rpc.call

    def reject_lookup(code, *args, **kw):
        if code == MessageType.LOOKUP_AND_PIN:
            return LookupAndPinResponse(status=Status.EPOCH)
        return call(code, *args, **kw)

    with monkeypatch.context() as m:
        m.setattr(server._rpc, "call", reject_lookup)
        with ThreadPoolExecutor(1) as executor, a.reader.gate:
            refused = executor.submit(server.lookup_and_pin, [Key("ns", "other")])
            assert refused.result(0.5) is None
    assert result.result() == [None]


def test_async_sender_contention_skips_read(attached):
    a = attached
    a.store()
    with ThreadPoolExecutor(1) as executor, a.reader.transport.cv:
        pending = executor.submit(a.read, offthread=True).result(0.5)
        assert pending.result() == [None]
    assert not a.reader.transport.reads and a.reader.capacity() == 4


def storage_conn_whole_max():
    from maru_handler.client import storage_conn

    return storage_conn.WHOLE_SEND_MAX


def stage_sends(monkeypatch, a, name, skip=0):
    """Record (thread, op seq) of the STAGE frames sent through ``name``;
    the first ``skip`` of them send nothing."""
    from maru_handler.client import storage_conn

    original, sends = getattr(storage_conn, name), []

    def send(sock, frame):
        header, request = a.conn._serializer.decode_request(frame)
        if header.msg_type != NodeMessageType.STAGE:
            return original(sock, frame)
        sends.append((threading.get_ident(), request.op.seq))
        if len(sends) <= skip:
            return 0
        return original(sock, frame)

    monkeypatch.setattr(storage_conn, name, send)
    return sends


def test_idle_async_read_goes_out_on_the_caller(attached, monkeypatch):
    a = attached
    a.store()
    sends = stage_sends(monkeypatch, a, "send_frame_nowait")
    seq = a.reader.transport.seq
    (lease,) = a.read(offthread=True).result()
    assert bytes(lease.view[:5]) == b"hello"
    lease.release()
    assert sends == [(threading.get_ident(), seq + 1)]


@pytest.mark.parametrize("attached", [{"timeout_s": 2}], indirect=True)
@pytest.mark.parametrize("busy", ["lock", "socket", "large"])
def test_busy_async_read_goes_to_the_sender(attached, monkeypatch, busy):
    from maru_handler.client import storage_conn

    a = attached
    a.store()
    source = a.reader.transport
    if busy == "large":
        monkeypatch.setattr(storage_conn, "WHOLE_SEND_MAX", 1)
    inline = stage_sends(monkeypatch, a, "send_frame_nowait", skip=1)
    queued = stage_sends(monkeypatch, a, "send_frame")
    seq = source.seq
    with ExitStack() as held:
        if busy == "lock":
            held.enter_context(a.conn._send_lock)
        pending = a.read(offthread=True)
    (lease,) = pending.result()
    assert bytes(lease.view[:5]) == b"hello"
    lease.release()
    # A busy lock sends nothing inline; a full socket or a frame that could
    # go out in part gives up its sequence.
    assert [s for _, s in inline] == ([seq + 1] if busy == "socket" else [])
    assert queued == [(source.thread.ident, seq + (1 if busy == "lock" else 2))]


def test_busy_inline_read_keeps_its_place(attached, monkeypatch):
    from maru_handler.client import storage_conn

    a = attached
    source = a.reader.transport
    entered, go = threading.Event(), threading.Event()
    order = []

    def full_socket(sock, frame):
        entered.set()
        assert go.wait(5)
        return 0

    monkeypatch.setattr(storage_conn, "send_frame_nowait", full_socket)
    monkeypatch.setattr(source, "_send", lambda task, nowait: order.append(task[2]))
    first = source.post([], read=True)
    with ThreadPoolExecutor(1) as executor:
        inline = executor.submit(source.send_queued)
        assert entered.wait(2)
        second = source.post([], read=True)
        go.set()
        inline.result(2)
    wait_until(lambda: len(order) == 2)
    assert order == [first, second]


def test_inline_send_leaves_reader_gate_free(attached, monkeypatch):
    a = attached
    a.store("k1", b"first")
    a.store("k2", b"second")
    entered = threading.Event()
    original = a.reader.transport._submit

    def submit(task, nowait, inline=False):
        if inline:
            entered.set()
        return original(task, nowait, inline=inline)

    monkeypatch.setattr(a.reader.transport, "_submit", submit)
    with ThreadPoolExecutor(1) as executor:
        with a.conn._lock:  # the inline send waits here, outside the gate
            first = executor.submit(a.client.start_retrieve, ["k1"], offthread=True)
            assert entered.wait(2)
            second = a.client.start_retrieve(["k2"], offthread=True)
        first = first.result(2)
    for pending, value in ((first, b"first"), (second, b"second")):
        (lease,) = pending.result()
        assert bytes(lease.view[: len(value)]) == value
        lease.release()


@pytest.mark.parametrize("attached", [{"timeout_s": 2}], indirect=True)
def test_busy_inline_read_after_close_is_not_requeued(attached, monkeypatch):
    from maru_handler.client import storage_conn

    a = attached
    source = a.reader.transport

    def close_then_busy(sock, frame):
        a.reader.retire()
        wait_until(lambda: not source.thread.is_alive())
        return 0

    monkeypatch.setattr(storage_conn, "send_frame_nowait", close_then_busy)
    future = source.post([], read=True)
    source.send_queued()
    assert future.done() and future.result() is None
    assert not source.reads


@pytest.mark.parametrize(
    "sndbuf, limit", [(8192, 8192 // 2 - 64), (212992, storage_conn_whole_max())]
)
def test_inline_frame_must_fit_one_socket_buffer(sndbuf, limit):
    from maru_handler.client import storage_conn

    sock = Mock()
    sock.getsockopt.return_value = sndbuf
    assert storage_conn._sent_whole_or_not(sock, bytes(limit))
    assert not storage_conn._sent_whole_or_not(sock, bytes(limit + 1))


def test_session_refusal_during_hit_confirmation(attached, monkeypatch):
    from maru_handler.client.staging_reader import StagingReader

    a = attached
    a.store()
    pending = a.read(offthread=True)
    wait_until(pending.done)
    entered, resume = pause_call(monkeypatch, StagingReader, "_confirm_read")
    server = a.client.server_conn
    with ThreadPoolExecutor(1) as executor:
        decided = executor.submit(pending.result)
        try:
            assert entered.wait(1)
            server.suspect_sessions.add(server.session)
            a.reader.invalidate_reads()
        finally:
            resume.set()
        assert decided.result(1) == [None]
    assert not any(f.consumers for f in a.reader._flights)


def test_sender_orders_op_at_send_and_gives_waiting_write_a_turn(attached, monkeypatch):
    from types import SimpleNamespace

    from maru_handler.client import storage_conn, worker_ssd

    a = attached
    source = a.reader.transport
    now = time.monotonic()
    observed = []
    send = storage_conn.send_frame
    stage, write = NodeMessageType.STAGE, NodeMessageType.SSD_WRITE

    def capture(sock, frame):
        header, request = a.conn._serializer.decode_request(frame)
        if header.msg_type not in (stage, write):
            return send(sock, frame)
        assert a.conn._send_lock.locked()
        observed.append(
            (header.msg_type, request.op.seq, getattr(request, "budget_ms", None))
        )

    monkeypatch.setattr(storage_conn, "send_frame", capture)
    monkeypatch.setattr(worker_ssd, "time", SimpleNamespace(monotonic=lambda: now))
    with a.conn._send_lock:
        with source.cv:
            for _ in range(10):
                source.post([], read=True)
            source.post([])
            now += a.reader.desc.timeout_s - 0.0002
        wait_until(lambda: source.sending)
        assert source.seq == 0
    wait_until(lambda: len(observed) == 11)
    assert [code for code, _, _ in observed] == [stage] * 8 + [write, stage, stage]
    assert [seq for _, seq, _ in observed] == list(range(1, 12))
    assert all(ms == 1 for code, _, ms in observed if code == stage)


def test_probe_and_worker_capability_at_full_ledger(attached):
    from maru_common.storage_types import SessionRole
    from maru_handler.client.storage_conn import AttachRefusedError, StorageConn

    a = attached
    req = replace(
        a.client._attach_request(), incarnation="probe", role=SessionRole.PROBE
    )
    for role in (SessionRole.PROBE, SessionRole.WORKER):
        conn = StorageConn(
            a.config.socket, on_notify=lambda *args: None, on_lost=lambda *args: None
        )
        try:
            if role == SessionRole.PROBE:
                info, fds = conn.connect(req, 1)
                assert not fds and info.ssd is None and info.budgets is None
                assert info.transfer_defaults.async_load
            else:
                with pytest.raises(AttachRefusedError, match="ssd_stage_v1"):
                    conn.connect(replace(req, role=role, capabilities=[]), 1)
        finally:
            conn.close()


def test_refusal_of_an_old_run_spares_live_read(attached, monkeypatch):
    a = attached
    a.store()
    server = a.client.server_conn
    pending = a.read(offthread=True)
    with monkeypatch.context() as m:
        m.setattr(server, "node_epoch", "retired")
        m.setattr(server, "_on_attached_run", lambda *args: True)
        m.setattr(server, "on_stale_node", [])
        m.setattr(
            server._rpc,
            "call",
            lambda *args, **kw: WorkerOpenResponse(
                status=Status.EPOCH, server_epoch=server.server_epoch
            ),
        )
        with pytest.raises(StorageUnavailableError):
            server.open()
    a.client._server_epoch_changed("older-catalog", server.server_epoch)
    a.client._server_epoch_changed("older-catalog", server.server_epoch)
    (lease,) = pending.result()
    assert bytes(lease.view) == b"hello"
    lease.release()


def test_old_unpin_never_goes_to_new_epoch(attached, monkeypatch):
    server = attached.client.server_conn
    server._stop.set()
    server._wake.set()
    server._beat.set()
    server._resolver.join(2)
    old = server.server_epoch
    server.unpin(["old-pin"], epoch=old)
    with monkeypatch.context() as m:
        m.setattr(server, "server_epoch", "new")
        rpc = Mock()
        m.setattr(server._rpc, "call", rpc)
        server.unpin(["late"], epoch=old)
        server._flush_unpins()
        rpc.assert_not_called()


@pytest.mark.parametrize("failure", ["start", "bad_hit"])
def test_lookup_cleanup_keeps_pin_epoch(attached, monkeypatch, failure):
    a = attached
    a.store()
    server = a.client.server_conn
    server._stop.set()
    server._wake.set()
    server._beat.set()
    server._resolver.join(2)
    lookup_epoch = server.server_epoch
    rpc = Mock(wraps=server._rpc.call)
    monkeypatch.setattr(server._rpc, "call", rpc)

    if failure == "start":

        def fail(outcome, *args, **kwargs):
            assert outcome.pin_id
            monkeypatch.setattr(server, "server_epoch", "new")
            raise RuntimeError("start failed")

        monkeypatch.setattr(a.reader, "start", fail)
        with pytest.raises(RuntimeError, match="start failed"):
            a.read()
    else:
        monkeypatch.setattr(server, "server_epoch", "new")
        assert (
            a.client._take_outcome(
                server, "k", ItemOutcome(ItemResult.HIT, pin_id="old-pin"), lookup_epoch
            )
            is None
        )
    assert server._flush_unpins()
    assert all(c.args[0] != MessageType.UNPIN for c in rpc.call_args_list)


@pytest.mark.parametrize("failure", ["register", "closed"])
@pytest.mark.parametrize("exported", [True, False])
def test_uninstalled_mapping_keeps_original_error(attached, failure, exported):
    a = attached
    desc = replace(a.reader.desc, staging_id="uninstalled")
    response = replace(a.client.attach_info, ssd=desc)
    mapping = Mock(nbytes=desc.size, count=desc.size // PAGE)
    if exported:
        view = a.reader.staging.view(0)
        mapping.take_address.side_effect = a.reader.staging.take_address
    else:
        mapping.take_address.return_value = 4096
    mapping.unmap.side_effect = RuntimeError("unregister failed")
    conn = Mock(ssd_mapping=mapping, closed=False)
    if failure == "register":
        mapping.cuda_register.side_effect = ValueError("registration failed")
        error, message = ValueError, "registration failed"
    else:
        mapping.cuda_register.side_effect = lambda: setattr(conn, "closed", True)
        error, message = StorageUnavailableError, "closed during attach"
    with pytest.raises(error, match=message):
        a.client._take_attach(conn, response, [], first=False)
    conn.close.assert_called_once()
    mapping.take_address.assert_called_once()
    if exported:
        mapping.unmap.assert_not_called()
        assert len(view) == PAGE
    else:
        mapping.unmap.assert_called_once_with(4096)
    assert a.client._uninstalled_ssd[desc.staging_id] is mapping
    assert any(
        m.staging_id == desc.staging_id and m.size == desc.size
        for m in a.client._attach_request().ssd_mapped
    )


def test_retired_writer_blocks_address_check(attached, monkeypatch):
    from maru_handler.client.worker_ssd import UNMAP_RECHECK_S

    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(1)
    checked = threading.Event()
    wait = a.reader._wake.wait
    rechecks = []

    def observe(timeout):
        if timeout == UNMAP_RECHECK_S:
            rechecks.append(timeout)
            if len(rechecks) >= 2:
                checked.set()
        return wait(timeout)

    take = Mock(wraps=a.reader.staging.take_address)
    monkeypatch.setattr(a.reader.staging, "take_address", take)
    monkeypatch.setattr(a.reader._wake, "wait", observe)
    a.break_connection()
    try:
        assert checked.wait(2)
        take.assert_not_called()
    finally:
        a.client.free(handle)


def test_stage_dispatch_requires_current_worker_endpoint(attached):
    from maru_common.node_protocol import SsdOp

    a = attached
    ops = a.node.local.ssd.ops
    stale = Mock(staging=a.endpoint.staging, worker=a.endpoint.worker)
    loc = replace(a.store(), length=5)
    op = SsdOp(a.reader.run, a.reader.origin, a.reader.desc.staging_id, 2)
    with pytest.raises(ssd_ops.InvalidBatchError, match="no attached SSD worker"):
        ops.dispatch(
            a.node.manager,
            stale,
            None,
            StageRequest(op, [StageItem(Key("ns", "k"), loc, "pin", 0)], 1000),
            write=False,
            timeout=1,
        )
    stale.post_response.assert_not_called()


def test_worker_refuses_foreign_pool_before_post(attached, monkeypatch):
    a = attached
    loc = a.store()
    server = a.client.server_conn
    bad = ItemOutcome(
        ItemResult.HIT, location=replace(loc, pool_id="foreign"), pin_id="foreign-pin"
    )
    monkeypatch.setattr(
        server,
        "lookup_and_pin",
        Mock(return_value=([bad], server.server_epoch, a.reader.run, server.session)),
    )
    monkeypatch.setattr(server, "unpin", Mock())
    post = Mock(wraps=a.reader.transport.post)
    monkeypatch.setattr(a.reader.transport, "post", post)
    assert a.read().result() == [None]
    post.assert_not_called()


def test_send_rechecks_deadline_after_encoding(attached, monkeypatch):
    from maru_common.node_protocol import SsdOp
    from maru_handler.client import storage_conn

    a = attached
    clock = Mock()
    clock.monotonic.return_value = 0
    monkeypatch.setattr(storage_conn, "time", clock)
    encode = a.conn._serializer.encode

    def expire(*args):
        clock.monotonic.return_value = 2
        return encode(*args)

    monkeypatch.setattr(a.conn._serializer, "encode", expire)
    send = Mock(return_value=0)
    monkeypatch.setattr(storage_conn, "send_frame_nowait", send)

    def request():
        assert clock.monotonic() < 1
        return StageRequest(
            SsdOp(a.reader.run, a.reader.origin, a.reader.desc.staging_id, 1), [], 1000
        )

    assert (
        a.conn.submit_ssd(NodeMessageType.STAGE, request, nowait=True, deadline=1)
        is None
    )
    send.assert_not_called()


def test_queued_and_submitted_page_stays_with_old_connection(attached, monkeypatch):
    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.read(offthread=True)
    try:
        assert entered.wait(2)
        flights = list(a.reader._flights)
        assert len(flights) == 1
        slot = flights[0].slot
        a.break_connection()
        assert pending.result() == [None]
        assert slot not in a.reader._free
        assert a.client._unknown_ssd_read.is_set()
        assert flights[0].waiters[0].outcome.pin_id
    finally:
        resume.set()


def test_control_outbox_is_bounded(attached, monkeypatch):
    from maru_storage_service.gpu import local_server

    a = attached
    monkeypatch.setattr(local_server, "OUTBOX_MAX_FRAMES", 2)
    with a.endpoint._outbox_cv:
        a.endpoint._sending = True
        a.endpoint._post(b"held")
        assert not a.endpoint.closed
        a.endpoint._post(b"full")
        assert a.endpoint.closed and not a.endpoint._outbox


def test_only_progress_decides_close_with_export(attached, monkeypatch):
    a = attached
    a.store()
    (read,) = a.read().result()
    view = read.view
    read.release()
    before = a.reader.staging.address
    close = Mock(wraps=a.reader.staging.unmap)
    monkeypatch.setattr(a.reader.staging, "unmap", close)
    a.client.close()
    assert not a.reader.unmapped.is_set() and a.reader.staging.address == before
    close.assert_not_called()
    del view
    assert a.reader.unmapped.wait(2)
    close.assert_called_once_with(before)


def test_retirement_is_serialized_with_read_reservations(attached):
    reader = attached.reader
    started = threading.Event()

    def retire():
        started.set()
        reader.retire()

    t = threading.Thread(target=retire)
    with reader.gate:
        t.start()
        assert started.wait(2)
        t.join(0.03)
        assert not reader.closed and t.is_alive()
    t.join(2)
    assert reader.closed


@pytest.mark.parametrize("bad", ["overlap", "range", "duplicate_credit"])
def test_wire_write_checks_format_before_credit(attached, monkeypatch, bad):
    from maru_common.node_protocol import SsdOp, SsdWriteItem, SsdWriteRequest

    a = attached
    a.store()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    p = a.read(offthread=True)
    try:
        assert entered.wait(2)
        flight = next(iter(a.reader._flights))
        offset = flight.slot * PAGE
        credit, run = a.client.credits.take()
        op = SsdOp(
            run, a.reader.origin, a.reader.desc.staging_id, a.reader.transport.seq + 1
        )
        key = Key("ns", "write")
        if bad == "duplicate_credit":
            items = [
                SsdWriteItem(key, credit, ((flight.slot + i) % 4) * PAGE, 1)
                for i in (1, 2)
            ]
        else:
            items = [
                SsdWriteItem(key, replace(credit, allocation_id="wrong"), offset, 1)
            ]
            if bad == "range":
                items.append(
                    SsdWriteItem(
                        key, replace(credit, offset=credit.offset + PAGE), 4 * PAGE, 1
                    )
                )
        with pytest.raises(StorageUnavailableError):
            a.conn.request(NodeMessageType.SSD_WRITE, SsdWriteRequest(op, items), 1)
        assert a.conn.closed and a.node.pools.io_ref_count == 1
        assert a.node.pools.bytes_in(PageState.TRANSFER) == 0
        assert p.result() == [None]
    finally:
        resume.set()


def test_only_stage_fd_and_fresh_memfd_each_attach(attached):
    a = attached
    old = a.reader
    info = old.desc

    def inode(reader):
        prefix = f"{reader.staging.address:x}-"
        with open("/proc/self/maps") as maps:
            return next(line.split()[4] for line in maps if line.startswith(prefix))

    old_inode = inode(old)
    assert a.conn.attach_response.pools == [] and info.memfd == 0
    with open("/proc/self/maps") as maps:
        assert any(info.staging_id in line for line in maps)
    a.break_connection()
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not old)
    assert a.client._ssd.desc.staging_id != info.staging_id
    assert inode(a.client._ssd) != old_inode


def test_detach_of_old_endpoint_cannot_retire_replacement(attached):
    a = attached
    rec = a.endpoint.worker
    a.break_connection()
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    live = a.node.manager.workers.endpoint(a.client.identity.incarnation)
    assert live.staging and not live.staging.retired
    a.node.manager.workers.connection_lost(rec, a.endpoint)
    assert not live.staging.retired and rec.conn is live


def test_progress_takes_address_once_with_independent_baseline(attached):
    a = attached
    from maru_handler.storage.staging import _BASE_REFS

    # An ATTACH local can outlive registration of the mapping.
    reference = a.reader.staging.backing
    assert a.reader.staging.references() == _BASE_REFS + 1
    with a.reader.gate:
        assert a.reader.staging.take_address() is None
    del reference
    a.break_connection()
    assert a.reader.unmapped.wait(2)
    with pytest.raises(ValueError, match="retired"):
        a.reader.staging.view(0)


def test_admission_validates_and_acquires_under_pool_lock(attached, monkeypatch):
    a = attached
    a.store()
    lock = a.node.pools.io_lock
    stage = a.endpoint.staging

    class Pages(set):
        def __and__(self, other):
            assert lock._is_owned()
            return super().__and__(other)

    stage.pages = Pages(stage.pages)
    check = a.node.pools.check_ssd_slot
    acquire = a.node.pools.acquire_io

    def locked(fn):
        def call(*args):
            assert lock._is_owned()
            return fn(*args)

        return call

    monkeypatch.setattr(a.node.pools, "check_ssd_slot", locked(check))
    monkeypatch.setattr(a.node.pools, "acquire_io", locked(acquire))
    (lease,) = a.read().result()
    assert bytes(lease.view) == b"hello"
    lease.release()


def test_worker_page_and_service_mapping_remain_while_io_runs(attached, monkeypatch):
    a = attached
    a.store()
    service_stage = a.endpoint.staging
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    p = a.read(offthread=True)
    try:
        assert entered.wait(2)
        a.break_connection()
        wait_until(lambda: service_stage.retired)
        assert not service_stage._releasing and not service_stage.mapping.closed
        assert not service_stage.fd >= 0 and service_stage.jobs == 1
        assert p.result() == [None]
    finally:
        resume.set()
    wait_until(lambda: service_stage.mapping.closed)


def test_stale_handle_never_addresses_replacement(attached, monkeypatch):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(3)
    handle.buf[:3] = b"old"
    # Exercise a sender that sees a replaced connection after D2H.
    with monkeypatch.context() as m:
        replacement = Mock(wraps=a.reader)
        replacement.closed = False
        replacement.conn = a.conn
        replacement.desc = replace(a.reader.desc, staging_id="replacement")
        replacement.store = Mock(return_value=None)
        m.setattr(a.client, "_ssd", replacement)
        assert a.client.batch_store(["wrong"], [handle]) == [False]
        replacement.store.assert_not_called()


def test_service_release_alone_keeps_mapped_worker_charge(attached, monkeypatch):
    a = attached
    a.store()
    (lease,) = a.read().result()
    retained = lease.view
    lease.release()
    entered, resume = pause_call(monkeypatch, a.client, "_attach_request")
    try:
        a.break_connection()
        assert entered.wait(2)
        wait_until(lambda: a.endpoint.staging.mapping.closed)
        assert a.node.staging_ledger.used == 4 * PAGE
        assert a.reader.staging.address and bytes(retained) == b"hello"
    finally:
        resume.set()
    del retained
    assert a.reader.unmapped.wait(2)


def test_unknown_stage_never_replayed_on_reattach(attached, monkeypatch):
    a = attached
    a.store()
    recorded = []
    ops = a.node.tier("ssd").ops
    actual = ops.dispatch

    def record(store, conn, header, req, **kw):
        if not kw["write"]:
            recorded.append(req.op)
        return actual(store, conn, header, req, **kw)

    monkeypatch.setattr(ops, "dispatch", record)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    try:
        pending = a.read(offthread=True)
        assert entered.wait(2)
        a.break_connection()
        assert pending.result() == [None]
    finally:
        resume.set()
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    a.client._resend_unresolved()
    (lease,) = a.read().result()
    assert bytes(lease.view) == b"hello"
    lease.release()
    assert [op.staging_id for op in recorded] == [
        a.reader.desc.staging_id,
        a.client._ssd.desc.staging_id,
    ]


def test_old_unmap_does_not_invalidate_new_flight(attached, monkeypatch):
    a = attached
    a.store()
    a.node.local.ssd.config = replace(
        a.config.top, options={**a.config.top.options, "staging_max_bytes": 8 * PAGE}
    )
    entered, resume = pause_call(monkeypatch, a.reader.staging, "unmap")
    try:
        a.break_connection()
        assert entered.wait(2)
        wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
        pending = a.read(offthread=True)
        wait_until(pending.done)
        resume.set()
        assert a.reader.unmapped.wait(2)
        (lease,) = pending.result()
        assert bytes(lease.view) == b"hello"
        lease.release()
    finally:
        resume.set()


def test_consumer_keeps_original_address_until_release(attached, monkeypatch):
    a = attached
    a.store()
    (read,) = a.read().result()
    entered, resume = pause_call(monkeypatch, a.reader.staging, "unmap")
    try:
        a.break_connection()
        assert not entered.wait(0.1)
        assert a.reader.staging.address and bytes(read.view) == b"hello"
        read.release()
        assert entered.wait(2)
    finally:
        resume.set()
    assert a.reader.unmapped.wait(2)


def test_slow_read_batch_emits_one_answer(attached, monkeypatch):
    a = attached
    slow = a.store("a", b"first")
    a.store("b", b"second")
    file = a.node.tier("ssd").file
    entered, resume, fast = threading.Event(), threading.Event(), threading.Event()
    transfer = ssd_ops.transfer

    def mixed(fd, offset, *args, **kw):
        if offset == file.header_size + slow.offset:
            entered.set()
            assert resume.wait(5)
        transfer(fd, offset, *args, **kw)
        if offset != file.header_size + slow.offset:
            fast.set()

    monkeypatch.setattr(ssd_ops, "transfer", mixed)
    try:
        p = a.client.start_retrieve(["a", "b"], offthread=True)
        assert entered.wait(2) and fast.wait(2)
        assert not p.done() and a.reader.capacity() == 2
    finally:
        resume.set()
    leases = p.result()
    assert [bytes(r.view) for r in leases] == [b"first", b"second"]
    a.client.release_retrieved(leases)


def test_flight_uses_mapping_captured_at_lookup(attached):
    a = attached
    a.store()
    a.node.local.ssd.config = replace(
        a.config.top, options={**a.config.top.options, "staging_max_bytes": 8 * PAGE}
    )
    pending = a.read(offthread=True)
    wait_until(pending.done)
    other = MaruClient(replace(a.client.config, engine_id="other"))
    try:
        other.connect()
        assert other._ssd.staging.address != a.reader.staging.address
        (read,) = pending.result()
        assert bytes(read.view) == b"hello"
        read.release()
    finally:
        other.close()


def short_stage_send(monkeypatch, a, during=lambda: None):
    """Send only 5 bytes of a STAGE frame on the current socket, running
    ``during`` inside that send; record (thread, type) of what goes out there."""
    from maru_handler.client import storage_conn

    sock, out = a.conn._sock, []
    send_nowait, send = storage_conn.send_frame_nowait, storage_conn.send_frame

    def code(frame):
        return a.conn._serializer.decode_request(frame)[0].msg_type

    def nowait(s, frame):
        if s is not sock:
            return send_nowait(s, frame)
        if code(frame) == NodeMessageType.STAGE:
            s.sendall(frame[:5])
            out.append((threading.get_ident(), NodeMessageType.STAGE))
            during()
            return 5
        sent = send_nowait(s, frame)
        if sent:
            out.append((threading.get_ident(), code(frame)))
        return sent

    def blocking(s, frame):
        send(s, frame)
        if s is sock:
            out.append((threading.get_ident(), code(frame)))

    monkeypatch.setattr(storage_conn, "send_frame_nowait", nowait)
    monkeypatch.setattr(storage_conn, "send_frame", blocking)
    return out


def record_stage_ops(monkeypatch, a):
    ops, recorded = a.node.tier("ssd").ops, []
    dispatch = ops.dispatch

    def record(store, conn, header, req, **kw):
        if not kw["write"]:
            recorded.append(req.op)
        return dispatch(store, conn, header, req, **kw)

    monkeypatch.setattr(ops, "dispatch", record)
    return recorded


@pytest.mark.parametrize("attached", [{"timeout_s": 2}], indirect=True)
def test_inline_async_short_send_closes_connection(attached, monkeypatch):
    a = attached
    a.store()
    reader, source = a.reader, a.reader.transport
    out = short_stage_send(monkeypatch, a)
    pending = a.read(offthread=True)
    flight = pending._chunks[0].remote[0].flight
    assert pending.result() == [None]
    assert pending.misses == {"reader:generation": 1}
    assert a.conn.closed
    wait_until(lambda: reader.closed and not source.thread.is_alive())
    # Only the prefix went out, from the loader; the op is UNKNOWN, not queued.
    assert out == [(threading.get_ident(), NodeMessageType.STAGE)]
    assert not source.reads and a.client._unknown_ssd_read.is_set()
    assert flight in reader._flights and flight.slot not in reader._free


@pytest.mark.parametrize("attached", [{"timeout_s": 2}], indirect=True)
def test_sync_short_send_closes_connection(attached, monkeypatch):
    a = attached
    a.store()
    reader, source = a.reader, a.reader.transport
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(1)
    stored = []

    def queue_write():
        # The write waits behind the send that holds the send lock.
        stored.append(a.client.store_async(["w"], [handle]))
        wait_until(lambda: source.writes)

    out = short_stage_send(monkeypatch, a, queue_write)
    recorded = record_stage_ops(monkeypatch, a)
    pending = a.read()
    flight = pending._chunks[0].remote[0].flight
    assert pending.result() == [None]
    assert a.conn.closed
    assert stored[0].result(2) == [False]
    wait_until(lambda: reader.closed)
    assert out == [(threading.get_ident(), NodeMessageType.STAGE)]
    assert flight in reader._flights and flight.slot not in reader._free
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not reader)
    a.client._resend_unresolved()
    (lease,) = a.read().result()
    assert bytes(lease.view) == b"hello"
    lease.release()
    assert [op.staging_id for op in recorded] == [a.client._ssd.desc.staging_id]


def test_conn_closed_before_on_lost_blocks_hit(attached, monkeypatch):
    a = attached
    a.store()
    reader = a.reader
    pending = a.read(offthread=True)
    wait_until(pending.done)
    flight = pending._chunks[0].remote[0].flight
    assert flight.pending.completed
    generation = reader.generation
    entered, resume = threading.Event(), threading.Event()
    lost = a.client._on_lost

    def paused(conn):
        entered.set()
        assert resume.wait(5)
        lost(conn)

    # Both the receive thread and the reconnect loop report the loss.
    monkeypatch.setattr(a.conn, "_on_lost", paused)
    monkeypatch.setattr(a.client, "_on_lost", paused)
    try:
        a.endpoint.close()
        assert entered.wait(2) and a.conn.closed
        assert not reader.closed and reader.generation == generation
        assert pending.result() == [None]
        assert pending.misses == {"reader:generation": 1}
        assert not flight.consumers
    finally:
        resume.set()
    wait_until(lambda: reader.closed)


def test_catalog_epoch_seen_on_refusal_invalidates_ssd_flights(attached, monkeypatch):
    a = attached
    a.store()
    server = a.client.server_conn
    old = server.server_epoch
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.read(offthread=True)
    flight = pending._chunks[0].remote[0].flight
    refusal = WorkerOpenResponse(status=Status.EPOCH, server_epoch="new-catalog")
    try:
        assert entered.wait(2)
        with monkeypatch.context() as m:
            m.setattr(server._rpc, "call", lambda *args, **kw: refusal)
            with pytest.raises(StorageUnavailableError):
                server.open()
        assert not flight.pending.finished
    finally:
        resume.set()
    wait_until(lambda: flight.pending.completed)
    assert pending.result() == [None]
    assert pending.misses == {"reader:generation": 1}
    assert not flight.consumers and old in a.client._ended_epochs


@pytest.mark.parametrize("suspect", ["sent", "renewed"])
def test_lookup_result_carries_sent_session(attached, monkeypatch, suspect):
    a = attached
    a.store()
    server = a.client.server_conn
    call = server._rpc.call
    sent = []

    def renew_during_lookup(code, request, **kw):
        reply = call(code, request, **kw)
        if code == MessageType.LOOKUP_AND_PIN and not sent:
            sent.append(request.session)
            server.open()
        return reply

    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    try:
        with monkeypatch.context() as m:
            m.setattr(server._rpc, "call", renew_during_lookup)
            first = a.read(offthread=True)
        assert entered.wait(2)
        renewed = server.session
        assert renewed != sent[0]
        second = a.read(offthread=True)
        old, new = (p._chunks[0].remote[0].flight for p in (first, second))
        assert (old.session, new.session) == (sent[0], renewed)
        assert old is not new and len(a.reader._flights) == 2
        server.suspect_sessions.add(sent[0] if suspect == "sent" else renewed)
    finally:
        resume.set()
    hit, miss = (second, first) if suspect == "sent" else (first, second)
    assert miss.result() == [None]
    (lease,) = hit.result()
    assert bytes(lease.view) == b"hello"
    lease.release()


def test_write_handle_bound_to_alloc_staging(attached, monkeypatch):
    a = attached
    old = a.reader
    # Ledger room for a second share: only the handle holds re-ATTACH back.
    a.node.local.ssd.config = replace(
        a.config.top, options={**a.config.top.options, "staging_max_bytes": 8 * PAGE}
    )
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(5)
    gpu_event = threading.Event()

    def d2h_then_store():
        assert gpu_event.wait(5)
        handle.buf[:5] = b"d2h!!"
        return a.client.batch_store(["k"], [handle])

    attach, refused = a.client._attach_request, []

    def attach_request():
        try:
            return attach()
        except StorageUnavailableError as e:
            refused.append(str(e))
            raise

    monkeypatch.setattr(a.client, "_attach_request", attach_request)
    with ThreadPoolExecutor(1) as gpu:
        stored = gpu.submit(d2h_then_store)
        try:
            a.break_connection()
            wait_until(lambda: len(refused) >= 2)
            assert set(refused) == {"SSD staging has active copies"}
            assert a.client._ssd is old and not a.client.storage_connected
            assert old.staging.address and not old.unmapped.is_set()
        finally:
            gpu_event.set()
        assert stored.result(2) == [False]
    assert old.unmapped.wait(2)
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not old)
    new = a.client._ssd.staging
    assert not any(any(new.view(i)) for i in range(new.count))
    assert a.client.batch_exists(["k"]) == [False]
    assert a.node.pools.bytes_in(PageState.READY) == 0


def test_two_instances_read_same_location(attached, monkeypatch):
    a = attached
    a.store()
    a.node.local.ssd.config = replace(
        a.config.top, options={**a.config.top.options, "staging_max_bytes": 8 * PAGE}
    )
    pools, transfer = a.node.pools, ssd_ops.transfer
    entered, both, resume = [], threading.Event(), threading.Event()
    lock = threading.Lock()

    def held(*args, **kwargs):
        with lock:
            entered.append(args)
            if len(entered) == 2:
                both.set()
        assert resume.wait(5)
        return transfer(*args, **kwargs)

    monkeypatch.setattr(ssd_ops, "transfer", held)
    other = MaruClient(
        replace(a.client.config, engine_id="other", instance_id="other-instance")
    )
    try:
        other.connect()
        try:
            mine = a.read(offthread=True)
            theirs = other.start_retrieve(["k"], offthread=True)
            assert both.wait(2)
            assert list(pools._io_refs.values()) == [2]
        finally:
            resume.set()
        leases = [*mine.result(), *theirs.result()]
        assert [bytes(r.view) for r in leases] == [b"hello", b"hello"]
        for lease in leases:
            lease.release()
    finally:
        other.close()
    wait_until(lambda: pools.io_ref_count == 0)
    assert pools.bytes_in(PageState.READY) == PAGE


def next_run(a):
    """Stop the run; start the next one on the same file, ledger and ownership."""
    from maru_storage_service.service import StorageService

    old = a.node
    old._owns_ownership = False
    old.stop()
    run = StorageService(
        a.config,
        rpc_timeout_s=0.3,
        gpu_drain_grace_s=0.3,
        evict_interval_s=0.02,
        kept_backoff_s=0.2,
    )
    run._ownership, run._owns_ownership = old._ownership, False
    run.ssd_file, run.staging_ledger = old.ssd_file, old.staging_ledger
    a.node = run
    run.start()
    return run


def end_runs(a):
    a.node.stop()
    a.node.ssd_file.close()
    a.node.staging_ledger.close()
    a.node._ownership.close()


def reattached(a, reader):
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not reader)
    a.reader, a.conn = a.client._ssd, a.client._ssd.conn
    a.endpoint = a.node.manager.workers.endpoint(a.client.identity.incarnation)


def test_adopted_ssd_frees_unlisted_pages_at_once(attached):
    a = attached
    stored = a.store("k", b"kept")
    pool_id, reader = stored.pool_id, a.reader
    try:
        pools = next_run(a).pools
        # Checked as soon as start returns: nothing waits for unlisted pages.
        assert a.node.adopted == [pool_id]
        (ref,) = pools.pages_in(pool_id, PageState.READY)
        page = pools.page(ref)
        assert ref.index == stored.offset // PAGE and page.key == Key("ns", "k")
        assert page.location == replace(stored, length=4)
        unlisted = pools.pool_info(pool_id).capacity - PAGE
        assert (
            pools.bytes_in(PageState.FREE, pool_id)
            + pools.bytes_in(PageState.CREDITED, pool_id)
            == unlisted
        )
        assert not pools.bytes_in(PageState.QUARANTINED, pool_id)
        assert pools.creditable(pool_id)
        reattached(a, reader)
        # The worker session moves to the new run after the re-ATTACH.
        wait_until(lambda: a.client.server_conn.session_node_epoch == a.node.node_epoch)
        reads = a.read().result()
        try:
            assert [bytes(r.view) for r in reads] == [b"kept"]
        finally:
            a.client.release_retrieved(reads)
    finally:
        end_runs(a)


def test_fd_is_never_dup_or_sent(attached, pool_file, monkeypatch):
    from maru_handler.client import storage_conn
    from maru_storage_service.gpu import local_server

    a = attached
    st = os.stat(pool_file[1] / "pool.data")
    inode = (st.st_dev, st.st_ino)
    passed = []

    def on_pool(fds):
        for fd in fds:
            s = os.fstat(fd)
            passed.append((s.st_dev, s.st_ino) == inode)

    send = local_server.send_frame

    def sending(sock, frame, fds=()):
        on_pool(fds)
        return send(sock, frame, fds)

    recv = storage_conn.recv_frame

    def receiving(*args, **kwargs):
        got = recv(*args, **kwargs)
        if got:
            on_pool(got[1])
        return got

    monkeypatch.setattr(local_server, "send_frame", sending)
    monkeypatch.setattr(storage_conn, "recv_frame", receiving)

    def holders():
        out = []
        for name in os.listdir("/proc/self/fd"):
            try:
                s = os.stat(f"/proc/self/fd/{name}")
            except OSError:
                continue
            if (s.st_dev, s.st_ino) == inode:
                out.append(int(name))
        return out

    fd = a.node.ssd_file._file.fd
    assert holders() == [fd]
    try:
        for restart in (False, True, False):
            reader, seen = a.reader, len(passed)
            if restart:
                next_run(a)
            else:
                a.break_connection()
            wait_until(lambda seen=seen: len(passed) > seen)
            assert not any(passed)
            reattached(a, reader)
            assert a.node.ssd_file._file.fd == fd and holders() == [fd]
    finally:
        end_runs(a)


def test_same_run_reattach_gets_a_new_staging_and_keeps_credit(attached, monkeypatch):
    a = attached
    client, reader = a.client, a.reader
    high = client.attach_info.budgets.credit_refill_high
    wait_until(lambda: client.credits.unused_bytes == high)
    # No refill: a dropped cache would otherwise come back as a replayed CREDIT.
    monkeypatch.setattr(client, "_refill_once", lambda: False)
    credits = list(client.credits._credits)
    incarnation, run = client.identity.incarnation, client.node_epoch
    held = a.node.pools.held_bytes(incarnation)
    codes = []
    local = a.node.local
    dispatch = local.dispatch

    def recorded(conn, decoded):
        codes.append(decoded.header.msg_type)
        return dispatch(conn, decoded)

    monkeypatch.setattr(local, "dispatch", recorded)
    a.break_connection()
    reattached(a, reader)
    assert client.node_epoch == run
    assert a.reader.desc.staging_id != reader.desc.staging_id
    assert NodeMessageType.CREDIT_RETURN not in codes
    assert client.credits.unused_bytes == high
    assert list(client.credits._credits) == credits
    assert a.node.pools.held_bytes(incarnation) == held
    handle = client.alloc(5)
    assert handle.location == credits[0] and handle.ssd_page.owner is a.reader
    handle.buf[:5] = b"again"
    assert client.batch_store(["k"], [handle]) == [True]
    (lease,) = a.read().result()
    try:
        assert bytes(lease.view) == b"again"
    finally:
        client.release_retrieved([lease])


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 8 * PAGE}], indirect=True)
def test_attach_memory_shortage_is_busy_not_rejected(attached, monkeypatch):
    from maru_storage_service.gpu import local_server, ssd_staging

    a = attached
    ledger = a.node.staging_ledger
    short = threading.Event()
    short.set()
    available = ssd_staging.available_memory
    monkeypatch.setattr(
        ssd_staging, "available_memory", lambda: 0 if short.is_set() else available()
    )
    answers = []
    respond = local_server.Connection.respond

    def recorded(conn, header, response, fds=()):
        if header.msg_type == NodeMessageType.ATTACH:
            answers.append((response.status, response.error))
        return respond(conn, header, response, fds)

    monkeypatch.setattr(local_server.Connection, "respond", recorded)
    reader = a.reader
    a.break_connection()
    # The background loop keeps retrying a transient refusal.
    wait_until(lambda: len(answers) >= 3)
    short.clear()
    reattached(a, reader)
    busy = (Status.BUSY, "insufficient staging memory")
    assert answers[:3] == [busy] * 3 and answers[-1][0] == Status.OK
    assert a.client.off is None and a.client.refused is None
    assert ledger.stats()["ssd_attach_busy"]["insufficient staging memory"] >= 3


@pytest.mark.parametrize(
    "attached, room",
    [({"staging_max_bytes": 8 * PAGE}, True), ({}, False)],
    indirect=["attached"],
)
def test_kept_view_staging_reported_and_reattach_proceeds(attached, monkeypatch, room):
    from maru_common.node_protocol import SsdMapped

    a = attached
    ledger = a.node.staging_ledger
    a.store()
    (lease,) = a.read().result()
    view = lease.view
    lease.release()
    old = a.reader
    kept = [SsdMapped(old.desc.staging_id, old.desc.size)]
    sent = []
    make = a.client._attach_request

    def recorded():
        request = make()
        sent.append(request)
        return request

    monkeypatch.setattr(a.client, "_attach_request", recorded)
    a.break_connection()
    if room:
        reattached(a, old)
        (request,) = sent
        assert request.ssd_mapped == kept and ledger.used == 8 * PAGE
        assert not ledger.stats()["ssd_attach_busy"]
    else:
        wait_until(lambda: len(sent) >= 2)
        assert all(r.ssd_mapped == kept for r in sent[:2])
        assert set(ledger.stats()["ssd_attach_busy"]) == {
            "SSD staging byte limit (retired_export)"
        }
        assert ledger.used == 4 * PAGE and not a.client.storage_connected
    assert not old.unmapped.is_set() and bytes(view[:5]) == b"hello"
    del view
    assert old.unmapped.wait(2)
    if room:
        reader = a.reader
        a.break_connection()
        reattached(a, reader)
    else:
        reattached(a, old)
    assert (
        kept[0] not in sent[-1].ssd_mapped
        and old.desc.staging_id not in ledger._entries
    )


@pytest.mark.parametrize("attached", [{"io_threads": 1}], indirect=True)
def test_writes_never_expire(attached, monkeypatch):
    from types import SimpleNamespace

    from maru_storage_service.drivers import ssd_io

    a = attached
    a.store("held", b"held")
    a.store("late", b"late")
    skew = [0.0]
    clock = SimpleNamespace(monotonic=lambda: time.monotonic() + skew[0])
    monkeypatch.setattr(ssd_ops, "time", clock)
    monkeypatch.setattr(ssd_io, "time", clock)
    transfer, writes = ssd_ops.transfer, []
    entered, resume = threading.Event(), threading.Event()

    def held(*args, **kwargs):
        if kwargs["write"]:
            writes.append(args[1])
        elif not entered.is_set():
            entered.set()
            assert resume.wait(5)
        return transfer(*args, **kwargs)

    monkeypatch.setattr(ssd_ops, "transfer", held)
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(3)
    handle.buf[:3] = b"new"
    executor = a.node.tier("ssd").executor
    first = a.client.start_retrieve(["held"], offthread=True)
    try:
        assert entered.wait(2)
        queued_read = a.client.start_retrieve(["late"], offthread=True)
        stored = a.client.store_async(["new"], [handle])
        wait_until(lambda: executor.live == 3)
        # Both queued ops wait past timeout_s on the service clock.
        skew[0] = 2 * a.reader.desc.timeout_s
    finally:
        resume.set()
    assert stored.result(3) == [True] and len(writes) == 1
    assert queued_read.result() == [None]
    for pending, value in (
        (first, b"held"),
        (a.client.start_retrieve(["new"]), b"new"),
    ):
        (lease,) = pending.result()
        assert bytes(lease.view) == value
        lease.release()


@pytest.mark.parametrize(
    "attached", [{"instance_inflight_max_bytes": 2 * PAGE}], indirect=True
)
def test_busy_cancels_whole_batch(attached, monkeypatch):
    a = attached
    for key in ("held", "a", "b"):
        a.store(key, key.encode())
    assert a.reader.desc.max_frame_items == 2
    ops, stage = a.node.tier("ssd").ops, a.endpoint.staging
    post = Mock(wraps=a.endpoint.post_response)
    monkeypatch.setattr(a.endpoint, "post_response", post)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    held = a.client.start_retrieve(["held"], offthread=True)
    try:
        assert entered.wait(2)
        # The first item fits the instance cap; the second does not.
        assert a.client.batch_retrieve(["a", "b"]) == [None, None]
        (busy,) = [
            c.args[1]
            for c in post.call_args_list
            if isinstance(c.args[1], StageResponse)
        ]
        assert busy.status == Status.BUSY
        assert [(i.end, i.reason) for i in busy.items] == [
            (StageEnd.CANCELLED, "busy")
        ] * 2
        assert a.node.pools.io_ref_count == 1 and len(stage.pages) == 1
        assert sum(ops._instance_bytes.values()) == PAGE
        assert sum(ops._worker_bytes.values()) == PAGE
    finally:
        resume.set()
    (lease,) = held.result()
    assert bytes(lease.view) == b"held"
    lease.release()
    wait_until(lambda: not ops._instance_bytes and not ops._worker_bytes)
    assert a.node.pools.io_ref_count == 0 and not stage.pages


def test_control_replies_use_outbox_on_ssd_node(attached, monkeypatch):
    from maru_common.ms_rpc import PLACEHOLDER_OP
    from maru_common.node_protocol import CreditRequest

    a = attached
    a.store()
    ops = a.node.tier("ssd").ops
    submit, admitted = ops.submit, threading.Event()

    def record(*args, **kwargs):
        status = submit(*args, **kwargs)
        admitted.set()
        return status

    monkeypatch.setattr(ops, "submit", record)
    manager = a.node.manager
    credit, replied = manager.credit, threading.Event()

    def credit_reply(*args):
        response = credit(*args)
        replied.set()
        return response

    monkeypatch.setattr(manager, "credit", credit_reply)
    send, senders = a.endpoint.send, []

    def recording_send(*args, **kwargs):
        senders.append(threading.current_thread().name)
        return send(*args, **kwargs)

    monkeypatch.setattr(a.endpoint, "send", recording_send)
    request = CreditRequest(op=PLACEHOLDER_OP, worker_session="", want_bytes=PAGE)
    with ThreadPoolExecutor(1) as pool:
        # A stalled socket writer: no frame can go out.
        with a.endpoint.send_lock:
            reply = pool.submit(a.conn.request, NodeMessageType.CREDIT, request, 5)
            assert replied.wait(2)
            pending = a.read(offthread=True)
            assert admitted.wait(2)
            assert not reply.done() and not pending.done()
        assert reply.result(3).status == Status.REJECTED
    (lease,) = pending.result()
    assert bytes(lease.view) == b"hello"
    lease.release()
    assert senders and set(senders) == {"maru-local-send"}


def test_post_commit_and_unmap_run_outside_locks(attached, monkeypatch):
    import collections
    import mmap

    a = attached
    lock = a.node.pools.io_lock
    owned = collections.defaultdict(list)

    def observed(name, fn):
        def call(*args, **kwargs):
            owned[name].append(lock._is_owned())
            return fn(*args, **kwargs)

        return call

    store = a.node.store
    monkeypatch.setattr(
        store, "commit_written", observed("commit", store.commit_written)
    )
    monkeypatch.setattr(
        a.endpoint, "post_response", observed("post", a.endpoint.post_response)
    )
    a.store()
    (lease,) = a.read().result()
    lease.release()
    stage = a.endpoint.staging

    class Mapping(mmap.mmap):
        def close(self):
            owned["unmap"].append(lock._is_owned())
            super().close()

    # The service mapping is closed by the last job of the retired staging.
    previous, stage.mapping = stage.mapping, Mapping(-1, stage.size)
    previous.close()
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    pending = a.read(offthread=True)
    try:
        assert entered.wait(2)
        a.break_connection()
        wait_until(lambda: stage.retired)
        assert not owned["unmap"]
    finally:
        resume.set()
    assert pending.result() == [None]
    wait_until(lambda: owned["unmap"])
    assert owned["commit"] == [False] and owned["unmap"] == [False]
    assert len(owned["post"]) >= 3 and not any(owned["post"])


def test_stats_export_unpublished_refs(attached):
    a = attached
    assert a.node.manager.stats()["ssd_unpublished_refs"] == 0
    a.node.tier("ssd").ops.unpublished_refs = 3
    assert a.node.manager.stats()["ssd_unpublished_refs"] == 3


def cached(a):
    return list(a.client.credits._credits)


@pytest.mark.parametrize("attached", [{"timeout_s": 2}], indirect=True)
@pytest.mark.parametrize("offthread", [False, True])
def test_answer_before_sent_mark_is_accepted(attached, monkeypatch, offthread):
    from maru_common.protocol import HEADER_SIZE, MessageHeader
    from maru_common.serializer import RESPONSE_BIT
    from maru_handler.client import storage_conn

    a = attached
    sock, recv = a.conn._sock, storage_conn.recv_frame
    answered, handled, states = threading.Event(), threading.Event(), []

    def receiving(s, **kw):
        if s is sock and answered.is_set():
            handled.set()  # back for the next frame: the answer was taken
        got = recv(s, **kw)
        stage = NodeMessageType.STAGE | RESPONSE_BIT
        if (
            got
            and s is sock
            and MessageHeader.unpack(got[0][:HEADER_SIZE]).msg_type == stage
        ):
            answered.set()
        return got

    def after_send(send):
        def sending(s, frame):
            sent = send(s, frame)
            if s is sock and a.conn._serializer.decode_request(frame)[0].msg_type == (
                NodeMessageType.STAGE
            ):
                # submit_ssd has not returned: the answer comes first.
                wait_until(lambda: handled.is_set() or a.conn.closed)
                states.append((handled.is_set(), a.conn.closed))
            return sent

        return sending

    monkeypatch.setattr(storage_conn, "recv_frame", receiving)
    # The receiver waits in the unpatched call; this answer moves it on.
    a.store()
    for name in ("send_frame_nowait", "send_frame"):
        monkeypatch.setattr(storage_conn, name, after_send(getattr(storage_conn, name)))
    pending = a.read(offthread=offthread)
    (lease,) = pending.result()
    assert bytes(lease.view) == b"hello"
    lease.release()
    # An answer to an unknown seq would have closed the connection.
    assert states == [(True, False)] and not pending.misses and not a.conn.closed


def test_unsent_write_returns_credit_to_cache(attached):
    a = attached
    source = a.reader.transport
    wait_until(lambda: a.client.credits.unused_bytes >= 2 * PAGE)
    handles = [a.client.alloc(1), a.client.alloc(1)]
    with a.conn._send_lock:
        # The sender holds the first write at the send lock; the second queues.
        first = a.client.store_async(["first"], handles[:1])
        wait_until(lambda: source.sending and not source.writes)
        second = a.client.store_async(["second"], handles[1:])
        wait_until(lambda: source.writes)
        a.endpoint.close()
        wait_until(lambda: a.reader.closed)
    assert first.result(2) == [False] and second.result(2) == [False]
    assert all(cached(a).count(h.location) == 1 for h in handles)
    assert not a.reader._writing
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    assert a.client.batch_exists(["first", "second"]) == [False, False]


@pytest.mark.parametrize("end", ["done", "err", "unknown"])
def test_unpin_after_final_answer_only(attached, monkeypatch, end):
    a = attached
    a.store()
    server = a.client.server_conn
    unpin = Mock(wraps=server.unpin)
    monkeypatch.setattr(server, "unpin", unpin)
    rpc = Mock(wraps=server._rpc.call)
    monkeypatch.setattr(server._rpc, "call", rpc)
    entered, resume = threading.Event(), threading.Event()
    transfer = ssd_ops.transfer

    def held(*args, **kwargs):
        entered.set()
        assert resume.wait(5)
        if end == "err":
            raise OSError("read failed")
        return transfer(*args, **kwargs)

    def unpinned(pin):
        return [
            c
            for c in rpc.call_args_list
            if c.args[0] == MessageType.UNPIN and pin in c.args[1].pin_ids
        ]

    monkeypatch.setattr(ssd_ops, "transfer", held)
    pending = a.read(offthread=True)
    request = pending._chunks[0].remote[0]
    pin = request.outcome.pin_id
    try:
        assert entered.wait(2)
        pending.cancel()  # decided while its STAGE is SENT
        a.reader.progress()
        unpin.assert_not_called()
        assert request.decided and request in a.reader._pin_waiters
        if end == "unknown":
            a.break_connection()
    finally:
        resume.set()
    if end == "unknown":
        # Progress ends with the old mapping; the pin is never sent.
        assert a.reader.unmapped.wait(2) and a.client._unknown_ssd_read.is_set()
        wait_until(lambda: not a.reader._thread.is_alive())
        unpin.assert_not_called()
        assert not unpinned(pin) and request in a.reader._pin_waiters
        return
    wait_until(lambda: unpin.call_count)
    a.reader.progress()
    unpin.assert_called_once_with([pin], epoch=server.server_epoch)
    wait_until(lambda: unpinned(pin))
    assert not a.reader._pin_waiters


def test_unsent_read_unpins_after_its_staging_unmaps(attached, monkeypatch):
    """The connection drops while a STAGE is queued, and the read is decided
    after the staging could unmap: the read ends unsent and its pin goes."""
    a = attached
    a.store()
    server = a.client.server_conn
    unpin = Mock(wraps=server.unpin)
    monkeypatch.setattr(server, "unpin", unpin)
    source = a.reader.transport
    monkeypatch.setattr(source, "send_queued", lambda: None)  # STAGE stays queued
    pending = a.read(offthread=True)
    request = pending._chunks[0].remote[0]
    with source.cv:  # finish() runs before the sender drains the queue
        a.break_connection()
        assert a.reader.unmapped.wait(2)
        finish = threading.Thread(target=pending.result)
        finish.start()
        finish.join(5)
        assert request.decided and request in a.reader._pin_waiters
    wait_until(lambda: unpin.call_count)
    unpin.assert_called_once_with([request.outcome.pin_id], epoch=server.server_epoch)
    assert request.flight.pending.finished and not request.flight.pending.completed
    wait_until(lambda: not a.reader._thread.is_alive())
    assert not a.reader._pin_waiters


def test_unpin_deferred_after_progress_ended_goes_at_once(attached, monkeypatch):
    """finish() decides to defer the UNPIN, and progress ends before the
    request is queued: the read ended unsent, so the pin goes at once."""
    a = attached
    a.store()
    server = a.client.server_conn
    unpin = Mock(wraps=server.unpin)
    monkeypatch.setattr(server, "unpin", unpin)
    source = a.reader.transport
    monkeypatch.setattr(source, "send_queued", lambda: None)  # STAGE stays queued
    pending = a.read(offthread=True)
    request = pending._chunks[0].remote[0]
    defer = a.reader._defer_unpin
    reached, go = threading.Event(), threading.Event()

    def late(req):
        reached.set()
        assert go.wait(5)
        defer(req)

    monkeypatch.setattr(a.reader, "_defer_unpin", late)
    finish = threading.Thread(target=pending.result)
    with source.cv:  # the sender drains the queue only after this
        a.break_connection()
        finish.start()
        assert reached.wait(5)
    wait_until(lambda: not a.reader._thread.is_alive())
    go.set()
    finish.join(5)
    unpin.assert_called_once_with([request.outcome.pin_id], epoch=server.server_epoch)
    assert not a.reader._pin_waiters


def test_pin_handoff_loads_each_request_flight_once(attached):
    """A loader may clear a waiting request's flight while progress checks
    it: the check sees one value, not the flight and then None."""
    from types import SimpleNamespace

    loads = []

    class Waiting:
        outcome = SimpleNamespace(pin_id="pin")

        @property
        def flight(self):
            loads.append(1)
            return SimpleNamespace(pending=None) if len(loads) == 1 else None

    reader = attached.reader
    with reader.gate:  # keeps the running progress() off the queue
        reader._pin_waiters.append(Waiting())
        try:
            assert reader._end_pins() is False  # progress unpins it next
        finally:
            reader._pin_waiters.clear()


@pytest.mark.parametrize("attached", [{"timeout_s": 5}], indirect=True)
def test_busy_sync_post_wakes_the_sender(attached, monkeypatch):
    """A sync read that finds an async STAGE queued is refused at once and
    wakes the sender, which a send_queued() that found the lock busy left."""
    a = attached
    a.store("k", b"hello")
    a.store("k2", b"world")
    source = a.reader.transport
    send_queued, post = source.send_queued, source.post
    monkeypatch.setattr(source, "send_queued", lambda: None)
    started = time.monotonic()
    pending = a.read(offthread=True)
    assert len(source.reads) == 1
    monkeypatch.setattr(source, "send_queued", send_queued)

    busy = []

    def engine_post(items, *, read=False, nowait=False, future=None):
        with source.cv:  # the loader's send_queued() finds the lock held
            loader = threading.Thread(target=send_queued)
            loader.start()
            loader.join()
            busy.append(nowait and bool(source.reads))
            return post(items, read=read, nowait=nowait, future=future)

    monkeypatch.setattr(source, "post", engine_post)
    assert a.client.start_retrieve(["k2"], offthread=False).result() == [None]
    assert busy == [True]  # refused in the busy branch with the read queued
    monkeypatch.setattr(source, "post", post)
    (read,) = pending.result()
    assert read is not None and time.monotonic() - started < 2
    a.client.release_retrieved([read])


@pytest.mark.parametrize("where", ["post", "submit"])
def test_read_interrupted_after_its_stage_went_out_keeps_its_page(
    attached, monkeypatch, where
):
    """A sync STAGE went out, then its caller was interrupted before the
    reader recorded the read: the read misses and its page stays out of
    the free list while the service may still read into it."""
    a = attached
    a.client.config.rdma_load_reserve = 0.0
    a.store("k", b"hello")
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    transport, reader = a.reader.transport, a.reader
    post, submit = transport.post, reader._submit_reads
    offsets = []

    def post_then_raise(*args, **kwargs):
        assert post(*args, **kwargs) is not None
        offsets.append(args[0][0].offset)
        raise RuntimeError("interrupted after the send")

    def submit_then_raise(flights):
        assert submit(flights) is not None
        offsets.append(flights[0].slot * reader.staging.slot_bytes)
        raise RuntimeError("interrupted after the submit")

    held = []
    try:
        with monkeypatch.context() as m:
            if where == "post":
                m.setattr(transport, "post", post_then_raise)
            else:
                m.setattr(reader, "_submit_reads", submit_then_raise)
            assert a.client.batch_retrieve(["k"]) == [None]
        assert entered.wait(2)
        wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
        while True:
            try:
                held.append(a.client.alloc(5))
            except CreditUnavailableError:
                break
        assert held
        assert all(h.ssd_page.slot * PAGE != offsets[0] for h in held)
    finally:
        resume.set()
        for h in held:
            a.client.free(h)


def test_ssd_write_buffer_has_the_requested_size(attached):
    a = attached
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(5)
    assert len(handle.buf) == 5
    handle.buf[:] = b"hello"
    assert a.client.batch_store(["k"], [handle]) == [True]
    (read,) = a.client.batch_retrieve(["k"])
    assert bytes(read.view) == b"hello"
    a.client.release_retrieved([read])


@pytest.mark.parametrize("status", ["rejected", "busy"])
def test_attach_refusal_is_terminal(attached, monkeypatch, status):
    from maru_storage_service.gpu.ssd_staging import StagingBusyError

    a = attached
    a.store()
    reader, attempts = a.reader, []
    request = a.client._attach_request

    def attach_request():
        req = request()
        attempts.append(req)
        if status == "rejected":
            # The SSD node refuses a worker without ssd_stage_v1.
            return replace(req, capabilities=[])
        return req

    ledger = a.node.staging_ledger
    attach = ledger.attach

    def busy_twice(*args, **kwargs):
        if len(attempts) <= 2:
            raise StagingBusyError("held")
        return attach(*args, **kwargs)

    monkeypatch.setattr(a.client, "_attach_request", attach_request)
    monkeypatch.setattr(ledger, "attach", busy_twice)
    a.break_connection()
    if status == "busy":
        reattached(a, reader)
        assert len(attempts) == 3 and a.client.off is None
        (lease,) = a.read().result()
        assert bytes(lease.view) == b"hello"
        lease.release()
        return
    wait_until(lambda: a.client.off is not None)
    assert "ssd requires ssd_stage_v1" in str(a.client.off)
    (keeper,) = [t for t in a.client._threads if t.name == "maru-storage-keeper"]
    keeper.join(2)
    assert not keeper.is_alive() and len(attempts) == 1
    assert a.read().result() == [None]
    with pytest.raises(CreditUnavailableError, match="off"):
        a.client.alloc(1)


def test_ssd_credit_is_kept(attached):
    a = attached
    reader = a.reader
    wait_until(lambda: a.client.credits.unused_bytes >= 2 * PAGE)
    held = cached(a)
    a.break_connection()
    reattached(a, reader)
    assert cached(a)[: len(held)] == held
    handle = a.client.alloc(5)
    assert handle.location == held[0] and handle.ssd_page.owner is a.reader
    handle.buf[:5] = b"kept!"
    assert a.client.batch_store(["k"], [handle]) == [True]
    (lease,) = a.read().result()
    assert bytes(lease.view) == b"kept!"
    lease.release()


@pytest.mark.parametrize("when", ["before_send", "after_send"])
def test_lost_ssd_write_credit_is_returned(attached, monkeypatch, when):
    from maru_handler.client.storage_conn import StorageConn

    a = attached
    reader = a.reader
    returned = []
    submit = StorageConn.submit

    def record(conn, code, request, **kwargs):
        if code == NodeMessageType.CREDIT_RETURN:
            returned.extend(request.credits)
        return submit(conn, code, request, **kwargs)

    monkeypatch.setattr(StorageConn, "submit", record)
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(5)
    handle.buf[:5] = b"lost!"
    if when == "before_send":
        # The handle holds re-ATTACH back: the store meets the retired reader.
        a.break_connection()
        assert a.client.batch_store(["k"], [handle]) == [False]
        assert cached(a).count(handle.location) == 1
        reattached(a, reader)
        assert handle.location not in returned
        return
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    try:
        stored = a.client.store_async(["k"], [handle])
        assert entered.wait(2)
        a.break_connection()
        # The service may still write the slot: never taken again here.
        assert stored.result(2) == [False]
        assert handle.location not in cached(a)
    finally:
        resume.set()
    reattached(a, reader)
    wait_until(lambda: handle.location in returned)


def test_gpu_accessible_reports_ssd_staging(attached, monkeypatch):
    from maru_handler.storage.staging import SharedStaging

    a = attached
    reader = a.reader
    real_unregister = SharedStaging.cuda_unregister
    faked = set()

    def register(staging):
        faked.add(staging)
        staging.cuda_registered = True
        return True

    def unregister(staging, addr):
        if staging in faked:
            staging.cuda_registered = False
        else:
            real_unregister(staging, addr)

    monkeypatch.setattr(SharedStaging, "cuda_register", register)
    monkeypatch.setattr(SharedStaging, "cuda_unregister", unregister)
    if not reader.staging.cuda_registered:  # a GPU host registers it at ATTACH
        assert not a.client.storage_gpu_accessible()
        reader.staging.cuda_register()
    assert a.client.storage_gpu_accessible()
    wait_until(lambda: a.client.credits.unused_bytes >= PAGE)
    handle = a.client.alloc(1)  # keeps the retired staging and holds re-ATTACH
    a.break_connection()
    assert a.client._ssd is reader and reader.staging.cuda_registered
    assert not a.client.storage_gpu_accessible()
    a.client.free(handle)
    reattached(a, reader)
    assert a.client.storage_gpu_accessible()
    a.client.close()
    assert not a.client.storage_gpu_accessible()
    assert a.reader.unmapped.wait(2)


@pytest.mark.parametrize("kind", ["dram", "remote"])
def test_deadline_applies_only_on_ssd_nodes(request, monkeypatch, kind):
    page = ms_node_helpers.PAGE
    with ExitStack() as stack:
        if kind == "dram":
            catalog = MetadataServer()
            stack.callback(catalog.close)
            sockdir = ms_node_helpers.short_tmpdir()
            stack.callback(ms_node_helpers.remove_tree, sockdir)
            node = start_node(
                ms_node_helpers.node_config(catalog.address, f"{sockdir}/node.sock")
            )
            stack.callback(node.stop)
            handler = MaruHandler(
                MaruConfig(
                    maru_node=node.config.socket,
                    engine_id="worker",
                    cache_namespace="ns",
                    chunk_size_bytes=page,
                    auto_connect=False,
                )
            )
            handler.connect()
            stack.callback(handler.close)
            client = handler._cpu
        else:
            client = request.getfixturevalue("world")().client()
            handler = MaruHandler(client.config)
            handler._cpu = client
        keys = ["a", "b"]
        for i, key in enumerate(keys):
            wait_until(lambda: client.credits.unused_bytes >= page)
            handle = client.alloc(page)
            handle.buf[:] = bytes([i + 1]) * page
            assert client.batch_store([key], [handle]) == [True]
        server = client.server_conn
        retrieve = Mock(wraps=client.batch_retrieve)
        monkeypatch.setattr(client, "batch_retrieve", retrieve)
        lookup = Mock(wraps=server.lookup_and_pin)
        monkeypatch.setattr(server, "lookup_and_pin", lookup)
        rpc = Mock(wraps=server._rpc.call)
        monkeypatch.setattr(server._rpc, "call", rpc)
        starts = []
        if kind == "remote":
            start = client._rdma.start

            def remote_start(*args, **kwargs):
                starts.append(start(*args, **kwargs))
                return starts[-1]

            monkeypatch.setattr(client._rdma, "start", remote_start)
        assert handler.ssd_load_timeout is None and client._ssd is None
        for offthread in (True, False):
            begin = time.monotonic()
            reads = handler.batch_retrieve(keys, offthread=offthread)
            try:
                assert [bytes(r.view) for r in reads] == [
                    bytes([i + 1]) * page for i in range(len(keys))
                ]
            finally:
                handler.release_retrieved(reads)
            # Remote reads use the remote tier's timeout.
            timeout = client.config.rdma_timeout_s
            for r in starts:
                assert begin + timeout <= r.deadline <= time.monotonic() + timeout
            starts.clear()
        assert [c.kwargs for c in retrieve.call_args_list] == [{"route_key": None}] * 2
        assert [c.kwargs for c in lookup.call_args_list] == [{}] * 2
        lookups = [
            c for c in rpc.call_args_list if c.args[0] == MessageType.LOOKUP_AND_PIN
        ]
        assert [c.kwargs["timeout_s"] for c in lookups] == [
            server._lookup_timeout_s
        ] * 2


def test_late_old_session_refusal_spares_new_run(attached, monkeypatch):
    a = attached
    a.store()
    server = a.client.server_conn
    call = server._rpc.call
    late, held, release = Key("ns", "late"), threading.Event(), threading.Event()

    def answer_late(code, request, **kwargs):
        if code == MessageType.LOOKUP_AND_PIN and request.items == [late]:
            held.set()
            assert release.wait(5)
            return LookupAndPinResponse(status=Status.EPOCH)
        return call(code, request, **kwargs)

    monkeypatch.setattr(server._rpc, "call", answer_late)
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    with ThreadPoolExecutor(1) as executor:
        try:
            old = a.read(offthread=True)
            assert entered.wait(2)
            sent = server.session
            refused = executor.submit(server.lookup_and_pin, [late])
            assert held.wait(2)
            server.open()
            assert server.session != sent
            new = a.read(offthread=True)
            flights = [p._chunks[0].remote[0].flight for p in (old, new)]
            assert [f.session for f in flights] == [sent, server.session]
            release.set()
            assert refused.result(2) is None
            assert sent in server.suspect_sessions
            assert server.session not in server.suspect_sessions
        finally:
            release.set()
            resume.set()
    assert old.result() == [None]
    assert old.misses == {"reader:generation": 1}
    (lease,) = new.result()
    assert bytes(lease.view) == b"hello"
    lease.release()
