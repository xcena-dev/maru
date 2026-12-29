# SPDX-License-Identifier: Apache-2.0
"""Read advice through UDS and GPU control; write advice on RESERVE."""

import dataclasses
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from types import SimpleNamespace

import pytest

import maru_handler.hints as hints_module
from maru_common.config import MaruConfig
from maru_common.node_protocol import HintRequest, NodeMessageType
from maru_common.remote_protocol import (
    CancelRequest,
    FenceDomainRequest,
    FenceResult,
    PingRequest,
    RemoteHintRequest,
    RemoteMessageType,
    ReserveRequest,
)
from maru_common.serializer import op_digest
from maru_common.storage_types import HintAction, ItemResult, Key, Status
from maru_handler.client.maru_client import MaruClient
from maru_handler.hints import MemoryHints
from maru_storage_service.config import NodeConfigError, parse_node_config
from maru_storage_service.service import StorageService
from tests.unit.ms_node_helpers import (
    LOOKUP_TIMEOUT_MS,
    PAGE,
    REMOTE_TIMEOUT_S,
    wait_until,
)
from tests.unit.test_ms_memory_role import DOMAIN
from tests.unit.test_ms_region_extension import FakeExtension
from tests.unit.test_ms_region_extension import extension_env as extension_env


class Extension(FakeExtension):
    hint_actions = tuple(HintAction)

    def __init__(self):
        super().__init__()
        self.release = threading.Event()
        self.release.set()
        self.waited = []

    def hint(self, conn, message, ranges):
        super().hint(conn, message, ranges)
        if message["action"] == "write_wait":
            self.waited.append(time.monotonic())
            return {"ready": self.release.wait(message["timeout_ms"] / 1000)}


@pytest.fixture
def world(extension_env, monkeypatch):
    made = []
    from tests.unit.remote_transport_fakes import FakeTransport

    monkeypatch.setattr(
        "maru_handler.client.worker_rdma._transport",
        lambda config, name: FakeTransport(name),
    )

    def make(ext=None, hint_requests_max=4096, **options):
        ext = ext or Extension()
        env = extension_env(ext, hint_requests_max=hint_requests_max)
        raw = {
            "node_id": "gpu",
            "socket": f"{env.directory}/gpu.sock",
            "state_dir": env.directory,
            "server": env.metadata.address,
            "page_size": PAGE,
            "tiers": [
                {
                    "store": "remote",
                    "url": env.config.remote_server.listen,
                    "key_file": env.key_path,
                    "staging_size": 4 * PAGE,
                    "staging_max_bytes": 32 * PAGE,
                    "timeout_s": REMOTE_TIMEOUT_S,
                    **options,
                }
            ],
            "budgets": {
                "credit_max_bytes": 4 * PAGE,
                "credit_total_max_bytes": 8 * PAGE,
            },
        }
        gpu = StorageService(
            parse_node_config(raw), rpc_timeout_s=0.3, evict_interval_s=100
        )
        gpu.start()
        clients = []
        made.append((gpu, clients))

        def client(engine_id="engine", **kwargs):
            c = MaruClient(
                MaruConfig(
                    maru_node=raw["socket"],
                    engine_id=engine_id,
                    cache_namespace="ns",
                    instance_id=engine_id,
                    chunk_size_bytes=PAGE,
                    pin_pools=False,
                    auto_connect=False,
                    **{"lookup_timeout_ms": LOOKUP_TIMEOUT_MS, **kwargs},
                ),
                rpc_timeout_s=1,
                reconnect_s=0.02,
            )
            clients.append(c)
            assert c.connect()
            return c

        return SimpleNamespace(env=env, ext=ext, gpu=gpu, client=client, raw=raw)

    yield make
    for gpu, clients in reversed(made):
        for client in reversed(clients):
            client.close()
        gpu.stop()
        assert gpu.teardown_failed is None


def put(c, keys=("k0", "k1", "k2")):
    handles = []
    for i, _ in enumerate(keys):
        handle = c.alloc(PAGE)
        handle.buf[:] = bytes([i + 1]) * PAGE
        handles.append(handle)
    assert c.batch_store(list(keys), handles) == [True] * len(keys)
    return handles


def read(c, keys):
    refs = c.batch_retrieve(keys)
    try:
        return [bytes(r.view) if r is not None else None for r in refs]
    finally:
        c.release_retrieved(refs)


def drain(w, *clients):
    for c in clients:
        assert c._hints.close(end_open=True)
    assert w.gpu.store._hints.close(end_open=True)


def actions(w):
    return [(m["action"], m["request"], len(r)) for _, m, r in w.ext.hints]


def memory_hint(w, request="r", ranges=(), action=HintAction.READ_HINT, conn=999):
    answers = []
    w.env.node.role.hint(
        conn, RemoteHintRequest(action, request, list(ranges)), answers.append
    )
    return answers[0]


def test_a_scheduler_hints_the_leading_hits_and_ends_the_hint(world):
    w = world()
    worker = w.client()
    handles = put(worker)
    scheduler = w.client(metadata_only=True, read_hints=True)
    scheduler.hint_read("r1", ["k0", "k2", "missing", "k1"])
    scheduler.end_read_hint("r1")
    drain(w, scheduler)
    assert actions(w) == [
        ("read_hint", "6:engine:0:r1", 2),
        ("read_hint_end", "6:engine:0:r1", 0),
    ]
    assert [r["offset"] for r in w.ext.hints[0][2]] == [
        handles[i].location.offset for i in (0, 2)
    ]
    assert read(worker, ["k0", "k2"]) == [b"\x01" * PAGE, b"\x03" * PAGE]
    assert not scheduler._rdma and not scheduler.pools.pool_ids()


def test_a_request_is_hinted_once_and_a_miss_hints_nothing(world):
    w = world()
    put(w.client(), ["k0"])
    c = w.client(metadata_only=True, read_hints=True)
    for _ in range(2):
        c.hint_read("r", ["k0"])
    c.hint_read("miss", ["absent", "k0"])
    c.end_read_hint("miss")
    drain(w, c)
    assert [a[0] for a in actions(w)].count("read_hint") == 1


def test_a_load_without_an_early_hint_is_hinted_as_it_starts(world):
    w = world()
    c = w.client(read_hints=True)
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    drain(w, c)
    assert [a[0] for a in actions(w)] == ["read_hint", "read_hint_end"]


@pytest.mark.parametrize("supported", [False, True])
def test_without_read_hints_or_an_extension_nothing_is_sent(world, supported):
    ext = Extension()
    ext.hint_actions = tuple(HintAction) if supported else ()
    w = world(ext)
    c = w.client(read_hints=not supported)
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    drain(w, c)
    assert not ext.hints


def test_the_memory_node_takes_a_hint_only_for_a_current_page(world):
    w = world()
    h = put(w.client(), ["k0"])[0].location
    assert memory_hint(w, ranges=[h]).status == Status.OK
    for changed in (
        dataclasses.replace(h, generation=0),
        dataclasses.replace(h, pool_id="other"),
        dataclasses.replace(h, allocation_id="other"),
        dataclasses.replace(h, offset=h.offset + PAGE),
    ):
        assert memory_hint(w, ranges=[changed]).status == Status.REJECTED


def test_a_hint_needs_a_page_some_memory_node_holds(world):
    w = world()
    c = w.client()
    loc = put(c, ["k0"])[0].location
    assert memory_hint(w, ranges=[loc]).status == Status.OK
    pool = w.env.node.role._regions.pop(loc.pool_id)
    try:
        assert memory_hint(w, ranges=[loc]).status == Status.REJECTED
    finally:
        w.env.node.role._regions[loc.pool_id] = pool


def test_a_probe_says_where_hits_are_only_when_asked(world):
    w = world()
    put(w.client(), ["k0"])
    c = w.client(metadata_only=True)
    key = Key("ns", "k0")
    assert c._server.probe([key])[0].location is None
    hit = c._server.probe([key], with_locations=True)[0]
    assert (
        hit.result == ItemResult.HIT and hit.location is not None and hit.pin_id is None
    )


def test_a_long_hint_is_split_into_messages_the_memory_node_takes(world, monkeypatch):
    w = world()
    put(w.client())
    monkeypatch.setattr(hints_module, "MAX_HINT_RANGES", 2)
    c = w.client(metadata_only=True, read_hints=True)
    c.hint_read("r", ["k0", "k1", "k2"])
    drain(w, c)
    assert [a[2] for a in actions(w) if a[0] == "read_hint"] == [2, 1]


def test_ends_are_kept_when_too_many_hints_wait(monkeypatch):
    entered, release = threading.Event(), threading.Event()
    sent = []

    def send(target, message):
        sent.append(message["action"])
        if message["action"] == "read_hint":
            entered.set()
            assert release.wait(3)
        return True

    monkeypatch.setattr(hints_module, "MAX_PENDING_HINTS", 1)
    q = MemoryHints(lambda keys: [("node", [{}])], send)
    try:
        q.hint("r", ["k"])
        assert entered.wait(3)
        q.hint("queued", ["k"])
        q.hint("dropped", ["k"])
        q.end("r")
    finally:
        release.set()
        assert q.close(end_open=True)
    assert (
        sent == ["read_hint", "read_hint", "read_hint_end", "read_hint_end"]
        and q._dropped == 1
    )


def test_hints_after_close_are_ignored(world):
    w = world()
    c = w.client(metadata_only=True, read_hints=True)
    c.close()
    c.hint_read("r", ["k0"])
    drain(w, c)
    assert not w.ext.hints


def test_the_extension_takes_a_hint_outside_the_node_locks(world):
    w = world()
    h = put(w.client(), ["k0"])[0].location
    acquired = []

    def hint(*args):
        def probe():
            with (
                w.env.node.role._extension_lock,
                w.env.ops._lock,
                w.env.parts.server._cv,
            ):
                acquired.append(True)

        t = threading.Thread(target=probe)
        t.start()
        t.join(1)
        assert not t.is_alive()

    w.ext.hint = hint
    assert memory_hint(w, ranges=[h]).status == Status.OK
    assert acquired == [True]


def test_a_connection_keeps_a_bounded_number_of_hint_requests_open(world):
    w = world(hint_requests_max=1)
    h = put(w.client(), ["k0"])[0].location
    assert memory_hint(w, "a", [h]).status == Status.OK
    assert memory_hint(w, "a", [h]).status == Status.OK
    assert memory_hint(w, "b", [h]).status == Status.REJECTED
    assert memory_hint(w, "a", action=HintAction.READ_HINT_END).status == Status.OK
    assert memory_hint(w, "b", [h]).status == Status.OK
    w.env.node.role.connection_closed(999)
    assert 999 not in w.env.node.role._hint_requests


def test_the_memory_node_refuses_too_many_or_malformed_ranges(world):
    w = world()
    h = put(w.client(), ["k0"])[0].location
    for ranges in (
        [h] * 4097,
        [dataclasses.replace(h, length=0)],
        [dataclasses.replace(h, offset=h.offset + PAGE - 1, length=2)],
    ):
        assert memory_hint(w, ranges=ranges).status == Status.REJECTED
    assert memory_hint(w, request="").status == Status.REJECTED
    assert memory_hint(w, ranges=[h] * 4096).status == Status.OK


def test_a_hint_for_a_region_going_back_is_refused(world):
    w = world()
    h = put(w.client(), ["k0"])[0].location
    with w.env.node.role._extension_lock:
        regions = w.env.node.role._regions.copy()
        w.env.node.role._regions.clear()
    try:
        assert memory_hint(w, ranges=[h]).status == Status.REJECTED
    finally:
        w.env.node.role._regions.update(regions)


def test_hint_lookups_run_beside_the_scheduler_lookups(world, monkeypatch):
    w = world()
    put(w.client(), ["k0"])
    c = w.client(metadata_only=True, read_hints=True)
    entered, release = threading.Event(), threading.Event()
    original = c._server.probe

    def probe(keys, *, with_locations=False):
        if with_locations:
            entered.set()
            assert release.wait(3)
        return original(keys, with_locations=with_locations)

    monkeypatch.setattr(c._server, "probe", probe)
    c.hint_read("r", ["k0"])
    try:
        assert entered.wait(3)
        assert c.batch_exists(["k0"]) == [True]
    finally:
        release.set()
        drain(w, c)


def test_the_oldest_open_hint_is_ended_past_the_limit(world, monkeypatch):
    w = world()
    put(w.client(), ["k0"])
    monkeypatch.setattr(hints_module, "MAX_OPEN_HINTS", 1)
    c = w.client(metadata_only=True, read_hints=True)
    c.hint_read("a", ["k0"])
    c.hint_read("b", ["k0"])
    drain(w, c)
    assert [a[:2] for a in actions(w)] == [
        ("read_hint", "6:engine:0:a"),
        ("read_hint", "6:engine:0:b"),
        ("read_hint_end", "6:engine:0:a"),
        ("read_hint_end", "6:engine:0:b"),
    ]


def test_a_page_given_back_is_forgotten_by_the_data_path(world):
    w = world()
    c = w.client()
    h = put(c, ["k0"])[0].location
    page = w.env.node.pools.find(h)
    from maru_common.storage_types import KeyLocation

    result = w.env.node.store.retire([page], [KeyLocation(Key("ns", "k0"), h)])
    assert result
    assert memory_hint(w, ranges=[h]).status == Status.REJECTED
    assert read(c, ["k0"]) == [None]


def test_a_store_hints_its_pages_before_its_writes(world):
    w = world(write_hints=True, write_wait_ms=0, hint_requests_max=1)
    c = w.client()
    handles = put(c)
    assert w.ext.hints and all(a[0] == "write_hint" for a in actions(w))
    offsets = [r["offset"] for _, _, ranges in w.ext.hints for r in ranges]
    assert offsets[:3] == [h.location.offset for h in handles]
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    assert not any(w.env.node.role._hint_requests.values())


def test_write_hints_go_only_where_asked_and_taken(world):
    ext = Extension()
    ext.hint_actions = ("read_hint", "read_hint_end")
    w = world(ext, write_hints=True)
    put(w.client(), ["k0"])
    assert not ext.hints


def test_a_worker_promotes_the_load_its_scheduler_hinted(world):
    w = world()
    c = w.client(read_promotes=True)
    put(c, ["k0"])
    scheduler = w.client(metadata_only=True, read_hints=True)
    scheduler.hint_read("r", ["k0"])
    wait_until(lambda: w.ext.hints)
    c.promote_read("r")
    wait_until(lambda: len(w.ext.hints) == 2)
    scheduler.end_read_hint("r")
    drain(w, scheduler, c)
    assert [a[0] for a in actions(w)] == ["read_hint", "read_promote", "read_hint_end"]
    assert len({a[1] for a in actions(w)}) == 1


@pytest.mark.parametrize("supported", [False, True])
def test_read_promotes_go_only_where_asked_and_taken(world, supported):
    ext = Extension()
    ext.hint_actions = ("read_promote",) if supported else ()
    w = world(ext)
    c = w.client(load_only=True, read_promotes=not supported)
    c.promote_read("r")
    drain(w, c)
    assert not ext.hints


def test_a_store_waits_for_its_pages_before_its_writes(world):
    w = world(write_hints=True, write_wait_ms=1000)
    w.ext.release.clear()
    c = w.client()
    h = c.alloc(PAGE)
    h.buf[:] = b"\x01" * PAGE
    stored = c.store_async(["k0"], [h])
    try:
        wait_until(lambda: w.ext.waited)
        assert not stored.done()
    finally:
        w.ext.release.set()
    assert stored.result(3) == [True] and actions(w)[0][0] == "write_wait"
    assert read(c, ["k0"]) == [b"\x01" * PAGE]


def test_a_wait_that_runs_out_still_writes(world):
    w = world(write_hints=True, write_wait_ms=10)
    w.ext.release.clear()
    c = w.client()
    put(c, ["k0"])
    assert w.ext.waited and read(c, ["k0"]) == [b"\x01" * PAGE]


def test_first_reserve_allows_writer_setup_plus_write_wait(world, monkeypatch):
    w = world(
        write_hints=True, write_wait_ms=2000, writer_setup_timeout_s=5, timeout_s=1
    )
    remote = w.gpu.store.remote
    call = remote.connection.call
    reserves = []

    def record(code, request, timeout):
        reply = call(code, request, timeout)
        if code == RemoteMessageType.RESERVE and reply.credits:
            reserves.append((request.hint, timeout, len(reply.credits)))
        return reply

    monkeypatch.setattr(remote.connection, "call", record)
    w.ext.release.clear()
    c = w.client()
    keys = ["k0", "k1", "k2", "k3"]
    put(c, keys)
    assert w.ext.waited and reserves[0] == (HintAction.WRITE_WAIT, 8, 4)
    w.ext.release.set()
    assert remote._wait_retry_at == 0
    put(c, ["next"])
    wait_until(
        lambda: any(
            (hint, timeout) == (HintAction.WRITE_WAIT, 5)
            for hint, timeout, _ in reserves[1:]
        )
    )
    assert read(c, keys) == [bytes([i + 1]) * PAGE for i in range(4)]
    assert not remote.connection.closed and w.gpu.ended is None


def test_a_waiting_store_holds_up_no_other_connection(world):
    w = world(write_hints=True, write_wait_ms=3000, timeout_s=5)
    w.ext.release.clear()
    c = w.client()
    h = c.alloc(PAGE)
    h.buf[:] = b"\x01" * PAGE
    stored = c.store_async(["k0"], [h])
    try:
        wait_until(lambda: w.ext.waited)
        other, _ = w.env.connect(node_id="other-gpu")
        from maru_common.remote_protocol import PingRequest

        assert (
            other.call(RemoteMessageType.PING, PingRequest(), 1.0).status == Status.OK
        )
        assert not stored.done()
    finally:
        w.ext.release.set()
    assert stored.result(3) == [True]


def test_reader_joins_during_a_followup_write_wait(world, monkeypatch):
    w = world(write_hints=True, write_wait_ms=3200, timeout_s=1)
    writer = w.client()
    put(writer, ["first"])
    remote = w.gpu.store.remote
    call = remote.connection.call
    replies = []

    def record(code, request, timeout):
        reply = call(code, request, timeout)
        if code in (RemoteMessageType.AGENTS, RemoteMessageType.RESERVE):
            replies.append((code, timeout, reply))
        return reply

    monkeypatch.setattr(remote.connection, "call", record)
    keys = ["k0", "k1", "k2", "k3"]
    w.ext.release.clear()
    try:
        pending = writer.store_async(keys, [writer.alloc(PAGE) for _ in keys])
        wait_until(lambda: len(w.ext.waited) == 2)
        reader = w.client(tp_rank=1, load_only=True)
        assert [(code, timeout, r.status) for code, timeout, r in replies] == [
            (RemoteMessageType.AGENTS, 1, Status.OK)
        ]
    finally:
        w.ext.release.set()
    assert pending.result(5) == [True] * len(keys)
    code, _, grant = replies[1]
    assert code == RemoteMessageType.RESERVE and grant.status == Status.OK
    assert len(grant.credits) == 4
    put(writer, ["next"])
    assert read(reader, ["next"]) == [b"\x01" * PAGE]
    assert not remote.connection.closed and w.gpu.ended is None


def test_first_write_wait_longer_than_ttl_returns_usable_credits(world, monkeypatch):
    w = world(write_hints=True, write_wait_ms=3300, writer_setup_timeout_s=1)
    monkeypatch.setattr(w.env.ops, "reserve_ttl_s", 1.5)
    w.ext.release.clear()
    writer = w.client()
    put(writer, ["first"])
    assert not w.ext.waited
    assert [a for a, _, _ in actions(w)] == ["write_hint"]
    assert read(writer, ["first"]) == [b"\x01" * PAGE]


@pytest.mark.parametrize("first_grant_waits", [False, True])
def test_busy_write_wait_still_grants_new_and_existing_writers(
    world, monkeypatch, first_grant_waits
):
    monkeypatch.setattr(
        "maru_storage_service.peer_ops.ThreadPoolExecutor",
        partial(ThreadPoolExecutor, max_workers=1),
    )
    w = world(
        write_hints=True, write_wait_ms=3000, writer_setup_timeout_s=2, timeout_s=1
    )
    conn, _ = w.env.connect()
    if not first_grant_waits:
        assert w.env.reserve().credits
    req = ReserveRequest(w.env.op(), 1, HintAction.WRITE_WAIT, 10000, domain=DOMAIN)
    req.op = dataclasses.replace(req.op, digest=op_digest(req))
    remote = w.gpu.store.remote
    call = remote.connection.call
    grants = []

    def record(code, request, timeout):
        reply = call(code, request, timeout)
        if code == RemoteMessageType.RESERVE and reply.credits:
            grants.append(
                (request.writer_setup_timeout_s, request.hint, len(reply.credits))
            )
        return reply

    monkeypatch.setattr(remote.connection, "call", record)
    held = []
    w.ext.release.clear()
    try:
        conn.submit(RemoteMessageType.RESERVE, req, held.append)
        wait_until(lambda: w.ext.waited)
        writer = w.client()
        keys = ["k0", "k1", "k2", "k3"]
        put(writer, keys)
        put(writer, ["next"])
        assert grants == [
            (2, HintAction.WRITE_WAIT, 4),
            (None, HintAction.WRITE_WAIT, 1),
        ]
        assert read(writer, ["next"]) == [b"\x01" * PAGE]
        assert not held and len(w.ext.waited) == 1
        assert sum(a == "write_hint" for a, _, _ in actions(w)) >= 2
        assert not remote.connection.closed and w.gpu.ended is None
    finally:
        w.ext.release.set()
    wait_until(lambda: held)
    assert held[0].status == Status.OK and len(held[0].credits) == 1


@pytest.mark.parametrize("end", ["grant", "cancel", "fence", "disconnect"])
def test_followup_write_wait_finishes_each_waiter_once(extension_env, end):
    ext = Extension()
    env = extension_env(ext)
    conn, _ = env.connect()
    assert env.reserve().credits
    req = ReserveRequest(env.op(), 1, HintAction.WRITE_WAIT, 5000, domain=DOMAIN)
    req.op = dataclasses.replace(req.op, digest=op_digest(req))
    replies = []
    ext.release.clear()
    try:
        for _ in range(2):
            conn.submit(RemoteMessageType.RESERVE, req, replies.append)
        wait_until(lambda: len(ext.waited) == 1)
        assert conn.call(RemoteMessageType.PING, PingRequest(), 1).status == Status.OK
        assert not replies
        if end == "cancel":
            cancel = CancelRequest(env.op(), reserve_seq=req.op.seq, domain=DOMAIN)
            assert env.send(conn, RemoteMessageType.CANCEL, cancel).freed == 1
        elif end == "fence":
            fence = FenceDomainRequest(env.op(), DOMAIN)
            assert (
                env.send(conn, RemoteMessageType.FENCE_DOMAIN, fence).result
                == FenceResult.SUCCESS
            )
        elif end == "disconnect":
            conn.close()
            wait_until(lambda: ext.closed_conns)
            assert DOMAIN not in env.parts._writers
            assert len(replies) == 2 and all(
                isinstance(r, ConnectionError) for r in replies
            )
            conn, _ = env.connect()
    finally:
        ext.release.set()
    replay = env.send(conn, RemoteMessageType.RESERVE, req)
    if end != "disconnect":
        assert replies == [replay, replay]
    assert len(ext.waited) == 1
    if end in ("fence", "disconnect"):
        assert replay.status == Status.REJECTED and replay.domain_fenced
    else:
        assert replay.status == Status.OK
    assert len(replay.credits) == (1 if end == "grant" else 0)


def test_followup_write_wait_must_fit_the_remaining_ttl(extension_env, monkeypatch):
    ext = Extension()
    env = extension_env(ext)
    conn, _ = env.connect()
    now = 100
    monkeypatch.setattr(env.ops, "_clock", lambda: now)
    monkeypatch.setattr(env.ops, "reserve_ttl_s", 5)
    assert env.reserve().credits
    writer = env.parts.writer

    def slow(domain):
        nonlocal now
        now += 3
        return writer(domain)

    monkeypatch.setattr(env.parts, "writer", slow)
    for wait_ms, expected_waits in [(2001, 0), (2000, 0), (1999, 1)]:
        req = ReserveRequest(env.op(), 1, HintAction.WRITE_WAIT, wait_ms, domain=DOMAIN)
        grant = env.send(conn, RemoteMessageType.RESERVE, req)
        assert grant.status == Status.OK and len(grant.credits) == 1
        assert len(ext.waited) == expected_waits
        assert (
            env.write(grant.credits, key=str(wait_ms)).items[0].result
            == ItemResult.ADDED
        )


def test_without_a_wait_the_store_sends_a_write_hint(world):
    w = world(write_hints=True, write_wait_ms=0)
    put(w.client(), ["k0"])
    assert actions(w)[0][0] == "write_hint" and not w.ext.waited


def test_the_memory_node_checks_a_write_wait(extension_env):
    ext = Extension()
    env = extension_env(ext)
    conn, _ = env.connect()
    for wait in (0, -1, 10001):
        req = ReserveRequest(env.op(), 1, HintAction.WRITE_WAIT, wait, domain=DOMAIN)
        assert env.send(conn, RemoteMessageType.RESERVE, req).credits
    assert not ext.hints
    req = ReserveRequest(env.op(), 1, HintAction.WRITE_WAIT, 1, domain=DOMAIN)
    assert env.send(conn, RemoteMessageType.RESERVE, req).credits
    assert len(ext.waited) == 1


@pytest.mark.parametrize("bad", [-1, 10001, 1.5, True, "50"])
def test_the_write_wait_is_bounded_in_the_node_config(world, bad):
    w = world()
    raw = w.raw
    raw["tiers"][0]["write_wait_ms"] = bad
    with pytest.raises(NodeConfigError, match="write_wait_ms"):
        parse_node_config(raw)


def test_a_store_whose_hint_fails_still_stores(world, monkeypatch):
    w = world(write_hints=True, write_wait_ms=1)

    def broken(*args):
        raise RuntimeError("hint unavailable")

    monkeypatch.setattr(w.ext, "hint", broken)
    c = w.client()
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]


def test_hint_code_that_raises_never_fails_a_transfer(world, monkeypatch):
    w = world()

    def broken(*args):
        raise RuntimeError("hint unavailable")

    monkeypatch.setattr(w.ext, "hint", broken)
    c = w.client(read_hints=True)
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    drain(w, c)
    assert c.storage_connected and not c._stopped.is_set()
    assert not any(w.env.node.role._hint_requests.values())


def test_hints_reuse_the_key_the_control_path_read_at_start(world, monkeypatch):
    w = world()
    put(w.client(), ["k0"])

    def broken(*args):
        raise AssertionError("key reopened")

    monkeypatch.setattr("maru_storage_service.gpu.remote.load_key", broken)
    c = w.client(metadata_only=True, read_hints=True)
    c.hint_read("r", ["k0"])
    drain(w, c)
    assert actions(w)[0][0] == "read_hint"


def test_a_memory_node_whose_wait_timed_out_is_not_asked_again_for_a_while(world):
    w = world(write_hints=True, write_wait_ms=1)
    w.ext.release.clear()
    writer = w.client()
    remote = w.gpu.store.remote
    assert remote._wait_retry_at == 0
    put(writer, ["a", "b", "c", "d"])
    put(writer, ["next"])
    wait_until(lambda: remote._wait_retry_at > 0)
    assert remote._wait_retry_at > time.monotonic()
    assert remote.reserve_hint() == HintAction.WRITE_HINT


def test_a_hint_connection_that_raises_does_not_end_the_run(world, monkeypatch):
    w = world()
    put(w.client(), ["k0"])
    conn = w.gpu.store.remote.connection
    original = conn.call

    def call(code, *args):
        if code == RemoteMessageType.HINT:
            raise TimeoutError("hint late")
        return original(code, *args)

    monkeypatch.setattr(conn, "call", call)
    c = w.client(metadata_only=True, read_hints=True)
    c.hint_read("r", ["k0"])
    drain(w, c)
    assert not conn.closed and w.gpu.ended is None


def test_engine_request_ids_are_isolated_and_write_actions_are_rejected(world):
    w = world()
    put(w.client(), ["k0"])
    for engine in ("one", "two"):
        c = w.client(engine, metadata_only=True, read_hints=True)
        c.hint_read("r", ["k0"])
        assert c._hints.close(end_open=True)
    assert w.gpu.store._hints.close(end_open=True)
    assert {a[1] for a in actions(w)} == {"3:one:0:r", "3:two:0:r"}
    c = w.client(metadata_only=True)
    response = c._storage.request(
        NodeMessageType.HINT, HintRequest(HintAction.WRITE_HINT, "r"), 1
    )
    assert response.status == Status.REJECTED


def test_a_stopped_worker_sends_no_promote(world):
    w = world()
    c = w.client(load_only=True, read_promotes=True)
    c._stopped.set()
    try:
        c.promote_read("r")
        drain(w, c)
        assert not w.ext.hints
    finally:
        c._stopped.clear()


def test_hint_capability_is_required_on_the_uds_connection(world):
    w = world()
    c = w.client(metadata_only=True)
    rec = w.gpu.store.workers._probes[c.identity.incarnation]
    rec.capabilities = frozenset()
    assert (
        c._storage.request(
            NodeMessageType.HINT, HintRequest(HintAction.READ_PROMOTE, "r"), 1
        ).status
        == Status.REJECTED
    )


def test_malformed_uds_hint_ranges_are_rejected_before_relay(world):
    w = world()
    location = put(w.client(), ["k0"])[0].location
    c = w.client(metadata_only=True)
    good = dataclasses.asdict(location)
    malformed = [
        "invalid",
        ["invalid"],
        [{"pool_id": "missing-fields"}],
        [{**good, "offset": True}],
        [{**good, "offset": "0"}],
        [{**good, "length": None}],
    ]
    for ranges in malformed:
        response = c._storage.request(
            NodeMessageType.HINT,
            {
                "action": "read_hint",
                "request": "r",
                "ranges": ranges,
            },
            1,
        )
        assert response.status == Status.REJECTED
    assert not w.ext.hints


def test_slow_read_hint_does_not_delay_the_ack_or_worker_read(world):
    w = world()
    worker = w.client()
    location = put(worker, ["k0"])[0].location
    scheduler = w.client(metadata_only=True)
    entered, release = threading.Event(), threading.Event()

    def hint(*args):
        entered.set()
        assert release.wait(3)

    w.ext.hint = hint
    try:
        response = scheduler._storage.request(
            NodeMessageType.HINT, HintRequest(HintAction.READ_HINT, "r", [location]), 1
        )
        assert response.status == Status.OK and entered.wait(1)
        assert read(worker, ["k0"]) == [b"\x01" * PAGE]
        assert not release.is_set()
    finally:
        release.set()
        drain(w, scheduler)


@pytest.mark.parametrize("explicit_ping", [False, True])
def test_slow_read_hint_keeps_control_and_the_run_alive(
    world, monkeypatch, explicit_ping
):
    w = world()
    worker = w.client()
    put(worker, ["k0"])
    scheduler = w.client(metadata_only=True, read_hints=True)
    remote = w.gpu.store.remote
    entered, release, pinged = (threading.Event() for _ in range(3))
    original = remote.call
    pings = []

    def call(code, *args, **kwargs):
        answer = original(code, *args, **kwargs)
        if entered.is_set() and code == RemoteMessageType.PING:
            pings.append(answer.status)
            if len(pings) >= 2:
                pinged.set()
        return answer

    def hint(*args):
        entered.set()
        release.wait(10)

    monkeypatch.setattr(remote, "call", call)
    monkeypatch.setattr(w.ext, "hint", hint)
    try:
        scheduler.hint_read("r", ["k0"])
        assert entered.wait(10)
        if explicit_ping:
            with remote.lock:
                assert (
                    remote.call(RemoteMessageType.PING, PingRequest()).status
                    == Status.OK
                )
        assert pinged.wait(4)
        assert pings == [Status.OK] * len(pings)
        assert read(worker, ["k0"]) == [b"\x01" * PAGE]
        writer = w.client("writer")
        put(writer, ["k1"])
        assert read(writer, ["k1"]) == [b"\x01" * PAGE]
        assert not release.is_set()
        assert not remote.connection.closed and w.gpu.ended is None
    finally:
        release.set()
        drain(w, scheduler)


def test_a_worker_hints_each_read_batch_it_posts(world):
    w = world()
    c = w.client(read_batch_hints=True)
    handles = put(c)
    assert read(c, ["k2", "k0"]) == [b"\x03" * PAGE, b"\x01" * PAGE]
    assert read(c, ["k1"]) == [b"\x02" * PAGE]
    drain(w, c)
    got = actions(w)
    assert [(a, n) for a, _, n in got] == [
        ("read_batch_hint", 2),
        ("read_hint_end", 0),
        ("read_batch_hint", 1),
        ("read_hint_end", 0),
    ]
    assert got[0][1] == got[1][1] != got[2][1] == got[3][1]
    assert [r["offset"] for r in w.ext.hints[0][2]] == [
        handles[i].location.offset for i in (2, 0)
    ]


def test_a_read_batch_is_hinted_apart_from_the_request_it_belongs_to(world):
    w = world()
    c = w.client(read_promotes=True, read_batch_hints=True)
    put(c)
    scheduler = w.client(metadata_only=True, read_hints=True)
    scheduler.hint_read("r", ["k0", "k1", "k2"])
    wait_until(lambda: w.ext.hints)
    c.promote_read("r")
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    scheduler.end_read_hint("r")
    drain(w, scheduler, c)
    got = actions(w)
    assert [(a, n) for a, _, n in got if a.startswith("read_") and n] == [
        ("read_hint", 3),
        ("read_batch_hint", 1),
    ]
    request = got[0][1]
    batch = next(r for a, r, _ in got if a == "read_batch_hint")
    assert batch != request
    assert ("read_promote", request, 0) in got
    assert ("read_hint_end", batch, 0) in got


@pytest.mark.parametrize("option", [None, "read_promotes"])
def test_a_worker_hints_no_batch_without_read_batch_hints(world, option):
    w = world()
    c = w.client(**({option: True} if option else {}))
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    drain(w, c)
    assert not w.ext.hints


class NoBatchExtension(Extension):
    hint_actions = tuple(a for a in HintAction if a != HintAction.READ_BATCH_HINT)


def test_read_batch_hints_stay_off_the_relay_unless_the_extension_takes_them(
    world, monkeypatch
):
    w = world(NoBatchExtension())
    relayed = []
    hint_ranges = w.gpu.store._hints.hint_ranges

    def record(request_id, groups, **kwargs):
        relayed.append(kwargs)
        hint_ranges(request_id, groups, **kwargs)

    monkeypatch.setattr(w.gpu.store._hints, "hint_ranges", record)
    c = w.client(read_batch_hints=True)
    put(c, ["k0"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    drain(w, c)
    assert not relayed
    assert not w.ext.hints


class WriteEndExtension(Extension):
    hint_actions = (*tuple(HintAction), "write_hint_end")


def test_a_write_hint_ends_after_the_writes_it_named(world):
    w = world(WriteEndExtension(), write_hints=True, write_wait_ms=0)
    c = w.client()
    handles = put(c, ["k0", "k1"])
    wait_until(lambda: any(a[0] == "write_hint_end" for a in actions(w)))
    got = actions(w)
    hinted = [r for a, r, _ in got if a == "write_hint"]
    ends = [(r, n) for a, r, n in got if a == "write_hint_end"]
    assert ends and all(n == 0 for _, n in ends)  # an end has no ranges
    assert {r for r, _ in ends} <= set(hinted)
    for request, _ in ends:
        assert got.index(("write_hint_end", request, 0)) > next(
            i for i, a in enumerate(got) if a[:2] == ("write_hint", request)
        )
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    # Written pages are forgotten; credits still at hand stay hinted
    kept = {location for location, _ in w.env.node.role._write_hinted.pages.values()}
    assert not kept & {h.location for h in handles}


def test_write_hint_ends_go_only_to_an_extension_that_takes_them(world):
    w = world(write_hints=True, write_wait_ms=0)
    c = w.client()
    put(c, ["k0", "k1"])
    assert read(c, ["k0"]) == [b"\x01" * PAGE]
    assert not any(a[0] == "write_hint_end" for a in actions(w))
    assert not w.env.node.role.write_ends


def test_a_cancel_ends_the_write_hint_of_the_pages_it_returns(extension_env):
    ext = WriteEndExtension()
    env = extension_env(ext)
    conn, _ = env.connect()
    assert env.reserve().credits
    req = ReserveRequest(env.op(), 2, HintAction.WRITE_HINT, 0, domain=DOMAIN)
    assert len(env.send(conn, RemoteMessageType.RESERVE, req).credits) == 2
    token = f"{req.op.origin}:{req.op.seq}"
    wait_until(lambda: ("write_hint", token) in hint_names(ext))
    cancel = CancelRequest(env.op(), reserve_seq=req.op.seq, domain=DOMAIN)
    assert env.send(conn, RemoteMessageType.CANCEL, cancel).freed == 2
    wait_until(lambda: ("write_hint_end", token) in hint_names(ext))
    assert hint_names(ext).count(("write_hint_end", token)) == 1
    assert not env.node.role._write_hinted.pages


def hint_names(ext):
    return [(m["action"], m["request"]) for _, m, _ in ext.hints]


def page(offset, generation=1):
    return SimpleNamespace(pool_id="p", offset=offset, generation=generation)


def write_end_node():
    from maru_storage_service.memory import service as memory_service

    node = memory_service.MemoryNode()
    node.extension = WriteEndExtension()
    node.write_ends = True
    node.run = SimpleNamespace(node_epoch="e")
    node._ranges = lambda credits: []
    return node


def write_hint(node, seq, credits, conn=7):
    request = SimpleNamespace(
        hint=HintAction.WRITE_HINT, op=SimpleNamespace(origin="o", seq=seq), wait_ms=0
    )
    node.reserve_hint(conn, request, credits)


def test_the_write_hinted_pages_a_connection_keeps_are_bounded(monkeypatch):
    from maru_storage_service.memory import service as memory_service

    monkeypatch.setattr(memory_service, "MAX_WRITE_HINTED_PAGES", 2)
    node = write_end_node()
    a, b, c = page(0), page(1), page(2)
    write_hint(node, 1, [a, b, c])
    assert list(node._write_hinted.pages) == [("p", 1), ("p", 2)]
    node.write_end(7, [a, b, c])
    assert hint_names(node.extension) == [
        ("write_hint", "o:1"),
        ("write_hint_end", "o:1"),
    ]
    write_hint(node, 2, [a])
    node.connection_closed(7)
    assert not node._write_hinted.pages and not node._write_hinted.requests
    assert hint_names(node.extension)[-1] == ("write_hint", "o:2")  # no end


def test_a_page_credited_again_ends_the_write_hint_it_left():
    # Its old credit came back without a WRITE_DONE (reserve TTL)
    node = write_end_node()
    write_hint(node, 1, [page(0), page(1)])
    write_hint(node, 2, [page(0, generation=2)])
    assert ("write_hint_end", "o:1") not in hint_names(node.extension)
    write_hint(node, 3, [page(1, generation=2)])
    assert hint_names(node.extension)[-2:] == [
        ("write_hint", "o:3"),
        ("write_hint_end", "o:1"),
    ]
    # A WRITE_DONE of the old credit matches nothing
    node.write_end(7, [page(0)])
    assert hint_names(node.extension)[-1] == ("write_hint_end", "o:1")
    node.write_end(7, [page(0, generation=2)])
    assert hint_names(node.extension)[-1] == ("write_hint_end", "o:2")
    assert set(node._write_hinted.requests) == {(7, "o:3")}


def test_a_page_credited_on_another_connection_ends_the_write_hint_it_left():
    node = write_end_node()
    write_hint(node, 1, [page(0)], conn=7)
    write_hint(node, 2, [page(0, generation=2)], conn=8)
    ends = [(c, m["request"]) for c, m, _ in node.extension.hints]
    assert ends[-1] == (7, "o:1")  # on the connection the write hint came on
    assert node.extension.hints[-1][1]["action"] == "write_hint_end"
    assert set(node._write_hinted.requests) == {(8, "o:2")}


@pytest.mark.parametrize("kind", ["dram", "remote"])
def test_deadline_applies_only_on_ssd_nodes(request, monkeypatch, kind):
    from contextlib import ExitStack
    from unittest.mock import Mock

    from maru_common.protocol import MessageType
    from maru_handler.handler import MaruHandler
    from tests.unit import ms_node_helpers
    from tests.unit.ms_node_helpers import MetadataServer, start_node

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
            if kind == "dram":
                client.want_credit(1)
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
