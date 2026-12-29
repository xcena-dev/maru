# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""A failed MaruHandler.connect() against a local ZMQ server."""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from unittest.mock import patch

import pytest
from connect_faults import STATS_FAULTS, open_rpc_clients, stats_thread_fails

from maru import MaruConfig, MaruHandler
from maru_handler.memory import DaxMapper, OwnedRegionManager, mapper
from maru_handler.rpc_client import RpcClient
from maru_handler.rpc_client_base import RpcClientBase
from maru_server import MaruServer

CHUNK = 4096


class Server:
    """A MaruServer, one region of another owner, and what handlers did."""

    def __init__(self, url, observer, open_rpcs):
        self.url = url
        self.open_rpcs = open_rpcs
        self._observer = observer
        self.other = observer.request_alloc("other", CHUNK).handle.region_id
        self.returned = []
        self.reported = threading.Event()
        self.mapped = set()
        self._threads = set(threading.enumerate())

    def handler(self, **options):
        options = {"server_url": self.url, "enable_stats": True, **options}
        return MaruHandler(
            MaruConfig(
                instance_id="worker",
                pool_size=CHUNK,
                chunk_size_bytes=CHUNK,
                **options,
            )
        )

    def regions(self):
        reply = self._observer.list_allocations()
        assert reply.success
        return [handle.region_id for handle in reply.allocations]

    def assert_clean(self):
        assert self.regions() == [self.other]
        assert self.mapped == set()
        assert self.open_rpcs == set()
        started = set(threading.enumerate()) - self._threads
        names = {thread.name for thread in started}
        assert not names & {"stats-flusher", "rpc-asyncio"}


@pytest.fixture
def server(server_thread, monkeypatch):
    monkeypatch.delenv("MARU_STAT", raising=False)
    monkeypatch.delenv("MARU_EAGER_MAP", raising=False)
    url = server_thread.address
    with RpcClient(url) as observer, open_rpc_clients() as open_rpcs:
        server = Server(url, observer, open_rpcs)

        def spy(cls, name, note):
            original = getattr(cls, name)

            def call(self, *args, **kwargs):
                note(self, *args, **kwargs)
                return original(self, *args, **kwargs)

            monkeypatch.setattr(cls, name, call)

        spy(
            MaruServer,
            "return_alloc",
            lambda _, instance_id, region_id: server.returned.append(region_id),
        )
        spy(MaruServer, "report_stats", lambda *_: server.reported.set())
        shm = mapper.MaruShmClient
        spy(shm, "mmap", lambda _, handle, prot: server.mapped.add(handle.region_id))
        spy(shm, "munmap", lambda _, handle: server.mapped.remove(handle.region_id))
        yield server


each_rpc = pytest.mark.parametrize(
    "use_async_rpc", [False, True], ids=["sync", "async"]
)
each_fault = pytest.mark.parametrize("fault", STATS_FAULTS)


@each_rpc
@each_fault
def test_failed_connect_leaves_nothing_behind(server, use_async_rpc, fault):
    handler = server.handler(use_async_rpc=use_async_rpc)
    with fault():
        assert handler.connect() is False
    assert not handler.connected
    assert not handler.healthcheck()
    assert handler.get_owned_region_ids() == []
    with pytest.raises(RuntimeError, match="Not connected"):
        handler.alloc(4)
    server.assert_clean()

    handler.close()
    handler.close()
    assert len(server.returned) == 1
    server.assert_clean()


@each_rpc
@each_fault
@pytest.mark.parametrize("close_first", [False, True])
def test_same_handler_connects_after_a_failure(
    server, use_async_rpc, fault, close_first
):
    handler = server.handler(use_async_rpc=use_async_rpc)
    with fault():
        assert not handler.connect()
    if close_first:
        handler.close()

    assert handler.connect()
    assert handler.connected
    assert handler.healthcheck()
    (region,) = handler.get_owned_region_ids()
    assert sorted(server.regions()) == sorted([server.other, region])
    assert server.mapped == {server.other, region}
    handler.alloc(4).buf.release()
    assert server.reported.wait(10)

    handler.close()
    assert server.returned[1:] == [region]
    assert server.returned[0] != region
    server.assert_clean()


def _visible_state(handler, region):
    return {
        "connected": handler.connected,
        "healthcheck": handler.healthcheck(),
        "owned ids": handler.get_owned_region_ids(),
        "owned manager": handler.owned_region_manager is not None,
        "allocator": handler.allocator is not None,
        "pool handle": handler.pool_handle is not None,
        "mapper": handler.mapper is not None,
        "mapped": handler.is_region_mapped(region),
        "device": handler.get_region_dax_path(region) is not None,
        "pages": handler.get_region_page_count(region),
        "view": handler.get_buffer_view(region, 0, 4) is not None,
    }


def test_handler_refuses_work_until_setup_ends(server):
    handler = server.handler()
    unconnected = _visible_state(handler, server.other)
    assert not any(unconnected.values())
    seen = []
    start = threading.Thread.start

    def observe(thread):
        if thread.name == "stats-flusher":
            with pytest.raises(RuntimeError, match="Not connected"):
                handler.alloc(4)
            assert len(server.mapped) == 2
            seen.extend(_visible_state(handler, region) for region in server.mapped)
        start(thread)

    with patch.object(threading.Thread, "start", observe):
        assert handler.connect()
    assert seen == [unconnected] * 2
    (region,) = handler.get_owned_region_ids()
    for mapped in (region, server.other):
        assert all(_visible_state(handler, mapped).values())
    handler.close()
    server.assert_clean()


@contextmanager
def _connecting(server, handler):
    """``connect()`` on another thread, waiting inside its eager mapping."""
    mapping, proceed = threading.Event(), threading.Event()
    mmap = mapper.MaruShmClient.mmap

    def pause(client, handle, prot):
        if handle.region_id == server.other:
            mapping.set()
            assert proceed.wait(10)
        return mmap(client, handle, prot)

    with (
        patch.object(mapper.MaruShmClient, "mmap", pause),
        ThreadPoolExecutor(max_workers=3) as pool,
    ):
        connecting = pool.submit(handler.connect)
        assert mapping.wait(10)
        yield pool, connecting, proceed


def test_close_during_connect_waits_and_closes(server):
    handler = server.handler()
    with _connecting(server, handler) as (pool, connecting, proceed):
        closing = pool.submit(handler.close)
        with pytest.raises(TimeoutError):
            closing.result(timeout=0.3)
        proceed.set()
        assert connecting.result(timeout=10)
        closing.result(timeout=10)
    assert not handler.connected
    assert len(server.returned) == 1
    server.assert_clean()


def test_concurrent_connects_make_one_connection(server):
    handler = server.handler()
    with _connecting(server, handler) as (pool, connecting, proceed):
        second = pool.submit(handler.connect)
        with pytest.raises(TimeoutError):
            second.result(timeout=0.3)
        proceed.set()
        assert connecting.result(timeout=10) and second.result(timeout=10)
    (region,) = handler.get_owned_region_ids()
    assert sorted(server.regions()) == sorted([server.other, region])
    handler.close()
    assert server.returned == [region]
    server.assert_clean()


def test_region_callback_registered_during_connect_hears_the_region(server):
    handler = server.handler()
    heard = []
    with _connecting(server, handler) as (pool, connecting, proceed):
        registering = pool.submit(
            handler.set_on_region_added, lambda *region: heard.append(region)
        )
        with pytest.raises(TimeoutError):
            registering.result(timeout=0.3)
        assert heard == []
        proceed.set()
        assert connecting.result(timeout=10)
        registering.result(timeout=10)
    (region,) = handler.get_owned_region_ids()
    assert heard == [(region, 1)]
    handler.close()
    server.assert_clean()


@pytest.mark.parametrize("replaced", [False, True], ids=["unregistered", "replaced"])
def test_region_callback_dropped_during_connect_stays_silent(server, replaced):
    handler = server.handler()
    heard = []

    def register(pool, name):
        def callback(region, pages):
            heard.append(name)

        registering = pool.submit(handler.set_on_region_added, callback)
        while handler._on_region_added is not callback:
            assert not registering.done()
        return registering

    with _connecting(server, handler) as (pool, connecting, proceed):
        registering = [register(pool, "first")]
        if replaced:
            registering.append(register(pool, "second"))
        else:
            handler.set_on_region_added(None)
        proceed.set()
        assert connecting.result(timeout=10)
        for registered in registering:
            registered.result(timeout=10)
    assert heard == (["second"] if replaced else [])
    handler.close()
    server.assert_clean()


def test_region_callback_can_call_connect_while_another_thread_closes(server):
    handler = server.handler()
    assert handler.connect()
    initial = handler.get_owned_region_ids()
    handler.alloc(4).buf.release()
    results = []

    def on_region_added(region, pages):
        if region in initial:
            return
        closing.start()
        while handler.healthcheck():  # False once close() has begun
            assert closing.is_alive()
        results.append(handler.connect())

    # Daemon threads, so that a deadlock fails this test and not the whole run.
    closing = threading.Thread(target=handler.close, daemon=True)
    allocating = threading.Thread(
        target=lambda: handler.alloc(4).buf.release(), daemon=True
    )
    handler.set_on_region_added(on_region_added)
    allocating.start()
    allocating.join(10)
    assert results == [True]
    closing.join(10)
    assert not closing.is_alive() and not handler.connected
    assert len(server.returned) == 2
    server.assert_clean()


@contextmanager
def _interrupt_eager_mapping(server):
    mmap = mapper.MaruShmClient.mmap

    def interrupt(client, handle, prot):
        if handle.region_id == server.other:
            raise KeyboardInterrupt
        return mmap(client, handle, prot)

    with patch.object(mapper.MaruShmClient, "mmap", interrupt):
        yield


@contextmanager
def _interrupt_running_stats_thread(server):
    start = threading.Thread.start

    def interrupt(thread):
        start(thread)
        if thread.name == "stats-flusher":
            raise KeyboardInterrupt

    with patch.object(threading.Thread, "start", interrupt):
        yield


@each_rpc
@pytest.mark.parametrize(
    "interrupt", [_interrupt_eager_mapping, _interrupt_running_stats_thread]
)
def test_interrupted_connect_leaves_nothing_behind(server, use_async_rpc, interrupt):
    handler = server.handler(use_async_rpc=use_async_rpc)
    with interrupt(server), pytest.raises(KeyboardInterrupt):
        handler.connect()
    assert not handler.connected
    assert len(server.returned) == 1
    server.assert_clean()

    assert handler.connect()
    assert handler.healthcheck()
    handler.close()
    assert len(server.returned) == 2
    server.assert_clean()


@pytest.mark.parametrize(
    ("owner", "step", "left"),
    [
        (OwnedRegionManager, "close", None),
        (RpcClientBase, "return_alloc", "region"),
        (DaxMapper, "close", "mapping"),
    ],
)
def test_cleanup_continues_after_a_failed_step(
    server, monkeypatch, caplog, owner, step, left
):
    monkeypatch.setattr(logging.getLogger("maru_handler"), "propagate", True)
    handler = server.handler()

    def broken(*args, **kwargs):
        raise RuntimeError("broken step")

    with stats_thread_fails(), patch.object(owner, step, broken):
        assert handler.connect() is False
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any(r.exc_info and "broken step" in str(r.exc_info[1]) for r in warnings)
    assert not handler.connected
    assert server.open_rpcs == set()
    assert (server.regions() != [server.other]) == (left == "region")
    assert (server.mapped != set()) == (left == "mapping")
    handler.close()


def test_unanswered_return_is_reported_and_not_repeated(server, monkeypatch, caplog):
    monkeypatch.setattr(logging.getLogger("maru_handler"), "propagate", True)
    return_alloc = MaruServer.return_alloc

    def slow(self, instance_id, region_id):
        time.sleep(1.5)
        return return_alloc(self, instance_id, region_id)

    monkeypatch.setattr(MaruServer, "return_alloc", slow)
    handler = server.handler(timeout_ms=1000)
    with stats_thread_fails():
        assert handler.connect() is False
    handler.close()
    server.assert_clean()
    (region,) = server.returned
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(f"region {region}" in text for text in warnings)


def test_plugins_hear_on_close_only_for_a_finished_connect(server):
    class Plugin:
        closed = 0

        def on_close(self, handler):
            self.closed += 1

    plugin = Plugin()
    with patch("maru_handler.handler.load_handler_plugins", return_value=[plugin]):
        handler = server.handler()
    with stats_thread_fails():
        assert not handler.connect()
    handler.close()
    assert plugin.closed == 0
    assert handler.connect()
    handler.close()
    assert plugin.closed == 1


def test_statistics_use_the_trimmed_server_url(server):
    handler = server.handler(server_url=f" {server.url} ")
    assert handler.connect()
    handler.alloc(4).buf.release()
    assert server.reported.wait(10)
    handler.close()
    server.assert_clean()
