# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA
"""Unit tests for RpcHandlerMixin to achieve 100% coverage."""

import errno

import pytest

from maru_common import MessageType
from maru_server.rpc_handler_mixin import RpcHandlerMixin
from maru_server.server import MaruServer
from maru_shm.client import RegionError
from maru_shm.types import AccessType


class MockRequest:
    """Mock request object for testing handlers."""

    def __init__(self, **kwargs):
        for key, value in kwargs.items():
            setattr(self, key, value)


class ConcreteHandler(RpcHandlerMixin):
    """Concrete class using the mixin for testing."""

    def __init__(self, server):
        self._server = server


class TestRpcHandlerMixin:
    """Test RpcHandlerMixin dispatch and all handler methods."""

    def _make_handler(self):
        server = MaruServer()
        handler = ConcreteHandler(server)
        return handler, server

    def test_get_handlers_cached(self):
        """_get_handlers builds dict once and caches it."""
        handler, _ = self._make_handler()
        h1 = handler._get_handlers()
        h2 = handler._get_handlers()
        assert h1 is h2

    def test_handle_message_unknown_type(self):
        """_handle_message returns error for unknown type."""
        handler, _ = self._make_handler()
        resp = handler._handle_message(99999, {})
        assert "error" in resp
        assert "Unknown message type" in resp["error"]

    def test_handle_message_valid_dispatch(self):
        """_handle_message dispatches to correct handler (line 52)."""
        handler, _ = self._make_handler()
        resp = handler._handle_message(MessageType.HEARTBEAT.value, {})
        assert resp == {}

    def test_handle_request_alloc_success(self):
        handler, server = self._make_handler()
        req = MockRequest(instance_id="inst1", size=4096, dax_path="")
        resp = handler._handle_request_alloc(req)
        assert resp["success"] is True
        assert "handle" in resp

    def test_handle_request_alloc_failure(self, monkeypatch):
        handler, server = self._make_handler()
        monkeypatch.setattr(
            server._allocation_manager,
            "allocate",
            lambda instance_id, size, dax_path="": None,
        )
        req = MockRequest(instance_id="inst1", size=4096, dax_path="")
        resp = handler._handle_request_alloc(req)
        assert resp["success"] is False
        assert resp["error"] == "Allocation failed"

    def test_handle_return_alloc(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        req = MockRequest(instance_id="inst1", region_id=handle.region_id)
        resp = handler._handle_return_alloc(req)
        assert resp["success"] is True

    def test_handle_list_allocations(self):
        handler, server = self._make_handler()
        server.request_alloc("inst1", 4096)
        req = MockRequest(exclude_instance_id=None)
        resp = handler._handle_list_allocations(req)
        assert resp["success"] is True
        assert len(resp["allocations"]) >= 1

    def test_handle_list_allocations_with_exclude(self):
        handler, server = self._make_handler()
        server.request_alloc("inst1", 4096)
        req = MockRequest(exclude_instance_id="inst1")
        resp = handler._handle_list_allocations(req)
        assert resp["success"] is True
        assert len(resp["allocations"]) == 0

    def test_handle_register_kv(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        req = MockRequest(
            key="100", region_id=handle.region_id, kv_offset=0, kv_length=256
        )
        resp = handler._handle_register_kv(req)
        assert resp["success"] is True
        assert resp["is_new"] is True

    def test_handle_lookup_kv_found(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        server.register_kv(
            key="100", region_id=handle.region_id, kv_offset=0, kv_length=256
        )
        req = MockRequest(key="100")
        resp = handler._handle_lookup_kv(req)
        assert resp["found"] is True
        assert "handle" in resp

    def test_handle_lookup_kv_not_found(self):
        handler, _ = self._make_handler()
        req = MockRequest(key="99999")
        resp = handler._handle_lookup_kv(req)
        assert resp["found"] is False

    def test_handle_exists_kv(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        server.register_kv(
            key="100", region_id=handle.region_id, kv_offset=0, kv_length=256
        )
        req = MockRequest(key="100")
        resp = handler._handle_exists_kv(req)
        assert resp["exists"] is True

    def test_handle_delete_kv(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        server.register_kv(
            key="100", region_id=handle.region_id, kv_offset=0, kv_length=256
        )
        req = MockRequest(key="100")
        resp = handler._handle_delete_kv(req)
        assert resp["success"] is True

    def test_handle_batch_register_kv(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        entries = [
            MockRequest(
                key="200", region_id=handle.region_id, kv_offset=0, kv_length=128
            ),
            MockRequest(
                key="201", region_id=handle.region_id, kv_offset=128, kv_length=128
            ),
        ]
        req = MockRequest(entries=entries)
        resp = handler._handle_batch_register_kv(req)
        assert resp["success"] is True
        assert len(resp["results"]) == 2

    def test_handle_batch_lookup_kv_mixed(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        server.register_kv(
            key="300", region_id=handle.region_id, kv_offset=0, kv_length=128
        )
        req = MockRequest(keys=["300", "999"])
        resp = handler._handle_batch_lookup_kv(req)
        assert len(resp["entries"]) == 2
        assert resp["entries"][0]["found"] is True
        assert resp["entries"][1]["found"] is False

    def test_handle_batch_exists_kv(self):
        handler, server = self._make_handler()
        handle = server.request_alloc("inst1", 4096)
        server.register_kv(
            key="400", region_id=handle.region_id, kv_offset=0, kv_length=128
        )
        req = MockRequest(keys=["400", "999"])
        resp = handler._handle_batch_exists_kv(req)
        assert resp["results"] == [True, False]

    def test_handle_get_stats(self):
        handler, _ = self._make_handler()
        resp = handler._handle_get_stats({})
        assert "kv_manager" in resp
        assert "allocation_manager" in resp

    def test_handle_heartbeat(self):
        handler, _ = self._make_handler()
        resp = handler._handle_heartbeat({})
        assert resp == {}

    def test_all_message_types_dispatched(self):
        """Verify all MessageType values are in the handler dispatch table."""
        handler, _ = self._make_handler()
        handlers = handler._get_handlers()
        expected_types = [
            MessageType.REQUEST_ALLOC,
            MessageType.RETURN_ALLOC,
            MessageType.LIST_ALLOCATIONS,
            MessageType.REGISTER_KV,
            MessageType.LOOKUP_KV,
            MessageType.EXISTS_KV,
            MessageType.DELETE_KV,
            MessageType.BATCH_REGISTER_KV,
            MessageType.BATCH_LOOKUP_KV,
            MessageType.BATCH_EXISTS_KV,
            MessageType.GET_STATS,
            MessageType.HEARTBEAT,
        ]
        for msg_type in expected_types:
            assert msg_type.value in handlers


@pytest.mark.parametrize("mode", [None, AccessType.LOCAL, AccessType.FD])
def test_handshake_advertises_fd_replay_and_preserves_errno(
    tmp_path, monkeypatch, mode
):
    from maru_server import allocation_manager

    client = allocation_manager.MaruShmClient
    monkeypatch.setattr(client, "allocation_mode", lambda self: mode)
    address = f"unix:{tmp_path}/rm.sock"
    server = MaruServer(rm_address=address)
    handler = ConcreteHandler(server)
    try:
        reply = handler._handle_handshake(MockRequest())
        assert reply["rm_address"] == address
        assert reply["capabilities"] == (
            ["cxl_fd", "alloc_replay"] if mode == AccessType.FD else []
        )
        if mode == AccessType.FD:

            def refuse(*args, **kwargs):
                raise RegionError("ALLOC", -errno.EAGAIN)

            monkeypatch.setattr(client, "alloc", refuse)
            reply = handler._handle_request_alloc(
                MockRequest(instance_id="id", size=4096)
            )
            assert reply == {"success": False, "error": "ALLOC -EAGAIN"}
    finally:
        server.close()


def test_alloc_replay_follows_live_ownership_and_rejects_different_sizes():
    server = MaruServer()
    rpc = ConcreteHandler(server)

    def allocate(owner, request_id, size=4096):
        return rpc._handle_request_alloc(
            MockRequest(instance_id=owner, size=size, request_id=request_id)
        )

    try:
        first = allocate("owner", "one")
        assert first["success"]
        assert allocate("owner", "one") == first
        assert not allocate("owner", "one", 8192)["success"]
        assert not allocate("owner", "")["success"]
        assert not allocate("owner", "a" * 65)["success"]
        assert not allocate("owner", 12)["success"]
        assert len(server.list_allocations()) == 1
        other = allocate("other", "one")
        assert other["success"] and other != first
        assert allocate("owner", None) != allocate("owner", None)
        rid = first["handle"]["region_id"]
        assert server.register_kv("key", rid, 0, 4)
        assert not server.return_alloc("other", rid)
        assert allocate("owner", "one") == first
        assert server.return_alloc("owner", rid)
        assert allocate("owner", "one") != first
        assert server.lookup_kv("key")["handle"].region_id == rid
        server.client_disconnected("other")
        assert allocate("other", "one") != other
    finally:
        server.close()


def test_inflight_allocations_share_success_or_disconnect(monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    server = MaruServer()
    rpc = ConcreteHandler(server)
    client = server._allocation_manager._client
    allocate = client.alloc
    entered = threading.Event()
    proceed = threading.Event()
    calls = []

    def slow(*args, **kwargs):
        calls.append(args)
        entered.set()
        assert proceed.wait(5)
        return allocate(*args, **kwargs)

    monkeypatch.setattr(client, "alloc", slow)
    req = MockRequest(instance_id="owner", size=4096, request_id="pending")
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                first = rpc._submit_alloc(req, pool)
                assert entered.wait(5)
                retry = rpc._submit_alloc(req, pool)
                assert not retry.done()
                server.client_disconnected("owner")
            finally:
                proceed.set()
            assert not rpc._alloc_reply(first)["success"]
            assert not rpc._alloc_reply(retry)["success"]
        assert len(calls) == 1
        assert not server.list_allocations()
        assert rpc._handle_request_alloc(req)["success"]
        assert len(calls) == 2
    finally:
        server.close()


def test_bounded_refusal_replay_does_not_evict_live_grants(monkeypatch):
    from maru_server import allocation_manager

    monkeypatch.setattr(allocation_manager, "_MAX_REQUESTS", 2)
    server = MaruServer()
    rpc = ConcreteHandler(server)
    req = MockRequest(instance_id="owner", size=4096, request_id="live")
    try:
        live = rpc._handle_request_alloc(req)
        client = server._allocation_manager._client
        allocate = client.alloc

        def refuse(*args, **kwargs):
            raise RegionError("ALLOC", -errno.EAGAIN)

        monkeypatch.setattr(client, "alloc", refuse)
        for request_id in ("first", "second", "third"):
            req.request_id = request_id
            assert rpc._handle_request_alloc(req)["error"] == "ALLOC -EAGAIN"
        monkeypatch.setattr(client, "alloc", allocate)
        req.request_id = "live"
        assert rpc._handle_request_alloc(req) == live
        req.request_id = "second"
        assert rpc._handle_request_alloc(req)["error"] == "ALLOC -EAGAIN"
        req.request_id = "first"
        assert rpc._handle_request_alloc(req)["success"]
        server.client_disconnected("owner")
        req.request_id = "second"
        assert rpc._handle_request_alloc(req)["success"]
    finally:
        server.close()
