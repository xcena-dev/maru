# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Faults for the last setup steps of MaruHandler.connect(), and what they leak."""

import threading
from contextlib import ExitStack, contextmanager
from unittest.mock import patch

from maru_handler import handler as handler_module
from maru_handler.rpc_async_client import RpcAsyncClient
from maru_handler.rpc_client import RpcClient


@contextmanager
def stats_rpc_fails(observe=lambda: None):
    """The statistics connection fails after it opened its socket.

    ``observe`` runs just before the failure.
    """

    class RefusedClient(RpcClient):
        def connect(self):
            super().connect()
            observe()
            raise ConnectionError("no statistics connection")

    # The main RPC client exists since construction, so only the statistics
    # client is made from this name.
    with patch.object(handler_module, "RpcClient", RefusedClient):
        yield


@contextmanager
def stats_thread_fails(observe=lambda: None):
    """The statistics thread cannot be started. ``observe`` as above."""
    start = threading.Thread.start

    def refuse(thread):
        if thread.name == "stats-flusher":
            observe()
            raise RuntimeError("can't start new thread")
        start(thread)

    with patch.object(threading.Thread, "start", refuse):
        yield


STATS_FAULTS = [stats_rpc_fails, stats_thread_fails]


@contextmanager
def open_rpc_clients():
    """The RPC clients that are connected; those left at exit are closed.

    A ZMQ context collected with an open socket blocks forever, so a leak
    would hang the test run instead of failing the test that found it.
    """
    clients = set()

    def track(cls, name, note):
        original = getattr(cls, name)

        def tracked(client):
            note(client)
            return original(client)

        return patch.object(cls, name, tracked)

    with ExitStack() as stack:
        stack.callback(lambda: [client.close() for client in clients])
        for cls in (RpcClient, RpcAsyncClient):
            stack.enter_context(track(cls, "connect", clients.add))
            stack.enter_context(track(cls, "close", clients.discard))
        yield clients
