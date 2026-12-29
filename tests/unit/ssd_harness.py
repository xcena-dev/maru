# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""CPU fixtures for SSD staging and storage."""

import os
import tempfile
import threading
from contextlib import ExitStack
from pathlib import Path

import pytest

from maru_common.config import MaruConfig
from maru_common.node_protocol import Budgets, process_start_time
from maru_common.storage_types import Key, Location, PoolInfo, PoolKind, make_generation
from maru_handler.handler import MaruHandler
from maru_storage_service.config import parse_node_config
from maru_storage_service.drivers import ssd, ssd_alignment
from maru_storage_service.drivers.ssd import SsdDrain, SsdRunFile
from maru_storage_service.drivers.ssd_alignment import DioAlignment
from maru_storage_service.drivers.ssd_extents import SsdExtents
from maru_storage_service.drivers.ssd_io import SsdExecutor
from maru_storage_service.gpu.ssd_ops import SsdOps
from maru_storage_service.gpu.ssd_staging import Owner, StagingLedger
from maru_storage_service.ownership import NodeOwnership
from maru_storage_service.page_table import PageState
from maru_storage_service.pool_manager import PoolManager
from tests.unit.ms_node_helpers import MetadataServer, start_node, wait_until

PAGE = 4096
STAGING = 4 * PAGE


class Service:
    def __init__(self):
        budgets = Budgets(32 * PAGE, 32 * PAGE, 0, 4 * PAGE, 32 * PAGE)
        self.ledger = StagingLedger()
        self.pm = PoolManager(budgets, PAGE)
        self.info = PoolInfo("ssd:n:pool", PoolKind.SSD, "n", 1, 16 * PAGE, PAGE)
        self.pm.set_epoch_seq(1)
        self.pm.add_pool(
            self.info, creditable=False, state=PageState.QUARANTINED, tier="ssd"
        )
        self.sources = [
            Location(
                self.info.pool_id,
                str(i),
                make_generation(0, i),
                i * PAGE,
                PAGE,
                PoolKind.SSD,
            )
            for i in range(4)
        ]
        self.pm.recovered(
            self.info.pool_id,
            [(Key("ns", str(i)), loc) for i, loc in enumerate(self.sources)],
        )
        self.pm.end_pool_quarantine(self.info.pool_id, True)
        self.executor = SsdExecutor(4)
        self.drain = SsdDrain(self.pm, self.executor)
        self.extents = SsdExtents(
            SsdRunFile(self.info, DioAlignment(512, 512), PAGE, -1),
            self.drain,
        )
        self.ops = SsdOps(self.extents, 16 * PAGE)
        self.executor.start()

    def shutdown(self):
        self.extents.stop()
        self.ledger.close()


@pytest.fixture
def service_ops():
    svc = Service()
    owner = Owner("w", os.getpid(), process_start_time(os.getpid()))
    st = svc.ledger.attach(
        svc.pm, owner, owner.pid, 1, {}, size=STAGING, limit=STAGING, alignment=512
    )
    st.sent()
    try:
        yield svc, st
    finally:
        st.retire()
        svc.shutdown()


@pytest.fixture
def pool_file(monkeypatch):
    # Exercise file creation and locking; CPU tests use buffered header I/O.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        orig = os.open
        seen = []

        def buffered(name, flags, *args, **kwargs):
            if name in ("pool.data", "pool.data.init"):
                seen.append((name, flags))
                assert flags & os.O_DIRECT and flags & os.O_NOFOLLOW
                flags &= ~os.O_DIRECT
            return orig(name, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", buffered)
        monkeypatch.setattr(ssd, "check_filesystem", lambda fd: None)
        monkeypatch.setattr(
            ssd, "direct_alignment", lambda fd: ssd_alignment.DioAlignment(512, 512)
        )
        ownership = NodeOwnership(directory, "n")
        file = ssd.SsdFile(ownership)
        yield file, root, ownership, seen
        file.close()
        ownership.close()


class Attached:
    def __init__(self, config, node, handler, pins):
        self.pins = pins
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
        yield Attached(config, node, handler, catalog.server.ms_service.pins)


def pause_call(monkeypatch, obj, name):
    entered, resume = threading.Event(), threading.Event()
    original = getattr(obj, name)

    def paused(*args, **kwargs):
        entered.set()
        assert resume.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(obj, name, paused)
    return entered, resume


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
