# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""SsdOps admission, staging bytes and COMMIT outcomes on a real node and client."""

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from maru_common.node_protocol import (
    NodeMessageType,
    SsdOp,
    StageEnd,
    StageItem,
    StageRequest,
)
from maru_common.storage_types import Key, Status, StorageUnavailableError
from maru_storage_service.drivers.ssd_alignment import buffer_address, round_up
from maru_storage_service.gpu import ssd_ops
from maru_storage_service.page_table import PageState
from tests.unit.ms_node_helpers import wait_until
from tests.unit.ssd_harness import PAGE
from tests.unit.test_ms_ssd_components import pool_file as pool_file
from tests.unit.test_worker_ssd import attached as attached
from tests.unit.test_worker_ssd import pause_call


class Raw:
    """STAGE frames sent on the worker's connection, bypassing its reader."""

    def __init__(self, a):
        self.a = a
        self.seq = a.reader.transport.seq

    def stage(self, items, budget_ms=10_000):
        self.seq += 1
        r = self.a.reader
        op = SsdOp(r.run, r.origin, r.desc.staging_id, self.seq)
        return self.a.conn.request(
            NodeMessageType.STAGE, StageRequest(op, items, budget_ms), 5
        )


def item(loc, offset):
    return StageItem(Key("ns", "k"), loc, "pin", offset)


def canary(a, monkeypatch, fault=None):
    """Fill the service staging with a pattern and record each transfer iov."""
    st = a.endpoint.staging
    pattern = bytes((0xA5 + i) % 251 for i in range(st.size))
    st.mapping[:] = pattern
    with memoryview(st.mapping) as m:
        base = buffer_address(m)
    written = []
    real = ssd_ops.transfer

    def recorded(fd, offset, view, alignment, *, write, deadline):
        if fault:
            fault()
        real(fd, offset, view, alignment, write=write, deadline=deadline)
        written.append((buffer_address(view) - base, len(view)))

    monkeypatch.setattr(ssd_ops, "transfer", recorded)

    def changed_only_by_transfer():
        data = bytes(st.mapping)
        expected = bytearray(pattern)
        for start, n in written:
            expected[start : start + n] = data[start : start + n]
        return data == bytes(expected)

    return st, pattern, written, changed_only_by_transfer


@pytest.mark.parametrize(
    "attached, cap",
    [
        ({"instance_inflight_max_bytes": PAGE}, "instance"),
        ({"instance_inflight_max_bytes": 8 * PAGE}, "worker"),
    ],
    indirect=["attached"],
)
def test_inflight_overlap_closes_before_capacity_check(attached, monkeypatch, cap):
    a = attached
    loc = replace(a.store(), length=5)
    ops, pools, st = a.node.local.ssd.ops, a.node.pools, a.endpoint.staging
    raw = Raw(a)
    held = [0] if cap == "instance" else [i * PAGE for i in range(4)]
    entered, resume = pause_call(monkeypatch, ssd_ops, "transfer")
    with ThreadPoolExecutor(1) as pool:
        flight = pool.submit(raw.stage, [item(loc, off) for off in held])
        try:
            assert entered.wait(2)
            wait_until(lambda: pools.io_ref_count == len(held))
            if cap == "instance":
                # A disjoint range at the cap is BUSY.
                assert raw.stage([item(loc, PAGE)]).status == Status.BUSY

            def charged():
                return (
                    pools.io_ref_count,
                    set(st.pages),
                    dict(ops._worker_bytes),
                    dict(ops._instance_bytes),
                )

            before = charged()
            with pytest.raises(StorageUnavailableError):
                raw.stage([item(loc, 0)])
            assert a.conn.closed and charged() == before
        finally:
            resume.set()
        with pytest.raises(StorageUnavailableError):
            flight.result(5)
    wait_until(lambda: pools.io_ref_count == 0)


def test_duplicate_frees_only_second_slot(attached):
    a = attached
    pools = a.node.pools
    first = a.store("k", b"first")
    second = a.store("k", b"other")
    assert first.offset != second.offset
    kept = pools.find(first)
    assert kept is not None and pools.find(second) is None
    page = pools.page(kept)
    assert page.state == PageState.READY and page.key == Key("ns", "k")
    assert pools.pages_in(first.pool_id, PageState.READY) == [kept]
    for state in (PageState.TRANSFER, PageState.PENDING):
        assert not pools.pages_in(first.pool_id, state)
    assert pools.transitions[(PageState.PENDING, PageState.FREE)] == 1
    reads = a.read().result()
    try:
        assert [bytes(r.view) for r in reads] == [b"first"]
    finally:
        a.client.release_retrieved(reads)


@pytest.mark.parametrize(
    "attached, path",
    [
        ({}, "rejected"),
        ({"instance_inflight_max_bytes": PAGE}, "busy"),
        ({}, "drained"),
        ({}, "cancelled"),
        ({}, "expired"),
        ({}, "err"),
        ({}, "done"),
    ],
    indirect=["attached"],
)
def test_service_never_touches_staging_from_cpu(attached, monkeypatch, path):
    a = attached
    loc = replace(a.store(), length=5)
    ops = a.node.local.ssd.ops
    raw = Raw(a)
    # Held transfers: one for busy, both executor threads for cancelled.
    running = threading.Barrier(3 if path == "cancelled" else 2)
    resume = threading.Event()
    fault = None
    if path in ("busy", "cancelled"):

        def fault():
            running.wait(3)
            assert resume.wait(3)

    elif path == "err":

        def fault():
            raise OSError("injected")

    elif path == "expired":
        real = time.monotonic

        def clock():
            late = threading.current_thread().name.startswith("ssd-io")
            return real() + (3600 if late else 0)

        monkeypatch.setattr(ssd_ops, "time", SimpleNamespace(monotonic=clock))
    _, _, written, untouched = canary(a, monkeypatch, fault)
    ends = None
    if path == "rejected":
        bad = replace(loc, generation=loc.generation + 1)
        reply = raw.stage([item(bad, 0)])
        assert reply.status == Status.REJECTED
    elif path == "drained":
        ops.stop()
        reply = raw.stage([item(loc, 0)])
        assert reply.status == Status.REJECTED
        assert [i.reason for i in reply.items] == ["drained"]
    elif path in ("busy", "cancelled"):
        offsets = [0] if path == "busy" else [0, PAGE, 2 * PAGE]
        with ThreadPoolExecutor(1) as pool:
            flight = pool.submit(raw.stage, [item(loc, off) for off in offsets])
            try:
                running.wait(3)
                if path == "busy":
                    assert raw.stage([item(loc, PAGE)]).status == Status.BUSY
                else:
                    ops.stop()
                assert untouched() and not written
            finally:
                resume.set()
            reply = flight.result(5)
        ends = {
            "busy": [StageEnd.DONE],
            "cancelled": [StageEnd.DONE, StageEnd.DONE, StageEnd.CANCELLED],
        }[path]
    else:
        reply = raw.stage([item(loc, 0)])
        ends = {
            "expired": [StageEnd.CANCELLED],
            "err": [StageEnd.ERR],
            "done": [StageEnd.DONE],
        }[path]
    done = 0
    if ends is not None:
        assert reply.status == Status.OK and [i.end for i in reply.items] == ends
        done = ends.count(StageEnd.DONE)
    assert untouched() and len(written) == done


def test_stage_reads_location_length_only(attached, monkeypatch):
    a = attached
    loc = replace(a.store(), length=5)
    raw = Raw(a)
    _, pattern, written, untouched = canary(a, monkeypatch)
    reply = raw.stage([item(loc, PAGE)])
    assert [i.end for i in reply.items] == [StageEnd.DONE]
    n = round_up(5, a.node.local.ssd.ops.file.alignment.offset)
    assert n < PAGE and written == [(PAGE, n)] and untouched()
    data = a.endpoint.staging.mapping
    assert data[PAGE : PAGE + 5] == b"hello"
    assert data[PAGE + n : 2 * PAGE] == pattern[PAGE + n : 2 * PAGE]


def raw_attach(a, **fields):
    """An ATTACH of another incarnation on a new connection of this process."""
    from maru_handler.client.storage_conn import StorageConn

    req = replace(a.client._attach_request(), ssd_mapped=[], ssd_report_seq=1, **fields)
    conn = StorageConn(
        a.config.socket, on_notify=lambda *args: None, on_lost=lambda *args: None
    )
    try:
        return conn, conn.connect(req, 5)
    except BaseException:
        conn.close()
        raise


def owned_bytes(ledger, pid):
    with ledger._lock:
        return sum(e.size for e in ledger._entries.values() if e.owner.pid == pid)


def staging_maps(*pids):
    prefix = "/memfd:maru-staging-"
    return {
        fields[4]: fields[5].removeprefix(prefix)
        for pid in pids
        for fields in map(str.split, Path(f"/proc/{pid}/maps").read_text().splitlines())
        if len(fields) > 5 and fields[5].startswith(prefix)
    }


def staging_inodes(*pids, skip=frozenset()):
    return set(staging_maps(*pids)) - skip


def earlier_staging(ledger):
    """Staging inodes earlier tests left mapped in this process."""
    idents = set(ledger._entries)
    return {i for i, ident in staging_maps(os.getpid()).items() if ident not in idents}


@pytest.mark.parametrize("hugepage", [False, True])
def test_hugepage_option_uses_mfd_hugetlb(attached, monkeypatch, hugepage):
    a = attached
    tier = a.node.local.ssd
    monkeypatch.setattr(tier, "config", replace(tier.config, hugepage=hugepage))
    requested = []
    create = os.memfd_create

    def memfd_create(name, flags):
        requested.append(flags)
        # No reserved huge pages are needed: the memfd itself is ordinary.
        return create(name, flags & ~os.MFD_HUGETLB)

    monkeypatch.setattr(os, "memfd_create", memfd_create)
    a.break_connection()
    wait_until(lambda: a.client.storage_connected and a.client._ssd is not a.reader)
    (flags,) = requested
    huge = os.MFD_HUGETLB if hugepage else 0
    assert flags == os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING | huge


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 8 * PAGE}], indirect=True)
def test_fallocate_failure_is_busy(attached, monkeypatch):
    import errno

    from maru_handler.client.storage_conn import AttachRefusedError

    a = attached
    ledger = a.node.staging_ledger
    names = []
    create = os.memfd_create

    def memfd_create(name, flags):
        names.append(name)
        return create(name, flags)

    def no_space(fd, offset, size):
        raise OSError(errno.ENOSPC, "no space")

    monkeypatch.setattr(os, "memfd_create", memfd_create)
    monkeypatch.setattr(os, "posix_fallocate", no_space)
    entries, used = set(ledger._entries), ledger.used
    with pytest.raises(StorageUnavailableError, match="allocation failed") as refused:
        raw_attach(a, incarnation="other")
    assert not isinstance(refused.value, AttachRefusedError)
    assert ledger.used == used and set(ledger._entries) == entries
    assert ledger.stats()["ssd_attach_busy"] == {"SSD staging allocation failed": 1}
    assert a.node.manager.workers.get("other") is None
    (name,) = names
    targets = []
    for fd in Path("/proc/self/fd").iterdir():
        try:
            targets.append(os.readlink(fd))
        except OSError:
            pass
    assert not any(name in target for target in targets)
    assert a.client.storage_connected and a.client._ssd is a.reader


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 8 * PAGE}], indirect=True)
def test_foreign_pid_ns_uses_observed_pid(attached, monkeypatch):
    from maru_common.node_protocol import process_start_time
    from maru_handler.client.storage_conn import close_fds
    from maru_storage_service.gpu import local_server

    a = attached
    ledger = a.node.staging_ledger
    pid = os.getpid()
    start = process_start_time(pid)
    watched = []
    watch = ledger._watcher.watch

    def recorded(key, pid, pid_start):
        watched.append((key, pid, pid_start))
        return watch(key, pid, pid_start)

    monkeypatch.setattr(ledger._watcher, "watch", recorded)
    monkeypatch.setattr(local_server, "same_pid_namespace", lambda pid: False)
    conn, (info, fds) = raw_attach(
        a, incarnation="foreign", pid=pid + 100_000, pid_start=start + 1
    )
    try:
        assert info.status == Status.OK and info.ssd is not None
        assert info.pid == pid and info.pid_start == start
        assert watched == [("foreign", pid, start)]
        assert ledger._watcher.watching("foreign")
        (entry,) = [
            e for e in ledger._entries.values() if e.owner.incarnation == "foreign"
        ]
        assert (entry.owner.pid, entry.owner.start) == (pid, start)
        ident = a.node.manager.workers.get("foreign").ident
        assert (ident.pid, ident.pid_start) == (pid, start)
    finally:
        close_fds(fds)
        conn.close()


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 8 * PAGE}], indirect=True)
def test_cuda_stopped_worker_holds_until_exit(attached, tmp_path):
    from tests.unit.ms_node_helpers import Agent

    a = attached
    ledger = a.node.staging_ledger
    agent = Agent(a.config.socket, engine="stopped", chunk=PAGE, log_dir=str(tmp_path))
    try:
        agent.connect()
        staging = a.node.manager.workers.endpoint(agent.incarnation).staging
        assert owned_bytes(ledger, agent.pid) == 4 * PAGE
        assert agent.call("ssd_stop") == [0, 0, False]
        assert agent.call("close")
        # The service released its mapping; a stopped worker never reports.
        wait_until(lambda: staging.mapping.closed)
        assert staging.id in ledger._entries
        assert owned_bytes(ledger, agent.pid) == 4 * PAGE
        assert ledger.stats()["ssd_staging_retired_bytes"] == 4 * PAGE
        assert staging.id in Path(f"/proc/{agent.pid}/maps").read_text()
    finally:
        agent.stop()
    wait_until(lambda: owned_bytes(ledger, agent.pid) == 0)
    assert ledger.used == 4 * PAGE


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 8 * PAGE}], indirect=True)
def test_exit_watch_survives_detach_and_run_end(attached, tmp_path):
    from tests.unit.ms_node_helpers import Agent
    from tests.unit.test_worker_ssd import end_runs, next_run, reattached

    a = attached
    ledger = a.node.staging_ledger
    agent = Agent(
        a.config.socket,
        engine="leaver",
        chunk=PAGE,
        log_dir=str(tmp_path),
        read_only=True,
    )
    try:
        agent.connect()
        assert owned_bytes(ledger, agent.pid) == 4 * PAGE
        workers = a.node.manager.workers
        assert agent.call("close")
        # DETACH: the run forgets the worker and its own pidfd.
        wait_until(lambda: workers.get(agent.incarnation) is None)
        reader = a.reader
        next_run(a)
        reattached(a, reader)
        assert owned_bytes(ledger, agent.pid) == 4 * PAGE
        agent.stop()
        wait_until(lambda: owned_bytes(ledger, agent.pid) == 0)
    finally:
        agent.stop()
        end_runs(a)


def connect_rank(a, stack, name):
    from maru_common.config import MaruConfig
    from maru_handler.handler import MaruHandler

    handler = MaruHandler(
        MaruConfig(
            maru_node=a.config.socket,
            engine_id=name,
            cache_namespace="ns",
            chunk_size_bytes=PAGE,
            auto_connect=False,
        )
    )
    handler._cpu.reconnect_s = 0.05
    handler.connect()
    stack.callback(handler.close)
    return handler._cpu


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 12 * PAGE}], indirect=True)
def test_reconnect_loop_stays_within_ledger_cap(attached):
    from contextlib import ExitStack

    a = attached
    ledger = a.node.staging_ledger
    opts = a.node.local.ssd.config.options
    share, cap = opts["staging_size"], opts["staging_max_bytes"]
    earlier = earlier_staging(ledger)
    with ExitStack() as stack:
        clients = [a.client] + [connect_rank(a, stack, f"rank-{i}") for i in (1, 2)]
        assert ledger.used == cap
        for cycle in range(24):
            client = clients[cycle % len(clients)]
            old = client._ssd
            if cycle % 2:
                old.conn._fail("test connection loss")
            else:
                a.node.manager.workers.endpoint(client.identity.incarnation).close()

            def reconnected(client=client, old=old):
                assert ledger.used <= cap
                return client.storage_connected and client._ssd is not old

            wait_until(reconnected)
            assert ledger.used == cap
            assert len(staging_inodes(os.getpid(), skip=earlier)) <= cap // share
        assert all(c.storage_connected for c in clients)


@pytest.mark.parametrize("attached", [{"staging_max_bytes": 16 * PAGE}], indirect=True)
def test_admitted_staging_bytes_never_exceed_cap(attached, tmp_path):
    from concurrent.futures import wait

    from tests.unit.ms_node_helpers import Agent

    a = attached
    ledger = a.node.staging_ledger
    opts = a.node.local.ssd.config.options
    share, cap = opts["staging_size"], opts["staging_max_bytes"]
    earlier = earlier_staging(ledger)
    agents = [
        Agent(
            a.config.socket,
            engine=f"churn-{i}",
            chunk=PAGE,
            log_dir=str(tmp_path),
            read_only=True,
        )
        for i in range(3)
    ]

    def churn(agent):
        def moved(old):
            state = agent.call("state")
            return state["storage_connected"] and state["staging"] != old

        for _ in range(3):
            old = agent.call("ssd_reconnect")
            wait_until(lambda old=old: moved(old), timeout=20)

    def churn_local():
        client = a.client
        for _ in range(6):
            old = client._ssd
            old.conn._fail("test connection loss")
            wait_until(
                lambda old=old: client.storage_connected and client._ssd is not old
            )

    try:
        for agent in agents:
            agent.connect()
        assert ledger.used == cap
        samples = []
        with ThreadPoolExecutor(len(agents) + 1) as pool:
            futures = [pool.submit(churn, agent) for agent in agents]
            futures.append(pool.submit(churn_local))
            while wait(futures, timeout=0.002).not_done:
                stats = ledger.stats()
                samples.append(
                    sum(
                        stats[f"ssd_staging_{name}_bytes"]
                        for name in ("live", "retired", "prior_process")
                    )
                )
            for future in futures:
                future.result()
        assert len(samples) > 10 and max(samples) == cap
        pids = [os.getpid(), *(agent.pid for agent in agents)]
        assert len(staging_inodes(*pids, skip=earlier)) <= cap // share
    finally:
        for agent in agents:
            agent.stop()
