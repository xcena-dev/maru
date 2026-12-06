# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""SsdOps admission, staging bytes and COMMIT outcomes on a real node and client."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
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
