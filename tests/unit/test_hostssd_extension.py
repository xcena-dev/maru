# SPDX-License-Identifier: Apache-2.0
"""The hostssd region extension: read hints to page-cache fills."""

import ctypes
import importlib.metadata
import json
import mmap
import os
import threading
import time

import pytest

from maru_hostssd.extension import (
    Config,
    HostSsdExtension,
    cgroup_stat_path,
    create_extension,
    read_cache_stat,
)
from maru_storage_service.drivers.file import create_file_pool
from maru_storage_service.region_extension import RegionExtension

PAGE = mmap.PAGESIZE
MiB = 1 << 20


def wait_until(predicate, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


class Pool:
    """A file pool as the memory node hands it to an extension."""

    def __init__(self, directory, size):
        self.pool = create_file_pool("mem", "e", str(directory), size, PAGE)
        self.handle = self.pool.region.handle.to_dict()

    def ranges(self, *spans):
        return [{"handle": self.handle, "offset": o, "length": n} for o, n in spans]

    def close(self):
        self.pool.close()


class Gate:
    """A fill that records its chunks and waits until released."""

    def __init__(self):
        self.calls = []
        self.started = threading.Event()
        self.release = threading.Event()

    def __call__(self, region, offset, length):
        self.calls.append((offset, length))
        self.started.set()
        self.release.wait(10)
        return 0


@pytest.fixture
def pool(tmp_path):
    p = Pool(tmp_path, 64 * MiB)
    yield p
    p.close()


def make(pool, tmp_path, fill=None, **config):
    config.setdefault("cache_sample_s", 0)
    ext = HostSsdExtension(
        "epoch",
        Config(trace_path=str(tmp_path / "trace.jsonl"), **config),
        fill=fill,
    )
    ext.validate_access(pool.handle, pool.pool.region)
    ext.mapped(pool.handle, pool.pool.region, fresh=True)
    return ext


def rows(tmp_path):
    with open(tmp_path / "trace.jsonl") as f:
        return [json.loads(line) for line in f]


def test_config_loads_from_toml_and_checks_values(tmp_path):
    assert Config.load("") == Config()
    path = tmp_path / "hostssd.toml"
    path.write_text('fill_threads = 2\nchunk_bytes = 1048576\nmethod = "willneed"\n')
    assert Config.load(str(path)) == Config(
        fill_threads=2, chunk_bytes=MiB, method="willneed"
    )
    path.write_text("threads = 2\n")
    with pytest.raises(ValueError, match="unknown hostssd settings"):
        Config.load(str(path))
    with pytest.raises(ValueError):
        Config(chunk_bytes=PAGE + 1)
    with pytest.raises(ValueError):
        Config(method="spdk")
    with pytest.raises(ValueError):
        Config(fill_threads=0)


def test_the_entry_point_makes_a_region_extension(tmp_path):
    names = [
        ep.name
        for ep in importlib.metadata.entry_points(group="maru.region_extensions")
    ]
    assert "hostssd" in names
    ext = create_extension("e", "")
    try:
        assert isinstance(ext, RegionExtension)
        assert ext.hint_actions == ("read_hint", "read_hint_end", "read_promote")
        assert ext.memory_generation() == "hostssd:e"
    finally:
        ext.close()


def test_an_agent_region_needs_a_backing_file(pool, tmp_path):
    ext = HostSsdExtension("e", Config(cache_sample_s=0))
    try:
        with pytest.raises(ValueError, match="backing_file"):
            ext.validate_access({"region_id": 1}, pool.pool.region)
    finally:
        ext.close()


def test_hints_fill_in_arrival_order_in_chunks(pool, tmp_path):
    gate = Gate()
    ext = make(pool, tmp_path, fill=gate, fill_threads=1, chunk_bytes=MiB)
    try:
        ext.hint(1, {"action": "read_hint", "request": "a"}, pool.ranges((0, 3 * MiB)))
        assert gate.started.wait(5)
        ext.hint(
            1, {"action": "read_hint", "request": "b"}, pool.ranges((8 * MiB, MiB))
        )
        ext.hint(
            1, {"action": "read_hint", "request": "a"}, pool.ranges((16 * MiB, MiB))
        )  # appended to request a
        gate.release.set()
        assert wait_until(ext.idle)
        assert gate.calls == [
            (0, MiB),
            (MiB, MiB),
            (2 * MiB, MiB),
            (16 * MiB, MiB),
            (8 * MiB, MiB),
        ]
        assert ext.filled_bytes == 5 * MiB
    finally:
        ext.close()


def test_a_promoted_request_goes_first(pool, tmp_path):
    gate = Gate()
    ext = make(pool, tmp_path, fill=gate, fill_threads=1, chunk_bytes=MiB)
    try:
        ext.hint(1, {"action": "read_hint", "request": "a"}, pool.ranges((0, 3 * MiB)))
        assert gate.started.wait(5)
        ext.hint(
            2, {"action": "read_hint", "request": "b"}, pool.ranges((8 * MiB, 2 * MiB))
        )
        # The loading process promotes on its own connection
        ext.hint(9, {"action": "read_promote", "request": "b"}, [])
        gate.release.set()
        assert wait_until(ext.idle)
        assert gate.calls == [
            (0, MiB),
            (8 * MiB, MiB),
            (9 * MiB, MiB),
            (MiB, MiB),
            (2 * MiB, MiB),
        ]
    finally:
        ext.close()


def test_an_ended_request_drops_its_queued_chunks(pool, tmp_path):
    gate = Gate()
    ext = make(pool, tmp_path, fill=gate, fill_threads=1, chunk_bytes=MiB)
    try:
        ext.hint(1, {"action": "read_hint", "request": "a"}, pool.ranges((0, 4 * MiB)))
        assert gate.started.wait(5)
        ext.hint(1, {"action": "read_hint_end", "request": "a"}, [])
        ext.hint(
            3, {"action": "read_hint", "request": "c"}, pool.ranges((8 * MiB, 2 * MiB))
        )
        ext.connection_closed(3)
        gate.release.set()
        assert wait_until(ext.idle)
        assert gate.calls == [(0, MiB)]
        assert ext.queued() == 0
    finally:
        ext.close()
    ends = [r for r in rows(tmp_path) if r["event"] == "hint_end"]
    assert [(r["request"], r["reason"], r["dropped"]) for r in ends] == [
        ("a", "end", 3),
        ("c", "disconnect", 2),
    ]


def test_a_request_hinted_again_after_its_end_is_filled_again(pool, tmp_path):
    gate = Gate()
    gate.release.set()
    ext = make(pool, tmp_path, fill=gate, fill_threads=2, chunk_bytes=MiB)
    try:
        ext.hint(1, {"action": "read_hint", "request": "a"}, pool.ranges((0, MiB)))
        assert wait_until(ext.idle)
        ext.hint(1, {"action": "read_hint_end", "request": "a"}, [])
        ext.hint(1, {"action": "read_hint", "request": "a"}, pool.ranges((0, MiB)))
        assert wait_until(lambda: len(gate.calls) == 2 and ext.idle())
    finally:
        ext.close()


def _resident(fd, length):
    """Pages of the file's first ``length`` bytes in the page cache."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.restype = ctypes.c_void_p
    libc.mmap.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_long,
    ]
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    base = libc.mmap(None, length, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
    vec = (ctypes.c_ubyte * (length // PAGE))()
    try:
        assert libc.mincore(base, length, vec) == 0, ctypes.get_errno()
        return sum(v & 1 for v in vec)
    finally:
        libc.munmap(base, length)


def test_populate_brings_the_hinted_pages_into_the_page_cache(tmp_path):
    p = Pool(tmp_path, 16 * MiB)
    try:
        fd = p.pool.fd
        os.pwrite(fd, os.urandom(16 * MiB), 0)
        os.fsync(fd)
        os.posix_fadvise(fd, 0, 16 * MiB, os.POSIX_FADV_DONTNEED)
        if _resident(fd, 16 * MiB) > 16:
            pytest.skip("this file system keeps the pages in memory")
        ext = make(p, tmp_path, fill_threads=2, chunk_bytes=MiB)
        try:
            ext.hint(
                1, {"action": "read_hint", "request": "a"}, p.ranges((4 * MiB, 8 * MiB))
            )
            assert wait_until(ext.idle)
            assert ext.fill_errors == 0
            resident = _resident(fd, 16 * MiB)
            assert resident >= (8 * MiB) // PAGE
            assert resident < (16 * MiB) // PAGE  # only what was hinted (and readahead)
        finally:
            ext.close()
    finally:
        p.close()


def test_the_trace_is_read_as_an_imkv_trace(pool, tmp_path):
    ext = make(pool, tmp_path, fill_threads=1, chunk_bytes=MiB)
    try:
        ext.hint(
            7, {"action": "read_hint", "request": "req-1"}, pool.ranges((0, 2 * MiB))
        )
        ext.hint(7, {"action": "read_promote", "request": "req-1"}, [])
        assert wait_until(ext.idle)
        ext.hint(7, {"action": "read_hint_end", "request": "req-1"}, [])
    finally:
        ext.close()
    trace = rows(tmp_path)
    events = [r["event"] for r in trace]
    assert events[0] == "start" and events[-1] == "stop"
    hint = next(r for r in trace if r["event"] == "hint_received")
    assert hint["bytes"] == 2 * MiB and hint["ranges"] == 1 and "side" not in hint
    done = [r for r in trace if r["event"] == "prefetch_done"]
    assert [(r["address"], r["length"], r["status"]) for r in done] == [
        (0, MiB, "ok"),
        (MiB, MiB, "ok"),
    ]
    assert all(r["t1_ns"] >= r["t0_ns"] for r in done)
    imkv = pytest.importorskip("im_kv.sim.adapters.imkv_trace")
    from im_kv.sim.events import Kind

    parsed = imkv.rows_to_events(trace, trace[0]["wall_ns"])
    kinds = [e.kind for e in parsed]
    assert kinds.count(Kind.HINT) == 1 and kinds.count(Kind.PROMOTE) == 1
    assert kinds.count(Kind.PREFETCH_START) == 2
    assert kinds.count(Kind.PREFETCH_DONE) == 2
    assert kinds.count(Kind.HINT_END) == 1
    assert all(e.req == "req-1" for e in parsed)


def test_cache_samples_read_the_cgroup_page_cache(tmp_path):
    path = cgroup_stat_path()
    if path is None:
        pytest.skip("no cgroup v2 memory.stat")
    stat = read_cache_stat(path)
    assert {"file", "file_dirty", "file_writeback"} <= set(stat)
    p = Pool(tmp_path, 4 * MiB)
    try:
        ext = make(p, tmp_path, cache_sample_s=0.01)
        assert wait_until(
            lambda: any(r["event"] == "cache_sample" for r in rows(tmp_path))
        )
        ext.close()
    finally:
        p.close()


def test_an_agent_region_is_served_from_the_backing_file_at_its_offset(tmp_path):
    backing = tmp_path / "backing.pool"
    with open(backing, "wb") as f:
        f.truncate(64 * MiB)
    fd = os.open(backing, os.O_RDWR)
    os.pwrite(fd, b"R" * MiB, 40 * MiB)
    os.fsync(fd)
    os.posix_fadvise(fd, 0, 64 * MiB, os.POSIX_FADV_DONTNEED)
    gate_calls = []
    ext = HostSsdExtension(
        "e",
        Config(
            backing_file=str(backing),
            cache_sample_s=0,
            chunk_bytes=MiB,
            trace_path=str(tmp_path / "trace.jsonl"),
        ),
    )
    handle = {"region_id": 3, "offset": 32 * MiB, "length": 16 * MiB, "auth_token": 1}
    try:
        with pytest.raises(ValueError, match="file pools and agent regions"):
            ext.validate_access({"pool": 1}, None)
        ext.validate_access(handle, object())
        ext.mapped(handle, object(), fresh=False)
        region = ext._regions["region:3"]
        assert region.file_offset == 32 * MiB and region.length == 16 * MiB
        # the region's offset 8 MiB is the file's 40 MiB
        assert ctypes.string_at(region.base + 8 * MiB, 4) == b"RRRR"
        ext.hint(
            1,
            {"action": "read_hint", "request": "q"},
            [{"handle": handle, "offset": 8 * MiB, "length": MiB}],
        )
        assert wait_until(ext.idle) and ext.fill_errors == 0
        assert ext.retire(handle) and "region:3" not in ext._regions
    finally:
        ext.close()
        os.close(fd)
    del gate_calls
    no_file = HostSsdExtension("e", Config(cache_sample_s=0))
    try:
        with pytest.raises(ValueError, match="backing_file"):
            no_file.validate_access(handle, object())
    finally:
        no_file.close()
