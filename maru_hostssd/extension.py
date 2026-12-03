# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""The hostssd region extension: read hints to page-cache fills.

The memory node calls ``hint`` with checked ranges of its file pool. A read
hint queues the ranges of its request, split into chunks; ``fill_threads``
workers take chunks, promoted requests first and otherwise in arrival order,
and ask the kernel to bring each chunk into the page cache
(``madvise(MADV_POPULATE_READ)`` on the extension's own read-only mapping of
the pool file, which returns once the pages are in memory). ``read_hint_end``
drops the request's chunks not yet started; a closed connection drops all of
its requests'.

The trace (JSON lines) uses the im-kv runtime's event names and fields
(``hint_received``, ``read_promote``, ``hint_end``, ``prefetch_issue`` and
``prefetch_done``), so im-kv-sim reads it as it reads an im-kv trace, plus
``cache_sample``: the page cache bytes of the process's cgroup.
"""

from __future__ import annotations

import ctypes
import json
import mmap
import os
import threading
import time
import tomllib
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any

MADV_POPULATE_READ = 22
PAGE = mmap.PAGESIZE
METHODS = ("populate", "willneed")

_libc = ctypes.CDLL(None, use_errno=True)
_libc.mmap.restype = ctypes.c_void_p
_libc.mmap.argtypes = [
    ctypes.c_void_p,
    ctypes.c_size_t,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_long,
]
_libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
_libc.madvise.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
_MAP_FAILED = ctypes.c_void_p(-1).value


@dataclass(frozen=True)
class Config:
    """Settings; a TOML file with these keys (all optional)."""

    fill_threads: int = 8
    chunk_bytes: int = 16 << 20
    method: str = "populate"  # populate: wait for the pages; willneed: submit only
    trace_path: str = ""
    cache_sample_s: float = 0.1  # 0: no cache samples
    # A remote CXL agent's region (region_id, offset, length on the RM's
    # device) is served from this file at the same offset: the agent maps the
    # file in place of the device (measurement builds only)
    backing_file: str = ""

    def __post_init__(self) -> None:
        if self.fill_threads <= 0:
            raise ValueError("fill_threads must be positive")
        if self.chunk_bytes <= 0 or self.chunk_bytes % PAGE:
            raise ValueError(f"chunk_bytes must be a positive multiple of {PAGE}")
        if self.method not in METHODS:
            raise ValueError(f"method must be one of {METHODS}")
        if self.cache_sample_s < 0:
            raise ValueError("cache_sample_s must not be negative")

    @classmethod
    def load(cls, config: str | os.PathLike | None) -> Config:
        """From a TOML file path; empty or None gives the defaults."""
        if not config:
            return cls()
        raw = tomllib.loads(Path(config).read_text())
        known = {f.name for f in fields(cls)}
        unknown = sorted(set(raw) - known)
        if unknown:
            raise ValueError(f"unknown hostssd settings: {unknown}")
        return cls(**raw)


class Trace:
    """Thread-safe JSON lines; a no-op without a path."""

    def __init__(self, path: str, clock: Callable[[], int] = time.time_ns):
        self._clock = clock
        self._lock = threading.Lock()
        self._file = open(path, "a", buffering=1) if path else None  # noqa: SIM115

    def emit(self, event: str, **fields: Any) -> None:
        if self._file is None:
            return
        row = {"event": event, "wall_ns": self._clock(), "source": "hostssd"}
        row.update(fields)
        line = json.dumps(row, separators=(",", ":"))
        with self._lock:
            if self._file is not None:
                self._file.write(line + "\n")

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                self._file.close()
                self._file = None


def cgroup_stat_path(proc_cgroup: str = "/proc/self/cgroup") -> Path | None:
    """memory.stat of this process's cgroup (v2), or None."""
    try:
        for line in Path(proc_cgroup).read_text().splitlines():
            if line.startswith("0::"):
                path = Path("/sys/fs/cgroup") / line[3:].lstrip("/") / "memory.stat"
                return path if path.exists() else None
    except OSError:
        pass
    return None


def read_cache_stat(path: Path) -> dict[str, int]:
    """Page cache bytes of a cgroup: file, file_dirty, file_writeback."""
    wanted = ("file", "file_dirty", "file_writeback", "file_mapped")
    out = {}
    for line in path.read_text().splitlines():
        name, _, value = line.partition(" ")
        if name in wanted:
            out[name] = int(value)
    return out


def region_key(handle: dict) -> str:
    """A file pool's id, or a remote CXL agent region's id."""
    if handle.get("store") == "file":
        return str(handle["pool_id"])
    return f"region:{handle['region_id']}"


@dataclass
class _Region:
    key: str
    fd: int
    base: int
    length: int
    file_offset: int = 0  # of the mapping's first byte in the file
    own_fd: bool = False  # opened here, closed when the region goes


@dataclass
class _Job:
    """One request's queued chunks: (pool_id, offset, length)."""

    conn: int
    request: str
    chunks: deque = field(default_factory=deque)
    urgent: bool = False
    running: int = 0
    ended: bool = False


class HostSsdExtension:
    """A Maru region extension for the ``file`` store."""

    hint_actions = ("read_hint", "read_hint_end", "read_promote")

    def __init__(
        self,
        epoch: str,
        config: Config | None = None,
        *,
        clock: Callable[[], int] = time.time_ns,
        fill: Callable[[_Region, int, int], int] | None = None,
    ):
        self.epoch = epoch
        self.config = config or Config()
        self._clock = clock
        self._fill = fill or self._fill_range
        self.trace = Trace(self.config.trace_path, clock)
        self._regions: dict[str, _Region] = {}
        # By request id: a promote comes from the loading process, on
        # another connection than the hint
        self._jobs: dict[str, _Job] = {}
        self._order: deque[str] = deque()
        self._cond = threading.Condition()
        self._stopped = False
        self._stop_sampling = threading.Event()
        self.filled_bytes = 0
        self.fill_errors = 0
        self._workers = [
            threading.Thread(target=self._work, name=f"hostssd-fill-{i}", daemon=True)
            for i in range(self.config.fill_threads)
        ]
        for worker in self._workers:
            worker.start()
        self._stat_path = cgroup_stat_path() if self.config.cache_sample_s else None
        self._sampler = None
        if self._stat_path is not None and self.config.trace_path:
            self._sampler = threading.Thread(
                target=self._sample, name="hostssd-cache", daemon=True
            )
            self._sampler.start()
        self.trace.emit(
            "start",
            epoch=epoch,
            fill_threads=self.config.fill_threads,
            chunk_bytes=self.config.chunk_bytes,
            method=self.config.method,
            cgroup_stat=str(self._stat_path or ""),
        )

    # Region hooks

    def validate_access(self, handle: dict, access: Any) -> None:
        if handle.get("store") == "file":
            if getattr(access, "fd", -1) < 0 or getattr(access, "length", 0) <= 0:
                raise ValueError("the file pool is not open")
        elif "region_id" in handle:
            if not self.config.backing_file:
                raise ValueError("hostssd needs backing_file for agent regions")
            if not os.path.isfile(self.config.backing_file):
                raise ValueError(f"no backing file {self.config.backing_file}")
        else:
            raise ValueError("hostssd serves file pools and agent regions")

    def mapped(self, handle: dict, access: Any, *, fresh: bool = False) -> None:
        key = region_key(handle)
        if handle.get("store") == "file":
            fd, own, offset, length = int(access.fd), False, 0, int(access.length)
        else:
            fd = os.open(self.config.backing_file, os.O_RDONLY | os.O_CLOEXEC)
            own, offset, length = True, int(handle["offset"]), int(handle["length"])
        base = _libc.mmap(None, length, mmap.PROT_READ, mmap.MAP_SHARED, fd, offset)
        if base in (None, _MAP_FAILED):
            err = ctypes.get_errno()
            if own:
                os.close(fd)
            raise OSError(err, f"cannot map the pool file: {os.strerror(err)}")
        with self._cond:
            self._regions[key] = _Region(key, fd, int(base), length, offset, own)
        self.trace.emit(
            "mapped",
            region=key,
            file_offset=offset,
            length=length,
            fresh=bool(fresh),
        )

    def hint(self, conn: int, message: dict, ranges: list[dict]) -> dict | None:
        action = message.get("action")
        request = str(message.get("request", ""))
        key = request
        if action == "read_hint":
            chunks = list(self._chunks(ranges))
            total = sum(length for _, _, length in chunks)
            with self._cond:
                job = self._jobs.get(key)
                if job is None or job.ended:
                    if job is not None:
                        self._forget(key)
                    job = _Job(conn, request)
                    self._jobs[key] = job
                    self._order.append(key)
                job.chunks.extend(chunks)
                self._cond.notify_all()
            self.trace.emit(
                "hint_received",
                request=request,
                client=conn,
                ranges=len(ranges),
                bytes=total,
            )
        elif action == "read_promote":
            with self._cond:
                job = self._jobs.get(key)
                if job is not None:
                    job.urgent = True
                    self._cond.notify_all()
            self.trace.emit("read_promote", request=request, client=conn)
        elif action == "read_hint_end":
            dropped = self._end(key)
            self.trace.emit(
                "hint_end", request=request, client=conn, reason="end", dropped=dropped
            )
        return None

    def memory_generation(self) -> str:
        # The pool's contents live in its file: the page cache only holds copies
        return f"hostssd:{self.epoch}"

    def connection_closed(self, conn: int) -> None:
        with self._cond:
            keys = [k for k, job in self._jobs.items() if job.conn == conn]
        for key in keys:
            dropped = self._end(key)
            self.trace.emit(
                "hint_end",
                request=key,
                client=conn,
                reason="disconnect",
                dropped=dropped,
            )

    def retire(self, handle: dict) -> bool:
        key = region_key(handle)
        with self._cond:
            region = self._regions.get(key)
            busy = region is not None and any(
                job.running for job in self._jobs.values()
            )
            if busy:
                return False
            self._regions.pop(key, None)
        if region is not None:
            self._unmap(region)
        return True

    def close(self) -> None:
        with self._cond:
            self._stopped = True
            self._cond.notify_all()
        self._stop_sampling.set()
        for worker in self._workers:
            worker.join(timeout=30)
        if self._sampler is not None:
            self._sampler.join(timeout=5)
        with self._cond:
            regions = list(self._regions.values())
            self._regions.clear()
        for region in regions:
            self._unmap(region)
        self.trace.emit(
            "stop", filled_bytes=self.filled_bytes, fill_errors=self.fill_errors
        )
        self.trace.close()

    # State for tests and logs

    def queued(self) -> int:
        """Chunks waiting for a worker."""
        with self._cond:
            return sum(len(job.chunks) for job in self._jobs.values())

    def idle(self) -> bool:
        with self._cond:
            return not any(job.chunks or job.running for job in self._jobs.values())

    # Internals

    @staticmethod
    def _unmap(region: _Region) -> None:
        _libc.munmap(region.base, region.length)
        if region.own_fd:
            os.close(region.fd)

    def _chunks(self, ranges: list[dict]):
        """(region, offset in the region, length) pieces of the ranges."""
        size = self.config.chunk_bytes
        for r in ranges:
            pool_id = region_key(r["handle"])
            offset, end = int(r["offset"]), int(r["offset"]) + int(r["length"])
            while offset < end:
                n = min(size, end - offset)
                yield (pool_id, offset, n)
                offset += n

    def _end(self, key: str) -> int:
        with self._cond:
            job = self._jobs.get(key)
            if job is None:
                return 0
            dropped = len(job.chunks)
            job.chunks.clear()
            job.ended = True
            if not job.running:
                self._forget(key)
            return dropped

    def _forget(self, key: str) -> None:
        self._jobs.pop(key, None)
        try:
            self._order.remove(key)
        except ValueError:
            pass

    def _next(self) -> tuple[_Job, tuple[str, int, int]] | None:
        """The next chunk: promoted requests first, then by arrival."""
        best = None
        for key in self._order:
            job = self._jobs[key]
            if job.chunks and (best is None or (job.urgent and not best.urgent)):
                best = job
                if job.urgent:
                    break
        if best is None:
            return None
        best.running += 1
        return best, best.chunks.popleft()

    def _work(self) -> None:
        while True:
            with self._cond:
                item = self._next()
                while item is None:
                    if self._stopped:
                        return
                    self._cond.wait()
                    item = self._next()
            job, (pool_id, offset, length) = item
            t0 = self._clock()
            self.trace.emit(
                "prefetch_issue",
                request=job.request,
                client=job.conn,
                address=offset,
                length=length,
                kind="read",
                t0_ns=t0,
            )
            with self._cond:
                region = self._regions.get(pool_id)
            status = "ok"
            if region is None:
                status = "no_region"
            else:
                err = self._fill(region, offset, length)
                if err:
                    status = os.strerror(err)
            t1 = self._clock()
            self.trace.emit(
                "prefetch_done",
                request=job.request,
                client=job.conn,
                address=offset,
                length=length,
                kind="read",
                t0_ns=t0,
                t1_ns=t1,
                status=status,
            )
            with self._cond:
                if status == "ok":
                    self.filled_bytes += length
                else:
                    self.fill_errors += 1
                job.running -= 1
                key = job.request
                if not job.running and (job.ended or not job.chunks):
                    if self._jobs.get(key) is job:
                        self._forget(key)
                self._cond.notify_all()

    def _fill_range(self, region: _Region, offset: int, length: int) -> int:
        """Bring ``[offset, offset+length)`` into the page cache; 0 or errno."""
        start = offset // PAGE * PAGE
        end = min(region.length, -(-(offset + length) // PAGE) * PAGE)
        if self.config.method == "willneed":
            try:
                os.posix_fadvise(
                    region.fd,
                    region.file_offset + start,
                    end - start,
                    os.POSIX_FADV_WILLNEED,
                )
            except OSError as e:
                return e.errno or -1
            return 0
        if _libc.madvise(region.base + start, end - start, MADV_POPULATE_READ):
            return ctypes.get_errno() or -1
        return 0

    def _sample(self) -> None:
        assert self._stat_path is not None
        while not self._stop_sampling.wait(self.config.cache_sample_s):
            try:
                stat = read_cache_stat(self._stat_path)
            except OSError:
                continue
            self.trace.emit("cache_sample", **stat)


def create_extension(
    epoch: str, config: str | os.PathLike | None = ""
) -> HostSsdExtension:
    """Entry point ``hostssd`` of ``maru.region_extensions``."""
    return HostSsdExtension(epoch, Config.load(config))
