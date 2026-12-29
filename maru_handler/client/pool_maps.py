# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""PoolMaps: node pool mappings and their CUDA registration.

Every location is checked against the mapped pools before a byte is touched
(#59). A mapping taken out of use is closed (CUDA unregister, unmap, then its
RM hold dropped) on a closer thread, never on the thread that let it go.
"""

import collections
import ctypes
import gc
import logging
import mmap
import os
import sys
import threading
import weakref
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from maru_common.node_protocol import process_identity
from maru_common.storage_types import (
    DaxMapping,
    Location,
    PoolDescriptor,
    PoolInfo,
    PoolKind,
    run_holder,
)
from maru_handler.storage.cpu import CpuPool
from maru_shm.client import MaruShmClient
from maru_shm.ipc import GetAccessResp
from maru_shm.region_map import map_node_region
from maru_shm.unholds import Unholds

logger = logging.getLogger(__name__)

# Mappings whose buffers may still be in use.
_KEPT_UNTIL_EXIT: list["MappedPool"] = []


class LocationError(ValueError):
    """A location that does not fall inside a mapped pool (#59)."""


class StaleRunError(LocationError):
    """The pool is mapped for another node run than the one asked for."""


class PoolMapping(Protocol):
    """A pool mapped into this process: views of its bytes, CUDA registration,
    and the unmap once no view is held."""

    @property
    def cuda_registered(self) -> bool: ...

    def view(self, offset: int, length: int) -> memoryview: ...

    def page_lock(self) -> None:
        """Register with CUDA, best effort."""
        ...

    def close(self) -> None:
        """Unregister and unmap; RuntimeError while views are held."""
        ...


def map_dram_memfd(info: PoolInfo, fd: int) -> PoolMapping:
    """A DRAM pool's memfd mapped shared; the fd stays the caller's. Page-locked
    through CpuPool."""
    size = os.fstat(fd).st_size
    if size < info.capacity:
        raise LocationError(
            f"pool {info.pool_id}: the memfd has {size} bytes, the pool {info.capacity}"
        )
    mapping = mmap.mmap(
        fd,
        info.capacity,
        flags=mmap.MAP_SHARED,
        prot=mmap.PROT_READ | mmap.PROT_WRITE,
    )
    return CpuPool(
        info.pool_id,
        info.capacity,
        info.page_size,
        medium="dram",
        mapping=mapping,
        shared=True,
    )


# One RM client per address for the process: it only checks handles
_rm_clients: dict[str, MaruShmClient] = {}
_rm_clients_lock = threading.Lock()


def _rm_client(address: str) -> MaruShmClient:
    with _rm_clients_lock:
        client = _rm_clients.get(address)
        if client is None:
            client = _rm_clients[address] = MaruShmClient(address=address or None)
        return client


@dataclass(frozen=True)
class RegionHolder:
    """Who holds a CXL region in the RM: a worker incarnation and the process
    the RM checks to reap the hold once it ends."""

    holder: str
    boot_id: str
    pid: int
    pid_start: int
    pid_ns: int

    @classmethod
    def this_process(cls, holder: str) -> "RegionHolder":
        return cls(holder, *process_identity())


@dataclass
class _HeldRegion:
    count: int
    uses_fd: bool


class RegionHolds:
    """One RM hold per region and node run for the process while any mapping
    of it lives: a region is mapped only after its hold is durable, and the
    hold is dropped only once every mapping of it in that run is unregistered
    and unmapped. The holder name carries the run, so an old run's mapping
    and a new run's are separate holds. Drops go out on a thread of their
    own (never on the thread that released the last view), each sent again
    until the RM confirms it."""

    def __init__(self, unholds: Unholds | None = None) -> None:
        self._lock = threading.Lock()
        # (RM id, region, holder name) as the RM keys holds: an RM written as
        # another address is the same RM, and two clients of one process hold
        # apart
        self._held: dict[tuple[str, int, str], _HeldRegion] = {}
        self.unholds = unholds or Unholds()

    def acquire(self, dax: DaxMapping, who: RegionHolder) -> GetAccessResp:
        """Hold the region and return access. The caller owns any returned fd."""
        name = run_holder(who.holder, dax.node_epoch)
        key = (dax.rm_domain, dax.handle.region_id, name)
        client = _rm_client(dax.rm_address)
        with self._lock:
            held = self._held.get(key)
            if held is not None and not held.uses_fd:
                access = client.get_access(dax.handle)
                held.count += 1
                return access
            # A drop still queued is not needed any more (NODE_HOLD of the
            # same holder again is harmless); queued again if the hold fails
            taken = self.unholds.take_back(key) if held is None else None
            try:
                access = client.node_hold(
                    dax.node_id,
                    dax.node_epoch,
                    dax.handle,
                    name,
                    boot_id=who.boot_id,
                    pid=who.pid,
                    pid_start=who.pid_start,
                    pid_ns=who.pid_ns,
                )
            except BaseException:
                if taken is not None:
                    self.unholds.put(key, *taken)
                raise
            if held is None:
                self._held[key] = _HeldRegion(1, access.map_fd is not None)
            else:
                if access.map_fd is None:
                    raise LocationError(
                        f"region {dax.handle.region_id}: missing region fd"
                    )
                held.count += 1
            return access

    def release(self, dax: DaxMapping, who: RegionHolder) -> None:
        """Queue the drop once no mapping of the hold is left."""
        name = run_holder(who.holder, dax.node_epoch)
        key = (dax.rm_domain, dax.handle.region_id, name)
        with self._lock:
            held = self._held.get(key)
            if held is not None and held.count > 1:
                held.count -= 1
                return
            self._held.pop(key, None)
            handle, address = dax.handle, dax.rm_address
            self.unholds.put(
                key,
                lambda: _rm_client(address).unhold(handle, name, name),
                f"the hold {name} on region {handle.region_id}",
            )


_HOLDS = RegionHolds()


class CxlRegionMapping:
    """A CXL region mapped while this process holds it in the RM (NODE_HOLD,
    which also checks the handle's token). Page-locked like a DRAM pool."""

    def __init__(
        self,
        info: PoolInfo,
        dax: DaxMapping,
        who: RegionHolder | None,
        holds: RegionHolds | None = None,
    ):
        handle = dax.handle
        if who is None:
            raise LocationError(f"pool {info.pool_id}: no holder to hold it in the RM")
        if handle.length < info.capacity:
            raise LocationError(
                f"pool {info.pool_id}: the region has {handle.length} bytes, "
                f"the pool {info.capacity}"
            )
        holds = holds or _HOLDS
        self._dax, self._who, self._holds = dax, who, holds
        access = holds.acquire(dax, who)
        try:
            mapping = map_node_region(access, handle)
            try:
                self._pool = CpuPool(
                    info.pool_id,
                    info.capacity,
                    info.page_size,
                    medium="cxl",
                    mapping=mapping,
                    shared=True,
                )
            except BaseException:
                mapping.close()
                raise
        except BaseException:
            holds.release(dax, who)  # nothing maps it
            raise

    @property
    def cuda_registered(self) -> bool:
        return self._pool.cuda_registered

    def view(self, offset: int, length: int) -> memoryview:
        return self._pool.view(offset, length)

    def page_lock(self) -> None:
        self._pool.page_lock()

    def close(self) -> None:
        self._pool.close()  # raises while views are held: the hold stays
        if self._pool.unlock_failed:
            logger.error(
                "pool %s: CUDA may still reach it; its RM hold stays until the "
                "process ends",
                self._pool.pool_id,
            )
            return
        self._holds.release(self._dax, self._who)


class _Export:
    __slots__ = ("buffer", "span")

    def __init__(self, view, span):
        # CPython slices and casts retain this managed buffer even after release().
        (self.buffer,) = gc.get_referents(view)
        self.span = weakref.ref(span)

    def live(self):
        # Count views beyond this field and getrefcount's argument.
        return self.span() is not None or sys.getrefcount(self.buffer) > 2


def _can_track_views() -> bool:
    try:
        span = (ctypes.c_ubyte * 1)()
        view = memoryview(span).cast("B")
        export = _Export(view, span)
        del span
        held = export.live()
        view.release()
        released = export.live()
        del view
        if held and released and not export.live():
            return True
    except Exception:
        pass
    logger.error("Cannot track buffer views. Keeping pool mappings until exit.")
    return False


_TRACK_VIEWS = _can_track_views()


class _ViewRefs:
    def __init__(self):
        self._exports: list[_Export] = []
        self._prune_at = 64
        self._untracked = False

    def add(self, view, span):
        if not _TRACK_VIEWS:
            self._untracked = True
            return
        if len(self._exports) >= self._prune_at:
            self._exports = [export for export in self._exports if export.live()]
            self._prune_at = max(64, 2 * len(self._exports))
        self._exports.append(_Export(view, span))

    def __len__(self):
        return 1 if self._untracked else sum(export.live() for export in self._exports)


@dataclass(eq=False)
class MappedPool:
    info: PoolInfo
    node_epoch: str
    mapping: PoolMapping
    _reads: _ViewRefs = field(default_factory=_ViewRefs)
    _writes: _ViewRefs = field(default_factory=_ViewRefs)

    registration: int = 0

    @property
    def read_views(self) -> int:
        return len(self._reads)

    @property
    def views(self) -> int:
        return self.read_views + len(self._writes)

    def view(self, offset: int, length: int, read: bool) -> memoryview:
        """Create tensors directly from this view. Never call release() on it
        or on views from another exporter backed by it.
        """
        backing = self.mapping.view(offset, length)
        span = (ctypes.c_ubyte * length).from_buffer(backing)
        view = memoryview(span).cast("B")
        (self._reads if read else self._writes).add(view, span)
        return view


class PoolMaps:
    def __init__(
        self,
        pin_pools: bool = True,
        map_memfd: Callable[[PoolInfo, int], PoolMapping] = map_dram_memfd,
        map_dax: Callable[[PoolInfo, DaxMapping], PoolMapping] | None = None,
        holder: RegionHolder | None = None,
    ):
        """``holder``: who holds the CXL regions this process maps."""
        self.pin_pools = pin_pools
        self._map_memfd = map_memfd
        self._map_dax = map_dax or (
            lambda info, dax: CxlRegionMapping(info, dax, holder)
        )
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._pools: dict[str, MappedPool] = {}
        # Out of use and not closed yet: waiting for their last view, queued
        # for the closer, or being closed
        self._detached: set[MappedPool] = set()
        self._closes: collections.deque[MappedPool] = collections.deque()
        self._closing: MappedPool | None = None
        # Closes that raised: the mapping and its RM hold stay
        self._failed: set[MappedPool] = set()
        self._closer: threading.Thread | None = None

    def add(self, descriptor: PoolDescriptor, fd: int, node_epoch: str) -> MappedPool:
        """Map a DRAM pool from its memfd; the fd is closed here."""
        info = descriptor.pool
        try:
            if info.kind != PoolKind.DRAM:
                raise LocationError(f"pool {info.pool_id}: a memfd maps DRAM only")
            _check_shape(info)
            mapping = self._map_memfd(info, fd)
        finally:
            os.close(fd)
        return self._install(info, mapping, node_epoch)

    def add_dax(self, descriptor: PoolDescriptor, node_epoch: str) -> MappedPool:
        """Map a CXL region through its RM."""
        info, dax = descriptor.pool, descriptor.dax
        if info.kind != PoolKind.CXL or dax is None:
            raise LocationError(f"pool {info.pool_id}: not a CXL region")
        _check_shape(info)
        return self._install(info, self._map_dax(info, dax), node_epoch)

    def _install(
        self, info: PoolInfo, mapping: PoolMapping, node_epoch: str
    ) -> MappedPool:
        if self.pin_pools:
            mapping.page_lock()
        mapped = MappedPool(info=info, node_epoch=node_epoch, mapping=mapping)
        with self._lock:
            if not _TRACK_VIEWS:
                _KEPT_UNTIL_EXIT.append(mapped)
            old = self._pools.get(info.pool_id)
            self._pools[info.pool_id] = mapped
            if old is not None:
                self._detach(old)
        logger.info(
            "mapped %s (%d MiB, page-locked: %s)",
            info.pool_id,
            info.capacity >> 20,
            mapping.cuda_registered,
        )
        return mapped

    def check(self, location: Location) -> MappedPool:
        """The mapped pool ``location`` lies in; LocationError otherwise."""
        return self._check(
            location.pool_id, location.kind, location.offset, location.length
        )

    def _check(
        self, pool_id: str, kind: PoolKind, offset: int, length: int
    ) -> MappedPool:
        mapped = self._pools.get(pool_id)
        if mapped is None:
            raise LocationError(f"pool {pool_id!r} is not mapped")
        info = mapped.info
        if kind != info.kind:
            raise LocationError(f"kind {kind} is not the pool's {info.kind}")
        if (
            offset < 0
            or length <= 0
            or offset % info.page_size
            or length > info.page_size
            or offset + length > info.capacity
        ):
            raise LocationError(
                f"offset {offset} length {length} is not inside a page of "
                f"{pool_id} ({info.capacity} bytes, pages of {info.page_size})"
            )
        return mapped

    @staticmethod
    def _check_run(
        mapped: MappedPool, node_epoch: str | None, registration: int | None
    ) -> None:
        if registration is not None and mapped.registration != registration:
            raise StaleRunError("pool registration changed")
        if node_epoch is not None and mapped.node_epoch != node_epoch:
            raise StaleRunError(
                f"pool {mapped.info.pool_id!r} is mapped for node run "
                f"{mapped.node_epoch}, not {node_epoch}"
            )

    def view(
        self,
        location: Location,
        length: int | None = None,
        node_epoch: str | None = None,
        *,
        read: bool = False,
        registration: int | None = None,
    ) -> memoryview:
        """Checked bytes of ``location`` (the first ``length``); with
        ``node_epoch``, only through that run's mapping of the pool."""
        n = location.length if length is None else length
        if not 0 < n <= location.length:
            raise LocationError(f"length {n} is not within the location")
        with self._lock:
            mapped = self.check(location)
            self._check_run(mapped, node_epoch, registration)
            return mapped.view(location.offset, n, read)

    def read_views(
        self,
        places: list[tuple[str, PoolKind, int, int, int | None]],
        node_epoch: str | None,
    ) -> list[memoryview | LocationError]:
        """``view(..., read=True)`` of each (pool_id, kind, offset, length,
        registration) under one lock: its view, or the error refusing it. The
        views in one pool are slices of one tracked view of the pages they
        span."""
        out: list = []
        spans: dict[MappedPool, list[tuple[int, int, int]]] = {}
        with self._lock:
            for pool_id, kind, offset, length, registration in places:
                try:
                    mapped = self._check(pool_id, kind, offset, length)
                    self._check_run(mapped, node_epoch, registration)
                except LocationError as e:
                    out.append(e)
                    continue
                spans.setdefault(mapped, []).append((len(out), offset, length))
                out.append(None)
            for mapped, parts in spans.items():
                start = min(offset for _, offset, _ in parts)
                end = max(offset + length for _, offset, length in parts)
                page = mapped.info.page_size
                span = mapped.view(start, -((start - end) // page) * page, True)
                for i, offset, length in parts:
                    out[i] = span[offset - start : offset - start + length]
        return out

    def get(self, pool_id: str) -> MappedPool | None:
        with self._lock:
            return self._pools.get(pool_id)

    def pool_ids(self) -> list[str]:
        with self._lock:
            return list(self._pools)

    def has_old_cxl_reads(self, node_epoch: str) -> bool:
        """Whether a CXL read view still needs an old run's Catalog pin."""
        with self._lock:
            for mapped in (*self._pools.values(), *self._detached):
                if mapped.info.kind == PoolKind.CXL and mapped.node_epoch != node_epoch:
                    if mapped.read_views:
                        return True
        return False

    def page_locked(self) -> bool:
        """Some pool is mapped and every one is registered with CUDA."""
        with self._lock:
            pools = list(self._pools.values())
        return bool(pools) and all(m.mapping.cuda_registered for m in pools)

    def remove(
        self, pool_id: str, expected: MappedPool | None = None, *, defer: bool = False
    ) -> bool:
        """Queue the matching mapping for close. With live views, return False
        unless ``defer`` allows it to close after the last reference drops.
        """
        with self._lock:
            mapped = self._pools.get(pool_id)
            if mapped is None or (expected is not None and mapped is not expected):
                return True
            if not defer and mapped.views:
                return False
            del self._pools[pool_id]
            self._detach(mapped)
        return True

    def remove_all(self) -> list[str]:
        """Take every pool out of use: closed now if no view is held, else
        once its last view is released. Returns their pool_ids."""
        with self._lock:
            pools, self._pools = list(self._pools.values()), {}
            for mapped in pools:
                self._detach(mapped)
        return [m.info.pool_id for m in pools]

    def wait_closed(
        self,
        pool_id: str,
        timeout: float,
        *,
        cancelled: Callable[[], bool] | None = None,
    ) -> bool:
        """Wait for detached mappings to close. With a cancellation predicate,
        recheck it every timeout seconds while the notice is still live."""

        def finished():
            return not any(m.info.pool_id == pool_id for m in self._detached) or any(
                m.info.pool_id == pool_id for m in self._failed
            )

        with self._cv:
            while not self._cv.wait_for(finished, timeout):
                if cancelled is None or cancelled():
                    return False
            return not any(m.info.pool_id == pool_id for m in self._detached)

    def close(
        self, keep: set[str] | frozenset[str] = frozenset(), timeout: float = 10.0
    ) -> None:
        """Unmap every pool but ``keep``, which stay mapped and registered
        until the process ends, and wait up to ``timeout`` for the closes
        queued. Live views keep their detached mapping until the last
        reference drops."""
        with self._lock:
            for pool_id, mapped in self._pools.items():
                if pool_id in keep and _TRACK_VIEWS:
                    _KEPT_UNTIL_EXIT.append(mapped)
                else:
                    self._detach(mapped)
            self._pools.clear()
            # Detached by a lost connection while a view is held, or queued
            # and not started: kept too, and no later view release closes it
            for mapped in list(self._detached):
                if (
                    mapped.info.pool_id in keep
                    and mapped is not self._closing
                    and mapped not in self._failed
                ):
                    self._detached.discard(mapped)
                    if mapped in self._closes:
                        self._closes.remove(mapped)
                    _KEPT_UNTIL_EXIT.append(mapped)
            self._cv.notify_all()
        self.flush(timeout)

    def flush(self, timeout: float) -> bool:
        """Wait for closes of mappings whose views have been released."""
        with self._cv:
            return self._cv.wait_for(
                lambda: self._closing is None and all(m.views for m in self._closes),
                timeout,
            )

    def _detach(self, mapped: MappedPool) -> None:
        """Retire a mapping removed from _pools. Caller holds the lock."""
        self._detached.add(mapped)
        if not _TRACK_VIEWS:
            self._failed.add(mapped)
            self._cv.notify_all()
            return
        self._closes.append(mapped)
        if self._closer is None:
            self._closer = threading.Thread(
                target=self._close_loop, name="maru-pool-close", daemon=True
            )
            self._closer.start()
        self._cv.notify_all()

    def _close_loop(self) -> None:
        delay = 0.05
        while True:
            with self._cv:
                if not self._closes:
                    self._closer = None  # a later close starts a new thread
                    return
                mapped = next((m for m in self._closes if not m.views), None)
                if mapped is None:
                    notified = self._cv.wait(delay)
                    delay = 0.05 if notified else min(2.0, delay * 2)
                    continue
                delay = 0.05
                self._closes.remove(mapped)
                self._closing = mapped
            closed = True
            try:
                # No view is left, so the unmap after the CUDA unregister works
                mapped.mapping.close()
            except Exception:
                closed = False
                logger.exception(
                    "closing the mapping of %s failed", mapped.info.pool_id
                )
            with self._cv:
                self._closing = None
                if closed:
                    self._detached.discard(mapped)
                else:
                    self._failed.add(mapped)  # not retried; wait_closed is False
                self._cv.notify_all()

    def views(self, pool_id: str) -> int:
        with self._lock:
            mapped = self._pools.get(pool_id)
            return mapped.views if mapped else 0


def _check_shape(info: PoolInfo) -> None:
    if info.capacity <= 0 or info.page_size <= 0 or info.capacity % info.page_size:
        raise LocationError(f"pool {info.pool_id}: bad capacity or page size")
