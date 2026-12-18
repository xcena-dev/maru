# SPDX-License-Identifier: Apache-2.0
"""Mapped node pools and explicit read-buffer ownership."""

import ctypes
import errno
import logging
import mmap
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from threading import RLock

from maru_common.storage_types import StorageLocation

logger = logging.getLogger(__name__)

# One madvise call holds the GIL for as long as it runs, about 13 s for 72 GiB,
# and with it the storage client's heartbeat and every other thread of the
# worker; the prefault runs in steps of this size instead.
_PREFAULT_STEP = 1 << 30
_MEMINFO = "/proc/meminfo"
_SELF_CGROUP = "/proc/self/cgroup"
_CGROUP_ROOT = Path("/sys/fs/cgroup")


def _available_memory(*, staging_headroom: bool = False) -> int | None:
    """Bytes the process can still commit before the OOM killer acts.

    MemAvailable, capped by the headroom of each cgroup (v2) on the way to the
    root that limits memory. Reclaimable page cache counts as available in
    both. The NUMA binding of the process is not taken into account.

    Returns:
        The bytes, or None if /proc/meminfo does not tell.
    """
    try:
        with open(_MEMINFO) as meminfo:
            sizes = {
                line.split()[0]: int(line.split()[1]) << 10
                for line in meminfo
                if line.startswith(("MemAvailable:", "MemTotal:"))
            }
            available = sizes["MemAvailable:"]
            if staging_headroom:
                available -= max((sizes["MemTotal:"] + 9) // 10, 4 << 30)
    except (OSError, ValueError, IndexError, KeyError):
        return None
    try:
        with open(_SELF_CGROUP) as cgroup:
            path = next(line[3:].strip() for line in cgroup if line.startswith("0::"))
    except (OSError, StopIteration):
        return available
    group = _CGROUP_ROOT / path.lstrip("/")
    while True:
        try:
            limit = (group / "memory.max").read_text().strip()
            if limit != "max":
                stat = dict(
                    line.split()
                    for line in (group / "memory.stat").read_text().splitlines()
                )
                available = min(
                    available,
                    int(limit)
                    - int((group / "memory.current").read_text())
                    + int(stat.get("active_file", 0))
                    + int(stat.get("inactive_file", 0)),
                )
        except (OSError, ValueError):
            pass
        if group == _CGROUP_ROOT or group == group.parent:
            return available
        group = group.parent


@dataclass(eq=False)
class CpuReadLease:
    """Keep the pool alive until the caller's final read/copy completes.

    Call release() on the lease or use it as a context manager.
    Create tensors directly from ``view``. Never call release() on the view
    or on a view from another buffer exporter backed by it.
    """

    view: memoryview
    location: StorageLocation
    _release: Callable[[], None]
    _released: bool = False

    def release(self) -> None:
        if not self._released:
            self._released = True
            self.view.release()
            self._release()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.release()


class CpuPool:
    def __init__(
        self,
        pool_id: str,
        capacity: int,
        page_size: int,
        *,
        medium: str = "cpu",
        mapping: mmap.mmap | None = None,
        shared: bool = False,
    ):
        if capacity < page_size or page_size <= 0 or capacity % page_size:
            raise ValueError(
                "CPU pool capacity must be a positive multiple of page size"
            )
        self.pool_id = pool_id
        # A mapping other processes write too (a node's memfd pool)
        self._shared = shared
        self.capacity = capacity
        self.page_size = page_size
        self.medium = medium
        if mapping is not None and len(mapping) < capacity:
            raise ValueError("Mapped region is smaller than the pool capacity")
        self._mapping = mapping if mapping is not None else mmap.mmap(-1, capacity)
        self._lock = RLock()
        self._closed = False
        # Whether the pool is registered with CUDA (see page_lock), and whether
        # unregistering it failed
        self.cuda_registered = False
        self.unlock_failed = False
        self._cuda_address = 0

    def page_lock(self, keepalive: Callable[[], None] | None = None) -> None:
        """Fault the pool in and register it with CUDA, best effort.

        Prefaulting writes every page once, so that neither the registration
        nor a later store faults them in one at a time; ``MARU_PREFAULT=0``
        skips it, as for CXL regions. Both commit the whole pool, so a CPU
        pool larger than the memory available is left pageable: the kernel
        answers that with the OOM killer, not with an error. On any failure
        the pool stays pageable. A pool that is already registered is left
        as it is.

        Args:
            keepalive: Called after each prefault step and after the
                registration, to keep the connection alive while
                the pool is registered.
        """
        if self.cuda_registered:
            return
        if self._closed:
            raise RuntimeError("CPU pool is closed")
        from maru_handler.memory.mapper import _PREFAULT_ENABLED

        try:
            import torch

            if not torch.cuda.is_available():
                return
        except ImportError:
            return
        name = f"{self.medium.upper()} pool {self.pool_id}"
        if self.medium == "cpu":
            available = _available_memory()
            if available is not None and self.capacity > available:
                logger.warning(
                    "The %s (%d MiB) is larger than the memory available "
                    "(%d MiB), so it stays pageable: page-locking commits the "
                    "whole pool at once. Lower its size",
                    name,
                    self.capacity >> 20,
                    available >> 20,
                )
                return
        logger.info("Page-locking the %s: %d MiB", name, self.capacity >> 20)
        t0 = time.monotonic()
        if _PREFAULT_ENABLED and not self._prefault(name, keepalive):
            return
        try:
            self._register(name, time.monotonic() - t0)
        finally:
            if keepalive is not None:
                keepalive()

    def _register(self, name: str, prefault_seconds: float) -> None:
        """Register the pool with CUDA; on failure it stays pageable."""
        import torch

        from maru_handler.memory.mapper import _clear_cuda_sticky_error, _cuda_rc

        t1 = time.monotonic()
        try:
            address = ctypes.addressof(ctypes.c_char.from_buffer(self._mapping))
            rc = _cuda_rc(
                torch.cuda.cudart().cudaHostRegister(address, self.capacity, 0)
            )
        except (RuntimeError, OSError) as exc:
            logger.warning(
                "cudaHostRegister failed for the %s: %s; it stays pageable",
                name,
                exc,
            )
            return
        if rc != 0:
            # As for CXL regions (see DaxMapper.map_region): clear the
            # per-thread sticky error so that a later, unrelated CUDA call
            # does not fail with it.
            _clear_cuda_sticky_error()
            logger.warning(
                "cudaHostRegister failed for the %s (%d bytes): rc=%d; it "
                "stays pageable, and GPU copies take the pageable path",
                name,
                self.capacity,
                rc,
            )
            return
        self._cuda_address = address
        self.cuda_registered = True
        logger.info(
            "Page-locked the %s: %d MiB (prefault %.1f s, CUDA registration %.1f s)",
            name,
            self.capacity >> 20,
            prefault_seconds,
            time.monotonic() - t1,
        )

    def _prefault(self, name: str, keepalive: Callable[[], None] | None) -> bool:
        """Fault every page of the pool in writable, one step at a time.

        Returns:
            False if the kernel refused for another reason than lacking
            MADV_POPULATE_WRITE (before 5.14); the pool is then left pageable.
        """
        from maru_handler.memory.mapper import _MADV_POPULATE_WRITE, _PAGE_SIZE

        populate = True
        for offset in range(0, self.capacity, _PREFAULT_STEP):
            end = min(offset + _PREFAULT_STEP, self.capacity)
            if populate:
                try:
                    self._mapping.madvise(_MADV_POPULATE_WRITE, offset, end - offset)
                except OSError as exc:
                    if exc.errno not in (errno.EINVAL, errno.ENOSYS):
                        logger.warning(
                            "Prefaulting the %s failed after %d MiB: %s; it "
                            "stays pageable",
                            name,
                            offset >> 20,
                            exc,
                        )
                        return False
                    populate = False
            if not populate and self._shared:
                # Another process may write a byte between our read and write
                # back; the pages are allocated already, so reads suffice
                for page in range(offset, end, _PAGE_SIZE):
                    self._mapping[page]
            elif not populate:
                # Kernels before 5.14. Writing each page's first byte back
                # faults it in writable without changing what it holds; a
                # read would map the shared zero page of an anonymous pool.
                for page in range(offset, end, _PAGE_SIZE):
                    self._mapping[page] = self._mapping[page]
            if keepalive is not None:
                keepalive()
        return True

    def _page_unlock(self) -> None:
        """Unregister the pool from CUDA, before its mapping is closed. A
        failure is kept in ``unlock_failed``: the GPU may still reach it."""
        if not self.cuda_registered:
            return
        self.cuda_registered = False
        try:
            import torch

            from maru_handler.memory.mapper import _clear_cuda_sticky_error, _cuda_rc

            rc = _cuda_rc(torch.cuda.cudart().cudaHostUnregister(self._cuda_address))
            if rc != 0:
                _clear_cuda_sticky_error()
                self.unlock_failed = True
                logger.warning(
                    "cudaHostUnregister failed for the %s pool %s: rc=%d",
                    self.medium.upper(),
                    self.pool_id,
                    rc,
                )
        except (ImportError, RuntimeError, OSError) as exc:
            self.unlock_failed = True
            logger.warning(
                "cudaHostUnregister failed for the %s pool %s: %s",
                self.medium.upper(),
                self.pool_id,
                exc,
            )

    def view(self, offset: int, length: int) -> memoryview:
        """Bytes of the mapping at ``offset``; the caller releases the view."""
        return memoryview(self._mapping)[offset : offset + length]

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
            self._page_unlock()
            try:
                self._mapping.close()
            except BufferError:
                # Caller-held views/tensors keep the retired mapping alive.
                # Never forcibly unmap or return those bytes to another pool.
                raise RuntimeError(
                    f"Release exported {self.medium.upper()} buffers before closing the pool"
                ) from None
