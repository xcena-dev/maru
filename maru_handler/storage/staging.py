# SPDX-License-Identifier: Apache-2.0
"""Page-sized host slots between GPU memory and RDMA transfers."""

from __future__ import annotations

import ctypes
import fcntl
import logging
import mmap
import os
import sys
import threading
from collections import deque

from maru_common.memfd import F_GET_SEALS, SIZE_SEALS

logger = logging.getLogger(__name__)


class StagingBuffer:
    """Fixed-size slots carved from one anonymous mapping."""

    def __init__(self, capacity: int, slot_bytes: int):
        count = capacity // slot_bytes
        if count < 1:
            raise ValueError("remote staging capacity must hold at least one slot")
        self.slot_bytes = slot_bytes
        self.count = count
        self.nbytes = count * slot_bytes
        self._mapping = mmap.mmap(-1, self.nbytes)
        self._view = memoryview(self._mapping)
        from maru_remote.transport import buffer_address

        self.address = buffer_address(self._view)
        self._free: deque[int] = deque(range(count))
        self._free_lock = threading.Lock()  # engine, loader and store threads
        self.cuda_registered = False
        # Slots that stores leave free so that a concurrent load finds room
        self.load_reserve = 0

    def cuda_register(self) -> bool:
        """Page-lock the buffer for CUDA so GPU copies and kernels can read it.

        Best effort, as for mapped CXL regions: on failure the buffer stays
        pageable and callers use their pageable-copy path.

        Returns:
            Whether the buffer is now registered with CUDA.
        """
        if self.cuda_registered:
            return True
        try:
            import torch

            if not torch.cuda.is_available():
                return False
            from maru_handler.memory.mapper import _clear_cuda_sticky_error, _cuda_rc

            rc = _cuda_rc(
                torch.cuda.cudart().cudaHostRegister(self.address, self.nbytes, 0)
            )
            if rc != 0:
                _clear_cuda_sticky_error()
                logger.warning(
                    "cudaHostRegister of the remote staging buffer failed: rc=%d", rc
                )
                return False
        except (ImportError, RuntimeError, OSError) as exc:
            logger.warning(
                "cudaHostRegister of the remote staging buffer failed: %s", exc
            )
            return False
        self.cuda_registered = True
        return True

    def take(self, n: int = 1, keep: int = 0) -> list[int] | None:
        """Take ``n`` free slots, leaving at least ``keep`` free.

        Returns None (and takes nothing) if that is not possible.
        """
        with self._free_lock:
            if len(self._free) - n < keep:
                return None
            return [self._free.popleft() for _ in range(n)]

    def give(self, slot: int) -> None:
        """Return one slot."""
        with self._free_lock:
            self._free.append(slot)

    def free_count(self) -> int:
        """Number of free slots."""
        with self._free_lock:
            return len(self._free)

    def load_capacity(self) -> int:
        """Slots the next load batch may take: the free slots, at most the
        load reserve when there is one."""
        with self._free_lock:
            free = len(self._free)
        return min(free, self.load_reserve) if self.load_reserve else free

    def view(self, slot: int) -> memoryview:
        """Writable view of one whole slot."""
        start = slot * self.slot_bytes
        return self._view[start : start + self.slot_bytes]

    def addr(self, slot: int) -> int:
        """Address of the first byte of a slot."""
        return self.address + slot * self.slot_bytes

    def close(self) -> bool:
        """Return whether the mapping was released before returning."""
        self.cuda_unregister(self.address)
        if self._mapping is None:
            return False
        self._view.release()
        try:
            self._mapping.close()
        except BufferError:
            # External views own the mmap directly. Its final reference will
            # unmap it; DETACH must not claim this staging budget is free yet.
            self._mapping = None
            return False
        return True

    def cuda_unregister(self, address):
        if self.cuda_registered:
            import torch

            from maru_handler.memory.mapper import _clear_cuda_sticky_error, _cuda_rc

            rc = _cuda_rc(torch.cuda.cudart().cudaHostUnregister(address))
            if rc != 0:
                _clear_cuda_sticky_error()
                raise RuntimeError(f"cudaHostUnregister of worker staging failed: {rc}")
            self.cuda_registered = False


_libc = ctypes.CDLL(None, use_errno=True)
_libc.mmap.argtypes = [
    ctypes.c_void_p,
    ctypes.c_size_t,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_long,
]
_libc.mmap.restype = ctypes.c_void_p
_libc.madvise.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
_libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]


class SharedStaging:
    """One sealed ATTACH mapping. Only its backing owns exported memory."""

    cuda_register = StagingBuffer.cuda_register
    cuda_unregister = StagingBuffer.cuda_unregister

    def __init__(self, fd, size, page):
        self.nbytes, self.slot_bytes = size, page
        self.cuda_registered = False
        try:
            if (
                page <= 0
                or size < 2 * page
                or size % page
                or os.fstat(fd).st_size != size
                or fcntl.fcntl(fd, F_GET_SEALS) & SIZE_SEALS != SIZE_SEALS
            ):
                raise ValueError("invalid SSD staging descriptor")
            self.count = size // page
            addr = _libc.mmap(
                None, size, mmap.PROT_READ | mmap.PROT_WRITE, mmap.MAP_SHARED, fd, 0
            )
            if addr == ctypes.c_void_p(-1).value:
                raise OSError(ctypes.get_errno(), "SSD staging mmap failed")
            try:
                if _libc.madvise(addr, size, mmap.MADV_DONTFORK):
                    raise OSError(ctypes.get_errno(), "SSD staging madvise failed")
                self.backing = (ctypes.c_ubyte * size).from_address(addr)
                self.address = addr
            except BaseException:
                _libc.munmap(addr, size)
                raise
        finally:
            os.close(fd)
        if self.references() != _BASE_REFS:
            logger.error("unexpected SSD staging backing references")

    def references(self):
        return sys.getrefcount(self.backing)

    def has_exports(self):
        return bool(self.address) and self.references() > _BASE_REFS

    def view(self, slot):
        if not self.address:
            raise ValueError("SSD staging retired")
        start = slot * self.slot_bytes
        return memoryview(self.backing).cast("B")[start : start + self.slot_bytes]

    def take_address(self):
        if self.address and self.references() == _BASE_REFS:
            addr, self.address = self.address, 0
            return addr
        if self.address and self.references() < _BASE_REFS:
            logger.error("SSD staging reference count below baseline")
        return None

    def unmap(self, addr):
        self.cuda_unregister(addr)
        if _libc.munmap(addr, self.nbytes):
            raise OSError(ctypes.get_errno(), "SSD staging munmap failed")
        self.backing = None


def _probe_refs():
    probe = SharedStaging.__new__(SharedStaging)
    probe.backing = ctypes.c_ubyte()
    return probe.references()


_BASE_REFS = _probe_refs()
