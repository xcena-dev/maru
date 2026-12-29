# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Allocation Manager - Server-side memory allocation lifecycle management."""

import logging
from collections.abc import Callable
from concurrent.futures import Executor, Future
from dataclasses import dataclass
from threading import RLock

from maru_shm import DEFAULT_ADDRESS, AccessType, MaruHandle, MaruShmClient
from maru_shm import client as shm
from maru_shm.client import RegionError, validate_fd_address

logger = logging.getLogger(__name__)

_MAX_REQUESTS = 1024


@dataclass
class AllocationRequest:
    key: tuple[str, str]
    size: int
    result: Future[MaruHandle | None]


@dataclass
class AllocationInfo:
    """Allocation metadata managed by server."""

    handle: MaruHandle
    owner_instance_id: str
    kv_ref_count: int = 0
    owner_connected: bool = True
    legacy_visible: bool = True
    request_id: str | None = None
    requested_size: int = 0


class AllocationManager:
    """Manages memory allocation lifecycle."""

    def __init__(self, rm_address: str | None = None):
        if rm_address is None:
            self.rm_address, self._client = shm.select_local_rm()
            self.cxl_fd = shm.is_unix_rm_address(self.rm_address)
        else:
            self.rm_address = rm_address or DEFAULT_ADDRESS
            self._client = MaruShmClient(address=rm_address)
            self.cxl_fd = self._client.allocation_mode() == AccessType.FD
            if self.cxl_fd:
                self._client.close()
                validate_fd_address(rm_address)
                self._client = MaruShmClient(address=rm_address, fd_required=True)
        self._control = (
            MaruShmClient(address=self.rm_address, fd_required=True)
            if self.cxl_fd
            else self._client
        )
        self._allocations: dict[int, AllocationInfo] = {}  # region_id -> info
        self._lock = RLock()
        self._requests: dict[tuple[str, str], AllocationRequest] = {}

    def _reserve_request(self, request: AllocationRequest) -> Future | None:
        key, size = request.key, request.size
        with self._lock:
            existing = self._requests.get(key)
            if existing is not None:
                if existing.size != size:
                    raise ValueError("Allocation request ID reused with another size")
                return existing.result
            for info in self._allocations.values():
                if (
                    info.owner_connected
                    and (info.owner_instance_id, info.request_id) == key
                ):
                    if info.requested_size != size:
                        raise ValueError(
                            "Allocation request ID reused with another size"
                        )
                    request.result.set_result(info.handle)
                    return request.result
            if len(self._requests) >= _MAX_REQUESTS:
                for old, entry in self._requests.items():
                    if entry.result.done():
                        del self._requests[old]
                        break
                else:
                    raise ValueError("Allocation queue full")
            self._requests[key] = request
        return None

    def submit(
        self,
        instance_id: str,
        size: int,
        request_id: str | None,
        allocate: Callable[[AllocationRequest | None], MaruHandle | None],
        worker: Executor | None,
    ) -> Future[MaruHandle | None]:
        """Share one allocation result across retries, including while queued."""
        result: Future[MaruHandle | None] = Future()
        request = None
        if request_id is not None:
            if not isinstance(request_id, str) or not 1 <= len(request_id) <= 64:
                raise ValueError("Invalid allocation request ID")
            if not isinstance(instance_id, str) or type(size) is not int or size <= 0:
                raise ValueError("Invalid allocation request")
            request = AllocationRequest((instance_id, request_id), size, result)
            replay = self._reserve_request(request)
            if replay is not None:
                return replay

        def cancel():
            with self._lock:
                if request and self._requests.get(request.key) is request:
                    del self._requests[request.key]
                result.cancel()

        def run():
            if not result.set_running_or_notify_cancel():
                return
            try:
                handle = allocate(request)
            except Exception as exc:
                result.set_exception(exc)
            else:
                result.set_result(handle)

        if worker is None:
            run()
        else:
            try:
                job = worker.submit(run)
            except Exception:
                cancel()
                raise
            job.add_done_callback(lambda task: cancel() if task.cancelled() else None)
        return result

    def allocate(
        self,
        instance_id: str,
        size: int,
        dax_path: str = "",
        *,
        legacy_visible: bool = True,
        request: AllocationRequest | None = None,
    ) -> MaruHandle | None:
        """Allocate memory via ShmClient and track ownership.

        ``legacy_visible=False`` reserves a typed storage pool that must not be
        returned by the legacy ``LIST_ALLOCATIONS`` discovery path.
        """
        try:
            handle = self._client.alloc(size, dax_path=dax_path)
        except RegionError:
            raise
        except RuntimeError as e:
            logger.warning(
                "alloc failed for instance=%s size=%d dax_path=%s: %s",
                instance_id,
                size,
                dax_path,
                e,
            )
            return None
        if handle is None:
            return None

        with self._lock:
            if request is not None:
                if self._requests.get(request.key) is not request:
                    self._control.free(handle)
                    return None
                del self._requests[request.key]
            self._allocations[handle.region_id] = AllocationInfo(
                handle=handle,
                owner_instance_id=instance_id,
                kv_ref_count=0,
                owner_connected=True,
                legacy_visible=legacy_visible,
                request_id=request.key[1] if request else None,
                requested_size=size,
            )
        return handle

    def get_handle(self, region_id: int) -> MaruHandle | None:
        """Get the original handle for an allocation."""
        with self._lock:
            info = self._allocations.get(region_id)
            return info.handle if info else None

    def increment_kv_ref(self, region_id: int) -> bool:
        """Increment KV reference count."""
        with self._lock:
            if region_id not in self._allocations:
                return False
            self._allocations[region_id].kv_ref_count += 1
            return True

    def decrement_kv_ref(self, region_id: int) -> bool:
        """Decrement KV reference count and free if needed."""
        with self._lock:
            if region_id not in self._allocations:
                return False

            info = self._allocations[region_id]
            if info.kv_ref_count <= 0:
                logger.warning(
                    "decrement_kv_ref called on region_id=%d with kv_ref_count=%d",
                    region_id,
                    info.kv_ref_count,
                )
                return False
            info.kv_ref_count -= 1

            if info.kv_ref_count == 0 and not info.owner_connected:
                logger.debug(
                    "[FREE] region_id=%d, owner=%s, "
                    "trigger=decrement_kv_ref (kv_ref_count reached 0, owner disconnected)",
                    region_id,
                    info.owner_instance_id,
                )
                self._control.free(info.handle)
                del self._allocations[region_id]

            return True

    def release(self, instance_id: str, region_id: int) -> bool:
        """Mark allocation as released by owner."""
        with self._lock:
            if region_id not in self._allocations:
                return False

            info = self._allocations[region_id]
            if info.owner_instance_id != instance_id:
                return False

            info.owner_connected = False
            info.request_id = None

            if info.kv_ref_count <= 0:
                logger.info(
                    "[FREE] region_id=%d, owner=%s, "
                    "trigger=release (owner disconnected, kv_ref_count=%d)",
                    region_id,
                    instance_id,
                    info.kv_ref_count,
                )
                self._control.free(info.handle)
                del self._allocations[region_id]
            else:
                logger.info(
                    "[DEFERRED] region_id=%d, owner=%s, "
                    "kv_ref_count=%d (memory kept alive for KV readers)",
                    region_id,
                    instance_id,
                    info.kv_ref_count,
                )

            return True

    def disconnect_client(self, instance_id: str) -> None:
        """Handle client disconnection - release all owned allocations."""
        with self._lock:
            for key in list(self._requests):
                if key[0] == instance_id:
                    self._requests.pop(key).result.cancel()
            to_free = []
            for region_id, info in self._allocations.items():
                if info.owner_instance_id == instance_id:
                    info.owner_connected = False
                    info.request_id = None
                    if info.kv_ref_count <= 0:
                        to_free.append(region_id)

            for region_id in to_free:
                info = self._allocations[region_id]
                logger.info(
                    "[FREE] region_id=%d, owner=%s, "
                    "trigger=disconnect (client disconnected, kv_ref_count=%d)",
                    region_id,
                    instance_id,
                    info.kv_ref_count,
                )
                self._control.free(info.handle)
                del self._allocations[region_id]

    def list_allocations(
        self, exclude_instance_id: str | None = None
    ) -> list[MaruHandle]:
        """Return handles for all active allocations.

        Args:
            exclude_instance_id: If set, exclude allocations owned by
                                 this instance (caller's own regions).

        Returns:
            List of MaruHandle for all (or filtered) active allocations.
        """
        with self._lock:
            handles = []
            for info in self._allocations.values():
                if not info.legacy_visible:
                    continue
                if (
                    exclude_instance_id
                    and info.owner_instance_id == exclude_instance_id
                ):
                    continue
                if not info.owner_connected:
                    continue  # owner disconnected — region may be freed soon
                handles.append(info.handle)
            return handles

    def region_owners(self) -> dict[int, str]:
        """Map region_id -> owner_instance_id for all tracked allocations.

        Includes deferred (owner_connected=False) regions, since they still
        occupy CXL memory until their kv_ref_count drops to zero.
        """
        with self._lock:
            return {
                rid: info.owner_instance_id for rid, info in self._allocations.items()
            }

    def allocated_by_instance(self) -> dict[str, tuple[int, int]]:
        """Per-owner allocation totals.

        Returns:
            Mapping of owner_instance_id -> (region_count, allocated_bytes).
            Aggregated over all tracked allocations (connected or deferred).
        """
        with self._lock:
            out: dict[str, list[int]] = {}
            for info in self._allocations.values():
                acc = out.setdefault(info.owner_instance_id, [0, 0])
                acc[0] += 1
                acc[1] += info.handle.length
            return {iid: (acc[0], acc[1]) for iid, acc in out.items()}

    def devices_by_instance(self) -> dict[str, dict[str, int]]:
        """Per-owner allocation bytes broken down by DAX device.

        Returns:
            owner_instance_id -> {dax_path -> allocated_bytes}. The device for
            each region is resolved via the shared-memory client's
            ``get_dax_path`` (served from the cache populated at ``alloc()`` —
            FD regions have no device path).
            Resolution is done outside the lock and is best-effort: any failure
            or missing path falls back to ``"(unknown)"`` so GET_USAGE never
            fails on device breakdown alone.
        """
        with self._lock:
            snapshot = [
                (rid, info.owner_instance_id, info.handle.length)
                for rid, info in self._allocations.items()
            ]
        resolve = getattr(self._client, "get_dax_path", None)
        out: dict[str, dict[str, int]] = {}
        for region_id, instance_id, length in snapshot:
            dax_path = None
            if resolve is not None:
                try:
                    dax_path = resolve(region_id)
                except Exception:  # noqa: BLE001 - never fail usage on this
                    dax_path = None
            per_dev = out.setdefault(instance_id, {})
            key = dax_path or "(unknown)"
            per_dev[key] = per_dev.get(key, 0) + length
        return out

    def get_stats(self) -> dict:
        """Get allocation statistics."""
        with self._lock:
            total_allocated = sum(
                info.handle.length for info in self._allocations.values()
            )
            return {
                "num_allocations": len(self._allocations),
                "total_allocated": total_allocated,
                "active_clients": len(
                    {
                        info.owner_instance_id
                        for info in self._allocations.values()
                        if info.owner_connected
                    }
                ),
            }

    def pool_stats(self) -> list:
        """Get pool stats from resource manager."""
        return self._control.stats()

    def close(self) -> None:
        """Close the resource manager client."""
        for client in (self._client, self._control) if self.cxl_fd else (self._client,):
            try:
                client.close()
            except Exception:
                logger.warning("Failed to close resource manager client", exc_info=True)
