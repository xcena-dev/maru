# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared RPC API methods for sync and async clients.

This mixin extracts the common request-building and response-parsing logic
used by both ``RpcClient`` (sync, REQ socket) and ``RpcAsyncClient``
(async, DEALER socket).  Each concrete subclass only needs to implement
``_send_request(msg_type, data) -> dict``.
"""

from __future__ import annotations

import abc
from typing import Any

from maru_common import (
    AllocationManagerStats,
    BatchExistsKVResponse,
    BatchLookupKVResponse,
    BatchPinKVResponse,
    BatchRegisterKVResponse,
    BatchUnpinKVResponse,
    GetStatsResponse,
    GetUsageResponse,
    InstanceUsage,
    KVManagerStats,
    ListAllocationsResponse,
    LookupKVResponse,
    LookupResult,
    MessageType,
    RequestAllocResponse,
)
from maru_shm import MaruHandle
from maru_shm.constants import FD_ALLOC_ATTEMPTS, RM_RPC_TIMEOUT_S

_FD_ALLOC_TIMEOUT_MS = (FD_ALLOC_ATTEMPTS * RM_RPC_TIMEOUT_S + 5) * 1000


class RpcClientBase(abc.ABC):
    """Mixin providing all RPC API methods on top of ``_send_request``."""

    _cxl_fd = False
    _timeout_ms: int

    def _response_timeout_ms(self, msg_type: MessageType) -> int:
        if self._cxl_fd and msg_type == MessageType.REQUEST_ALLOC:
            return max(self._timeout_ms, _FD_ALLOC_TIMEOUT_MS)
        return self._timeout_ms

    @abc.abstractmethod
    def _send_request(
        self, msg_type: MessageType, data: dict[str, Any]
    ) -> dict[str, Any]:
        """Send a request and block until response.  Implemented by subclasses."""

    # =========================================================================
    # Response Parsing Helpers
    # =========================================================================

    @staticmethod
    def _parse_request_alloc(response: dict) -> RequestAllocResponse:
        if not response.get("success"):
            return RequestAllocResponse(
                success=False, error=response.get("error", "Unknown error")
            )
        handle_data = response.get("handle", {})
        handle = MaruHandle.from_dict(handle_data) if handle_data else None
        return RequestAllocResponse(success=True, handle=handle)

    @staticmethod
    def _check_batch(response: dict, size: int, field: str = "results") -> None:
        values = response.get(field)
        if (
            "error" in response
            or response.get("success", True) is not True
            or not isinstance(values, list)
            or len(values) != size
        ):
            raise ConnectionError(
                f"KV batch failed: {response.get('error', 'invalid reply')}"
            )

    @staticmethod
    def _parse_lookup_kv(response: dict) -> LookupKVResponse:
        if "error" in response or response.get("success", True) is not True:
            raise ConnectionError(
                f"KV lookup failed: {response.get('error', 'invalid reply')}"
            )
        found = response.get("found", False)
        if not found:
            return LookupKVResponse(found=False)
        handle = None
        if "handle" in response:
            handle = MaruHandle.from_dict(response["handle"])
        return LookupKVResponse(
            found=True,
            handle=handle,
            kv_offset=response.get("kv_offset", 0),
            kv_length=response.get("kv_length", 0),
        )

    @staticmethod
    def _parse_list_allocations(response: dict) -> ListAllocationsResponse:
        if not response.get("success"):
            return ListAllocationsResponse(
                success=False, error=response.get("error", "Unknown error")
            )
        handles = [
            MaruHandle.from_dict(alloc_data)
            for alloc_data in response.get("allocations", [])
        ]
        return ListAllocationsResponse(success=True, allocations=handles)

    @staticmethod
    def _parse_batch_lookup_kv(response: dict) -> BatchLookupKVResponse:
        entries = []
        for entry_data in response.get("entries", []):
            found = entry_data.get("found", False)
            handle = None
            if found and "handle" in entry_data and entry_data["handle"]:
                handle = MaruHandle.from_dict(entry_data["handle"])
            entries.append(
                LookupResult(
                    found=found,
                    handle=handle,
                    kv_offset=entry_data.get("kv_offset", 0),
                    kv_length=entry_data.get("kv_length", 0),
                )
            )
        return BatchLookupKVResponse(entries=entries)

    # =========================================================================
    # Allocation Management
    # =========================================================================

    @staticmethod
    def _alloc_payload(instance_id: str, size: int, request_id: str | None) -> dict:
        data = {"instance_id": instance_id, "size": size}
        if request_id is not None:
            data["request_id"] = request_id
        return data

    def request_alloc(
        self, instance_id: str, size: int, *, request_id: str | None = None
    ) -> RequestAllocResponse:
        """Request a new memory allocation.

        Args:
            instance_id: Client instance identifier
            size: Requested size in bytes
            request_id: Reuse this ID only to retry the same allocation.

        Returns:
            RequestAllocResponse with handle on success
        """
        response = self._send_request(
            MessageType.REQUEST_ALLOC,
            self._alloc_payload(instance_id, size, request_id),
        )
        return self._parse_request_alloc(response)

    def list_allocations(
        self, exclude_instance_id: str | None = None
    ) -> ListAllocationsResponse:
        """List all active allocations from the server.

        Args:
            exclude_instance_id: Exclude own allocations.

        Returns:
            ListAllocationsResponse with list of MaruHandle.
        """
        data: dict = {}
        if exclude_instance_id:
            data["exclude_instance_id"] = exclude_instance_id
        response = self._send_request(MessageType.LIST_ALLOCATIONS, data)
        return self._parse_list_allocations(response)

    def return_alloc(self, instance_id: str, region_id: int) -> bool:
        """Return an allocation back to the server.

        Args:
            instance_id: Client instance identifier
            region_id: Region ID to return

        Returns:
            True if successful
        """
        response = self._send_request(
            MessageType.RETURN_ALLOC,
            {"instance_id": instance_id, "region_id": region_id},
        )
        return response.get("success", False)

    # =========================================================================
    # KV Operations
    # =========================================================================

    def register_kv(
        self, key: str, region_id: int, kv_offset: int, kv_length: int
    ) -> bool:
        """Register a KV entry.

        Args:
            key: Chunk key string
            region_id: Region ID of the allocation
            kv_offset: Offset within the allocation
            kv_length: Size of the KV data

        Returns:
            True if newly registered, False if already existed
        """
        response = self._send_request(
            MessageType.REGISTER_KV,
            {
                "key": key,
                "region_id": region_id,
                "kv_offset": kv_offset,
                "kv_length": kv_length,
            },
        )
        if "error" in response:
            raise ConnectionError(f"register_kv RPC failed: {response['error']}")
        return response.get("is_new", False)

    def lookup_kv(self, key: str) -> LookupKVResponse:
        """Lookup a KV entry by key.

        Args:
            key: Chunk key string

        Returns:
            LookupKVResponse with handle and kv location if found
        """
        response = self._send_request(MessageType.LOOKUP_KV, {"key": key})
        return self._parse_lookup_kv(response)

    def exists_kv(self, key: str, *, require_reply: bool = False) -> bool:
        """Check if a KV entry exists.

        Args:
            key: Chunk key string
            require_reply: Raise ConnectionError on an inconclusive result.

        Returns:
            True if exists
        """
        response = self._send_request(MessageType.EXISTS_KV, {"key": key})
        if require_reply and (
            "error" in response
            or response.get("success", True) is not True
            or not isinstance(response.get("exists"), bool)
        ):
            raise ConnectionError(
                f"EXISTS_KV failed: {response.get('error', 'invalid reply')}"
            )
        return response.get("exists", False)

    def pin_kv(self, key: str) -> bool:
        """Check if a KV entry exists and pin it atomically.

        Args:
            key: Chunk key string

        Returns:
            True if exists (and was pinned)
        """
        response = self._send_request(MessageType.PIN_KV, {"key": key})
        return response.get("exists", False)

    def unpin(self, key: str) -> bool:
        """Unpin a KV entry, making it eligible for eviction.

        Args:
            key: Chunk key string

        Returns:
            True if unpinned successfully
        """
        response = self._send_request(MessageType.UNPIN_KV, {"key": key})
        return response.get("success", False)

    def delete_kv(self, key: str) -> bool:
        """Delete a KV entry.

        Args:
            key: Chunk key string

        Returns:
            True if deleted successfully
        """
        response = self._send_request(MessageType.DELETE_KV, {"key": key})
        return response.get("success", False)

    # =========================================================================
    # Batch KV Operations
    # =========================================================================

    def batch_register_kv(
        self, entries: list[tuple[str, int, int, int]]
    ) -> BatchRegisterKVResponse:
        """Register multiple KV entries in a single RPC call.

        Args:
            entries: List of (key, region_id, kv_offset, kv_length) tuples

        Returns:
            BatchRegisterKVResponse with results for each entry
        """
        entries_data = [
            {
                "key": key,
                "region_id": region_id,
                "kv_offset": kv_offset,
                "kv_length": kv_length,
            }
            for key, region_id, kv_offset, kv_length in entries
        ]
        response = self._send_request(
            MessageType.BATCH_REGISTER_KV, {"entries": entries_data}
        )
        self._check_batch(response, len(entries))
        return BatchRegisterKVResponse(
            success=response.get("success", False),
            results=response.get("results", []),
        )

    def batch_lookup_kv(self, keys: list[str]) -> BatchLookupKVResponse:
        """Lookup multiple KV entries in a single RPC call.

        Args:
            keys: List of chunk key strings

        Returns:
            BatchLookupKVResponse with results for each key
        """
        response = self._send_request(MessageType.BATCH_LOOKUP_KV, {"keys": keys})
        self._check_batch(response, len(keys), "entries")
        return self._parse_batch_lookup_kv(response)

    def batch_exists_kv(self, keys: list[str]) -> BatchExistsKVResponse:
        """Check existence of multiple KV entries in a single RPC call.

        Args:
            keys: List of chunk key strings

        Returns:
            BatchExistsKVResponse with results for each key
        """
        response = self._send_request(MessageType.BATCH_EXISTS_KV, {"keys": keys})
        self._check_batch(response, len(keys))
        return BatchExistsKVResponse(results=response.get("results", []))

    def batch_pin_kv(self, keys: list[str]) -> BatchPinKVResponse:
        """Check existence and pin multiple KV entries in a single RPC call."""
        response = self._send_request(MessageType.BATCH_PIN_KV, {"keys": keys})
        self._check_batch(response, len(keys))
        return BatchPinKVResponse(results=response.get("results", []))

    def batch_unpin(self, keys: list[str]) -> BatchUnpinKVResponse:
        """Unpin multiple KV entries in a single RPC call."""
        response = self._send_request(MessageType.BATCH_UNPIN_KV, {"keys": keys})
        self._check_batch(response, len(keys))
        return BatchUnpinKVResponse(results=response.get("results", []))

    # =========================================================================
    # Admin Operations
    # =========================================================================

    def get_stats(self) -> GetStatsResponse:
        """Get server statistics.

        Returns:
            GetStatsResponse with KV and allocation manager stats
        """
        response = self._send_request(MessageType.GET_STATS, {})
        kv_data = response.get("kv_manager", {})
        alloc_data = response.get("allocation_manager", {})
        return GetStatsResponse(
            kv_manager=KVManagerStats(
                total_entries=kv_data.get("total_entries", 0),
                total_size=kv_data.get("total_size", 0),
            ),
            allocation_manager=AllocationManagerStats(
                num_allocations=alloc_data.get("num_allocations", 0),
                total_allocated=alloc_data.get("total_allocated", 0),
                active_clients=alloc_data.get("active_clients", 0),
            ),
            stats_manager=response.get("stats_manager", {}),
            cxl_pool=response.get("cxl_pool", {}),
        )

    def get_usage(self) -> GetUsageResponse:
        """Get per-instance CXL usage and shared pool totals.

        Returns:
            GetUsageResponse with one InstanceUsage per owner_instance_id
            plus pool_total / pool_free (shared device capacity).

        Raises:
            ConnectionError: If the request fails (timeout / transport error)
                or the server returns an error — including older servers that
                predate GET_USAGE and cannot decode the message. This makes a
                failed request distinguishable from a healthy-but-empty server.
        """
        response = self._send_request(MessageType.GET_USAGE, {})
        if "error" in response:
            raise ConnectionError(f"get_usage RPC failed: {response['error']}")
        instances = [
            InstanceUsage(
                instance_id=i.get("instance_id", ""),
                regions=i.get("regions", 0),
                allocated=i.get("allocated", 0),
                used=i.get("used", 0),
                devices=i.get("devices", {}),
            )
            for i in response.get("instances", [])
        ]
        return GetUsageResponse(
            instances=instances,
            pool_total=response.get("pool_total", 0),
            pool_free=response.get("pool_free", 0),
        )

    def report_stats(self, entries: list[dict]) -> None:
        """Report client-side handler timings to server."""
        self._send_request(MessageType.REPORT_STATS, {"entries": entries})

    def heartbeat(self) -> bool:
        """Send heartbeat to server.

        Returns:
            True if server responded
        """
        response = self._send_request(MessageType.HEARTBEAT, {})
        return "error" not in response

    def handshake(self) -> dict:
        """Perform handshake with server. Returns server config (rm_address, etc.)."""
        self._cxl_fd = False
        response = self._send_request(MessageType.HANDSHAKE, {})
        self._cxl_fd = uses_cxl_fd(response)
        return response


def uses_cxl_fd(handshake: dict) -> bool:
    capabilities = handshake.get("capabilities")
    return isinstance(capabilities, list) and "cxl_fd" in capabilities
