# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""CxlMemoryAdapter — LMCache MemoryAllocatorInterface adapter over MaruHandler.

Adapts Maru's page-based CXL memory to LMCache's MemoryObj interface.
Pre-creates canonical KV objects per page via MaruHandler's region callback;
other allocation layouts use independent zero-copy views over those pages.
Address encoding uses bit-packing: (region_id << 32) | page_index.
"""

import threading

import torch

try:
    from lmcache.v1.common.logging import init_logger
except ImportError:  # LMCache 0.5.8 and earlier
    from lmcache.logging import init_logger
from lmcache.v1.memory_management import (
    MemoryAllocatorInterface,
    MemoryFormat,
    MemoryObj,
    MemoryObjMetadata,
    TensorMemoryObj,
)

from maru_handler import MaruHandler
from maru_handler.memory import AllocHandle

logger = init_logger(__name__)


class CxlMemoryAdapter(MemoryAllocatorInterface):
    """LMCache MemoryAllocatorInterface adapter backed by Maru CXL shared memory.

    Adapter design: MaruHandler owns memory management (regions, pages).
    This class translates between Maru's page allocation and LMCache's
    MemoryObj interface by pre-creating TensorMemoryObj per page.

    Pool building is driven entirely by MaruHandler's region-added callback:
    - On registration: replays for existing regions (initial pool build)
    - On expansion: fires for newly added regions

    Address encoding: (region_id << 32) | page_index — stateless O(1)
    bidirectional conversion, no cumulative offset table needed.
    """

    def __init__(
        self,
        handler: MaruHandler,
        shapes: list[torch.Size],
        dtypes: list[torch.dtype],
        fmt: MemoryFormat,
        chunk_size: int,
    ):
        self._handler = handler
        self._lock = threading.Lock()

        # LMCache metadata for MemoryObj construction
        self._shapes = list(shapes)
        self._dtypes = list(dtypes)
        self._fmt = fmt
        self._chunk_size = chunk_size

        # Pre-created MemoryObj pool: region_id -> [MemoryObj per page]
        self._pool: dict[int, list[TensorMemoryObj]] = {}

        # Register callback — replays for existing regions, fires on expansion
        self._handler.set_on_region_added(self._on_region_added)

    # =========================================================================
    # Address Encoding
    # =========================================================================

    @staticmethod
    def encode_address(region_id: int, page_index: int) -> int:
        """Encode (region_id, page_index) into a single integer."""
        return (region_id << 32) | page_index

    @staticmethod
    def decode_address(address: int) -> tuple[int, int]:
        """Decode a single integer into (region_id, page_index)."""
        return (address >> 32, address & 0xFFFFFFFF)

    # =========================================================================
    # Pool Management
    # =========================================================================

    def _on_region_added(self, region_id: int, page_count: int) -> None:
        """Callback from MaruHandler when a region is added.

        Builds the MemoryObj pool for the region. Called both during
        initial registration (replay) and on region expansion.

        Args:
            region_id: The region ID.
            page_count: Number of pages in the region.
        """
        logger.debug("[Maru] on_region_added region=%d pages=%d", region_id, page_count)
        self._build_region_pool(region_id, page_count)

    def _build_region_pool(self, region_id: int, page_count: int) -> None:
        """Pre-create MemoryObjs for all pages in a region.

        Args:
            region_id: The region ID.
            page_count: Number of pages in the region.
        """
        chunk_size = self._chunk_size
        objs: list[TensorMemoryObj] = []

        for pid in range(page_count):
            offset = pid * chunk_size
            buf = self._handler.get_buffer_view(region_id, offset, chunk_size)
            if buf is None:
                logger.error(
                    "[Maru] buffer view failed region=%d page=%d, aborting pool",
                    region_id,
                    pid,
                )
                return

            # TensorMemoryObj's group offsets are in bytes, even when
            # groups use different dtypes. Keep the backing view untyped.
            tensor = torch.frombuffer(buf, dtype=torch.uint8)

            metadata = MemoryObjMetadata(
                shape=self._shapes[0],
                dtype=self._dtypes[0],
                address=self.encode_address(region_id, pid),
                phy_size=chunk_size,
                ref_count=1,
                fmt=self._fmt,
                shapes=list(self._shapes),
                dtypes=list(self._dtypes),
            )
            objs.append(TensorMemoryObj(tensor, metadata, parent_allocator=None))

        with self._lock:
            self._pool[region_id] = objs

        logger.debug("[Maru] pool built region=%d pages=%d", region_id, len(objs))

    def ensure_region_pool(self, region_id: int) -> bool:
        """Ensure pool exists for a region (on-demand for shared regions).

        Args:
            region_id: The region ID.

        Returns:
            True if pool exists or was successfully created.
        """
        with self._lock:
            if region_id in self._pool:
                return True

        page_count = self._handler.get_region_page_count(region_id)
        if page_count is None:
            return False

        # Double-check: another thread may have built it concurrently
        with self._lock:
            if region_id in self._pool:
                return True

        self._build_region_pool(region_id, page_count)
        return region_id in self._pool

    # =========================================================================
    # MemoryAllocatorInterface
    # =========================================================================

    def allocate(
        self,
        shapes: torch.Size | list[torch.Size],
        dtypes: torch.dtype | list[torch.dtype],
        fmt: MemoryFormat = MemoryFormat.UNDEFINED,
        allocator_type: str | None = None,
    ) -> MemoryObj | None:
        """Allocate a CXL page with the requested tensor layout.

        Canonical KV requests reuse pre-created pool objects. Other layouts
        get independent metadata and a zero-copy byte view of the same page
        pool, so KV and serialized scratch buffers can coexist in flight.
        Requests larger than a single page cannot be satisfied.

        Args:
            shapes: Tensor shape(s) exposed by the returned object.
            dtypes: Tensor dtype(s) exposed by the returned object.
            fmt: Memory format. UNDEFINED inherits the canonical format only
                for full/partial KV layouts; scratch layouts remain UNDEFINED.
            allocator_type: Unused, for interface compatibility.

        Returns:
            TensorMemoryObj viewing a pool page, or None on failure.
        """
        shapes_list, dtypes_list = self._adapt_shapes_and_dtypes(shapes, dtypes)

        size = 0
        for shape, dtype in zip(shapes_list, dtypes_list, strict=True):
            size += shape.numel() * dtype.itemsize

        if size <= 0 or size > self._chunk_size:
            return None

        try:
            handle = self._handler.alloc(size=size)
        except (ValueError, RuntimeError) as e:
            logger.debug("[Maru] alloc failed: %s", e)
            return None

        rid, pid = handle.region_id, handle.page_index

        with self._lock:
            region_pool = self._pool.get(rid)

        if region_pool is None or pid >= len(region_pool):
            logger.error("[Maru] pool miss region=%d page=%d", rid, pid)
            self._handler.free(handle)
            return None

        obj = region_pool[pid]
        logger.debug("[Maru] allocate rid=%d pid=%d size=%d", rid, pid, size)

        if fmt == MemoryFormat.UNDEFINED and self._is_kv_layout(
            shapes_list, dtypes_list
        ):
            fmt = self._fmt
        if (
            shapes_list == self._shapes
            and dtypes_list == self._dtypes
            and fmt == self._fmt
        ):
            return obj
        return self._create_layout_view(obj, shapes_list, dtypes_list, fmt, size)

    def batched_allocate(
        self,
        shapes: torch.Size | list[torch.Size],
        dtypes: torch.dtype | list[torch.dtype],
        batch_size: int,
        fmt: MemoryFormat = MemoryFormat.UNDEFINED,
        allocator_type: str | None = None,
    ) -> list[MemoryObj] | None:
        """Allocate multiple CXL-backed MemoryObjs.

        Args:
            shapes: Tensor shape(s) (same for each allocation).
            dtypes: Tensor dtype(s) (same for each allocation).
            batch_size: Number of allocations.
            fmt: Memory format.
            allocator_type: Unused, for interface compatibility.

        Returns:
            List of TensorMemoryObj, or None if any allocation fails.
        """
        results = []
        for _ in range(batch_size):
            obj = self.allocate(shapes, dtypes, fmt, allocator_type)
            if obj is None:
                for allocated in results:
                    self.free(allocated)
                return None
            results.append(obj)
        return results

    def free(
        self,
        memory_obj: MemoryObj,
        allocator_type: str | None = None,
    ) -> None:
        """Free the underlying handler page allocation.

        Returns the page to the handler's allocator so it can be reused.
        The pool MemoryObj itself is not destroyed — it persists and will
        be returned by the next allocate() call for the same page.

        Called during batched_allocate() rollback and explicit free paths.
        For the normal store lifecycle, pages are freed via
        MaruBackend.remove() -> handler.delete().
        """
        rid, pid = self.decode_address(memory_obj.metadata.address)
        handle = AllocHandle(
            buf=memoryview(b""),
            _region_id=rid,
            _page_index=pid,
            _size=0,
        )
        try:
            self._handler.free(handle)
        except Exception as e:
            logger.debug("[Maru] free failed rid=%d pid=%d: %s", rid, pid, e)

    def batched_free(
        self,
        memory_objs: list[MemoryObj],
        allocator_type: str | None = None,
        update_stats: bool = True,
    ) -> None:
        """Free multiple handler page allocations. See free()."""
        for obj in memory_objs:
            self.free(obj, allocator_type)

    def close(self) -> None:
        """Clean up adapter state and unregister callback."""
        self._handler.set_on_region_added(None)
        with self._lock:
            self._pool.clear()

    # =========================================================================
    # Store / Retrieve Helpers
    # =========================================================================

    def create_store_handle(self, memory_obj: MemoryObj) -> AllocHandle:
        """Create an AllocHandle from MemoryObj for handler.store().

        Extracts (region_id, page_index) from metadata.address via
        bit decoding. The returned handle has an empty buf — data is
        already in CXL memory.

        Args:
            memory_obj: MemoryObj with address set by this adapter.

        Returns:
            AllocHandle for MaruHandler.store().
        """
        rid, pid = self.decode_address(memory_obj.metadata.address)
        return AllocHandle(
            buf=memoryview(b""),
            _region_id=rid,
            _page_index=pid,
            _size=memory_obj.metadata.phy_size,
        )

    def get_by_location(
        self,
        region_id: int,
        page_index: int,
        actual_size: int,
        single_token_size: int,
    ) -> MemoryObj | None:
        """Look up canonical KV data by (region_id, page_index).

        For shared regions, builds the pool on-demand if not yet created.
        Locations carry a byte count, not arbitrary layout metadata. Retrieval
        therefore uses the adapter's canonical full/partial KV layout; scratch
        buffers with other layouts must remain local to their allocation.

        Args:
            region_id: The region ID from retrieve response.
            page_index: The page index from retrieve response.
            actual_size: Actual data size in bytes.
            single_token_size: Bytes per single token (for partial chunk).

        Returns:
            MemoryObj from the pool or a partial view. None if the location or
            extent is invalid, or the region cannot be resolved.
        """
        with self._lock:
            region_pool = self._pool.get(region_id)

        if region_pool is None:
            if not self.ensure_region_pool(region_id):
                return None
            with self._lock:
                region_pool = self._pool.get(region_id)
            if region_pool is None:
                return None

        if page_index < 0 or page_index >= len(region_pool):
            logger.error(
                "Page index %d out of range for region %d (pool size=%d)",
                page_index,
                region_id,
                len(region_pool),
            )
            return None

        source = region_pool[page_index]

        if actual_size <= 0 or actual_size > self._chunk_size:
            return None

        if actual_size == self._chunk_size:
            logger.debug(
                "[Maru] get_by_location rid=%d pid=%d full", region_id, page_index
            )
            return source

        # Partial chunk: create a view without mutating the pool object
        logger.debug(
            "[Maru] get_by_location rid=%d pid=%d partial=%d/%d",
            region_id,
            page_index,
            actual_size,
            self._chunk_size,
        )
        try:
            return self._create_partial_view(source, actual_size, single_token_size)
        except ValueError as exc:
            logger.debug("[Maru] invalid partial chunk: %s", exc)
            return None

    def _create_partial_view(
        self,
        source: TensorMemoryObj,
        actual_size: int,
        single_token_size: int,
    ) -> TensorMemoryObj:
        """Create a partial-chunk view from a pooled MemoryObj.

        The pool object is not mutated. Returns a new TensorMemoryObj
        with a sliced byte tensor and adjusted per-group shapes.

        Args:
            source: The full-chunk pooled MemoryObj.
            actual_size: Actual data size in bytes.
            single_token_size: Bytes per single token.

        Returns:
            New TensorMemoryObj with sliced data and adjusted shape.

        Raises:
            ValueError: If the extent cannot represent whole canonical KV tokens.
        """
        if single_token_size <= 0 or actual_size % single_token_size:
            raise ValueError("Partial chunk must contain a whole number of tokens")
        tokens = actual_size // single_token_size
        token_dim = self._fmt.token_dim()
        shapes = []
        for full_shape in self._shapes:
            if token_dim >= len(full_shape) or not 0 < tokens <= full_shape[token_dim]:
                raise ValueError("Partial chunk token count exceeds canonical layout")
            shape = list(full_shape)
            shape[token_dim] = tokens
            shapes.append(torch.Size(shape))
        size = sum(
            shape.numel() * dtype.itemsize
            for shape, dtype in zip(shapes, self._dtypes, strict=True)
        )
        if size != actual_size:
            raise ValueError("Partial chunk byte size does not match canonical layout")
        return self._create_layout_view(
            source, shapes, self._dtypes, self._fmt, actual_size
        )

    def _is_kv_layout(
        self, shapes: list[torch.Size], dtypes: list[torch.dtype]
    ) -> bool:
        """Return whether only the canonical KV token dimensions differ."""
        if dtypes != self._dtypes or len(shapes) != len(self._shapes):
            return False
        if shapes == self._shapes:
            return True
        token_dim = self._fmt.token_dim()
        for shape, full in zip(shapes, self._shapes, strict=True):
            if len(shape) != len(full) or token_dim >= len(full):
                return False
            if not 0 < shape[token_dim] <= full[token_dim]:
                return False
            if any(
                a != b
                for i, (a, b) in enumerate(zip(shape, full, strict=True))
                if i != token_dim
            ):
                return False
        return True

    def _create_layout_view(
        self,
        source: TensorMemoryObj,
        shapes: list[torch.Size],
        dtypes: list[torch.dtype],
        fmt: MemoryFormat,
        size: int,
    ) -> TensorMemoryObj:
        """Wrap requested bytes without copying or mutating the pool metadata."""
        metadata = MemoryObjMetadata(
            shape=shapes[0],
            dtype=dtypes[0],
            address=source.metadata.address,
            phy_size=size,
            ref_count=1,
            fmt=fmt,
            shapes=list(shapes),
            dtypes=list(dtypes),
        )
        return TensorMemoryObj(source.raw_data[:size], metadata, parent_allocator=None)
