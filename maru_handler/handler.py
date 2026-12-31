# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruHandler - Main interface for Maru shared memory KV cache client.

This module provides the primary entry point for clients to interact with
the Maru shared memory KV cache system.

Example:
    from maru import MaruConfig, MaruHandler

    config = MaruConfig(server_url="tcp://localhost:5555")
    with MaruHandler(config) as handler:
        # Zero-copy store: alloc → write to buf → store
        handle = handler.alloc(size=len(data))
        handle.buf[:len(data)] = data
        handler.store(key="12345", handle=handle)

        result = handler.retrieve(key="12345")  # returns MemoryInfo
"""

import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from functools import partial
from typing import cast
from uuid import uuid4

from maru_common import (
    BatchLookupKVResponse,
    LookupResult,
    MaruConfig,
    RequestAllocResponse,
)
from maru_common.storage_types import SSD_STAGE_CAPABILITY
from maru_shm import MaruHandle
from maru_shm.client import is_unix_rm_address, validate_fd_address

from .client.maru_client import CreditHandle
from .memory import (
    AllocHandle,
    DaxMapper,
    MemoryInfo,
    OwnedRegionManager,
    PagedMemoryAllocator,
)
from .plugin import load_handler_plugins
from .rpc_client import RpcClient
from .rpc_client_base import uses_cxl_fd
from .storage.lease import ReadLease

logger = logging.getLogger(__name__)

#: The one hint target of the cxl backend: this process's hint plugins.
_LOCAL_HINTS = "handler-plugins"
#: Seconds close() lets the queued hints of the cxl backend go out.
_LOCAL_HINT_CLOSE_S = 5.0


class MaruHandler:
    """Main interface for Maru shared memory KV cache operations.

    This class handles:
    - Connection management to MaruServer
    - Memory mapping via DaxMapper
    - KV store/retrieve operations

    The architecture and locking below describe the default ``cxl`` backend.
    ``maru_node`` delegates to the node client.

    Thread-safety (``cxl``):
    - Read operations (exists, retrieve, batch_exists, batch_retrieve) are
      outside ``_write_lock`` but may wait on RPC, mapping and other locks.
    - Write operations (store, batch_store, delete) are serialized by
      ``_write_lock``. Callers must complete payload writes before store.
    - With a handler that maps data (not ``metadata_only``), ``close()`` during
      ``connect()`` on another thread waits for it and then closes.
    - ``close()`` sets ``_closing`` event to reject new operations, then
      acquires ``_write_lock`` to wait for in-flight writes before teardown.

    Architecture::

        MaruHandler
            ├── RpcClient (server communication, sole RPC owner)
            ├── DaxMapper (memory mapping via MaruShmClient, owns all mmap/munmap)
            ├── OwnedRegionManager (owned regions + allocation, no RPC)
            │   ├── OwnedRegion 1 (PagedMemoryAllocator)
            │   ├── OwnedRegion 2 (PagedMemoryAllocator)
            │   └── ...
            └── _key_to_location (key -> (region_id, page_index))
    """

    def __init__(self, config: MaruConfig | None = None):
        """Initialize an unconnected MaruHandler.

        Call ``connect()`` explicitly or enter its context manager with
        ``auto_connect=True``.

        Args:
            config: Configuration object. If None, uses defaults.
        """
        self._config = config or MaruConfig()
        self._rpc = self._make_rpc(self._config.server_url.strip())
        self._mapper: DaxMapper | None = None
        self._cpu = None
        if self._config.maru_node:
            # Node storage client
            from .client.maru_client import MaruClient

            self._cpu = MaruClient(self._config)
        # Managers (initialized on connect)
        self._owned: OwnedRegionManager | None = None

        # Thread-safety
        self._connect_lock = threading.RLock()  # taken before _write_lock
        self._write_lock = threading.Lock()
        self._closing = threading.Event()

        # Client-side timing for StatsManager reporting
        self._stats_buffer: list[dict] = []
        self._stats_lock = threading.Lock()
        self._stats_rpc: RpcClient | None = None  # dedicated connection for flush
        self._stats_flusher: threading.Thread | None = None
        self._stats_stop = threading.Event()  # ends the flusher of a failed connect

        # Connection state
        self._key_to_location: dict[str, tuple[int, int]] = {}
        self._connected = False

        # Region-added callback (set by CxlMemoryAdapter)
        self._on_region_added: Callable[[int, int], None] | None = None

        # Expansion policy
        self._auto_expand = self._config.auto_expand
        self._expand_size = self._config.expand_size or self._config.pool_size
        self._pending_alloc_id: str | None = None
        self._retry_alloc = False

        # Out-of-tree extension plugins (see maru_handler/plugin.py). Empty
        # unless a package registers a `maru.handler_plugins` entry point;
        # loading is soft-fail so a broken plugin never blocks construction.
        self._plugins = load_handler_plugins()

        # CXL read hints, ends and promotes go to handler plugins.
        self._local_hints = None
        self._hint_plugins = [
            p
            for p in self._plugins
            if callable(getattr(p, "on_memory_hint", None))
            and getattr(p, "hint_actions", ())
        ]
        if self._config.storage_backend == "cxl" and (
            self._config.read_hints or self._config.read_promotes
        ):
            if self._hint_plugins:
                from .hints import MemoryHints

                self._local_hints = MemoryHints(
                    self._local_hint_locate, self._local_hint_send
                )
            else:
                logger.warning(
                    "read hints are on, but no handler plugin takes them; "
                    "no read hints are sent"
                )

        logger.debug("Created MaruHandler with config: %s", self._config)

        self._dispatch_plugins("on_init", self)

    def _make_rpc(self, url: str):
        """RPC client for one MaruServer URL."""
        if self._config.use_async_rpc:
            from .rpc_async_client import RpcAsyncClient

            return RpcAsyncClient(
                url,
                timeout_ms=self._config.timeout_ms,
                max_inflight=self._config.max_inflight,
            )
        return RpcClient(url, timeout_ms=self._config.timeout_ms)

    def _dispatch_plugins(self, hook: str, *args) -> None:
        """Invoke ``hook`` on every loaded plugin, isolating failures.

        Plugins implement any subset of the MaruHandlerPlugin protocol, so a
        missing hook is skipped. One plugin raising never affects the others
        or the surrounding core operation — the point of soft-fail loading.
        """
        for plugin in self._plugins:
            fn = getattr(plugin, hook, None)
            if fn is None:
                continue
            try:
                fn(*args)
            except Exception:
                logger.exception(
                    "handler plugin %s hook %s failed",
                    type(plugin).__name__,
                    hook,
                )

    # =========================================================================
    # Public Accessors
    # =========================================================================

    @property
    def mapper(self) -> DaxMapper:
        """Deprecated: Use get_buffer_view() instead."""
        return self._mapper

    def get_buffer_view(
        self, region_id: int, offset: int, size: int
    ) -> memoryview | None:
        """Get a memoryview slice from a mapped region.

        Args:
            region_id: The region ID (owned or shared).
            offset: Byte offset within the region.
            size: Number of bytes to view.

        Returns:
            Writable memoryview, or None if region not mapped.
        """
        if self._mapper is None:
            return None
        return self._mapper.get_buffer_view(region_id, offset, size)

    def get_region_page_count(self, region_id: int) -> int | None:
        """Get page count for a region (owned or shared).

        Args:
            region_id: The region ID.

        Returns:
            Number of pages, or None if region not found.
        """
        if self._owned is not None:
            region = self._owned.get_owned_region(region_id)
            if region is not None:
                return region.allocator.page_count
        if self._mapper is None:
            return None
        mapped = self._mapper.get_region(region_id)
        if mapped is None:
            return None
        return mapped.size // self._config.chunk_size_bytes

    def get_owned_region_ids(self) -> list[int]:
        """Get list of currently owned region IDs.

        Returns:
            List of region IDs. Empty if not connected.
        """
        if self._owned is None:
            return []
        return self._owned.get_region_ids()

    # --- Plugin accessor surface -------------------------------------------
    # STABLE PLUGIN API. These two methods, together with the MaruHandlerPlugin
    # hook signatures (maru_handler/plugin.py), are the public contract that
    # out-of-tree plugins (on independent release cycles) depend on. Do NOT
    # rename, remove, or change their behaviour without a deprecation cycle —
    # doing so silently breaks every installed plugin. A contract test in
    # tests/unit/test_plugin_loader.py fails CI if this surface drifts.
    # Kept intentionally small: everything a plugin needs about a batch arrives
    # via the on_batch_retrieve hook args; these cover only the region-mapping
    # state that isn't in those args.

    def is_region_mapped(self, region_id: int) -> bool:
        """Return True if the region is currently mmap'd. Stable plugin API."""
        return (
            self._mapper is not None and self._mapper.get_region(region_id) is not None
        )

    def get_region_dax_path(self, region_id: int) -> str | None:
        """Return the DAX device path for a mapped region, or None. Stable plugin API."""
        if self._mapper is None:
            return None
        return self._mapper.get_dax_path(region_id)

    def get_chunk_size(self) -> int:
        """Get the configured chunk size in bytes.

        Returns:
            Chunk size in bytes.
        """
        return self._config.chunk_size_bytes

    def set_on_region_added(self, callback: Callable[[int, int], None] | None) -> None:
        """Register callback invoked with (region_id, page_count) after region added.

        On registration, replays callback for all existing owned regions
        so the caller doesn't need separate init-time logic. During
        ``connect()`` on another thread, waits for it and then replays.

        Args:
            callback: Called with (region_id, page_count), or None to unregister.
        """
        self._on_region_added = callback
        if callback is not None and not self._connected:
            with self._connect_lock:
                pass
        if (
            callback is not None
            and self._on_region_added is callback
            and self._owned is not None
        ):
            for rid in self._owned.get_region_ids():
                region = self._owned.get_owned_region(rid)
                if region is not None:
                    logger.debug(
                        "on_region_added replay: region=%d pages=%d",
                        rid,
                        region.allocator.page_count,
                    )
                    callback(rid, region.allocator.page_count)

    # =========================================================================
    # Connection Management
    # =========================================================================

    def _handshake(self) -> dict:
        reply = self._rpc.handshake()
        if reply.get("success") is not True or reply.get("error") is not None:
            raise ConnectionError(f"MaruServer handshake failed: {reply.get('error')}")
        capabilities = reply.get("capabilities", [])
        if not isinstance(capabilities, list) or not all(
            isinstance(name, str) for name in capabilities
        ):
            raise ConnectionError("Invalid MaruServer handshake capabilities")
        if uses_cxl_fd(reply):
            validate_fd_address(reply.get("rm_address"))
        return reply

    def _connect_mapper(self) -> DaxMapper:
        from maru_shm.device_scanner import scan_dax_devices

        rm_address = self._config.rm_address
        try:
            handshake = self._handshake()
        except Exception as exc:
            logger.warning("Retrying MaruServer handshake: %s", exc)
            handshake = self._handshake()
        advertised = handshake.get("rm_address")
        self._retry_alloc = "alloc_replay" in handshake.get("capabilities", [])
        if uses_cxl_fd(handshake):
            return DaxMapper(rm_address=advertised, fd_required=True)

        if (
            not is_unix_rm_address(rm_address)
            and isinstance(advertised, str)
            and advertised
        ):
            if is_unix_rm_address(advertised):
                logger.warning(
                    "The server's resource manager is at %s, which is "
                    "used only when set as rm_address locally; using %s",
                    advertised,
                    rm_address,
                )
            else:
                rm_address = advertised

        device_table = dict(scan_dax_devices())
        if device_table:
            logger.info("Scanned %d local DAX devices", len(device_table))
        else:
            logger.warning(
                "No local DAX devices with UUID headers found. "
                "Multi-node UUID resolution will not work."
            )
        return DaxMapper(rm_address=rm_address, device_table=device_table)

    def connect(self, wait: bool = True) -> bool:
        """Connect to the server and request a memory allocation.

        With cxl, ``connected`` turns True once every step is done. A failed
        attempt tries to release what it set up, and the handler can connect
        again. A region whose return is not confirmed is logged as a warning.

        Args:
            wait: maru_node only: False connects in the background, retrying
                until ``close()``; ``connected`` turns True once done.

        Returns:
            True if successful (False while a background connect runs)
        """
        if not wait and self._config.maru_node:
            client = self._cpu
            assert client is not None
            client.connect_background()
            return client.connected
        if self._cpu is not None:
            self._connected = self._cpu.connect()
            return self._connected
        if self._config.metadata_only:
            if not self._connected:
                self._rpc.connect()
                self._connected = True
            return True
        # A region-added callback holds _write_lock, which close() takes after
        # _connect_lock: a connected handler must not wait here.
        if self._connected:
            return True
        with self._connect_lock:
            return self._connect_cxl()

    def _connect_cxl(self) -> bool:
        if self._connected:
            return True

        # Accessors see the mapper and the regions only once connected.
        mapper: DaxMapper | None = None
        owned: OwnedRegionManager | None = None
        region_id: int | None = None
        try:
            # 1. Connect RPC client
            self._rpc.connect()

            mapper = self._connect_mapper()

            # 2. Initialize managers
            owned = OwnedRegionManager(
                mapper=mapper,
                chunk_size=self._config.chunk_size_bytes,
            )

            # 3. Request initial owned region via RPC
            try:
                response = self._request_region(self._config.pool_size)
            except Exception:
                logger.error(
                    "RPC request_alloc failed during connect",
                    exc_info=True,
                )
                return False

            if not response.success or response.handle is None:
                logger.error(
                    "Initial allocation failed: %s",
                    getattr(response, "error", "unknown"),
                )
                return False

            # 4. Add region to OwnedRegionManager (mmap + allocator)
            handle = response.handle
            region_id = handle.region_id
            try:
                owned.add_region(handle)
            except Exception:
                logger.error("Failed to init region", exc_info=True)
                return False

            # 5. Pre-map shared regions (eager mapping)
            if self._config.eager_map:
                self._premap_shared_regions(mapper)

            # 6. Start stats flush thread with dedicated RPC connection
            if self._config.enable_stats:
                self._stats_rpc = RpcClient(
                    server_url=self._config.server_url.strip(),
                    timeout_ms=self._config.timeout_ms,
                )
                self._stats_rpc.connect()
                self._stats_stop = threading.Event()
                self._stats_flusher = threading.Thread(
                    target=self._stats_flush_loop,
                    args=(self._stats_stop,),
                    name="stats-flusher",
                    daemon=True,
                )
                self._stats_flusher.start()

            self._mapper = mapper
            self._owned = owned
            self._connected = True
            logger.info(
                "Connected: chunk_size=%d",
                self._config.chunk_size_bytes,
            )
            return True

        except Exception:
            logger.error("Failed to connect", exc_info=True)
            return False

        finally:
            if not self._connected:
                self._rollback_connect(mapper, owned, region_id)

    def _rollback_connect(
        self,
        mapper: DaxMapper | None,
        owned: OwnedRegionManager | None,
        region_id: int | None,
    ) -> None:
        """Undo a ``connect()`` that did not finish.

        A step that fails is logged and the others still run. ``_closing``
        stays clear so that the handler can connect again.

        Args:
            mapper: The mapper of this attempt, if any.
            owned: The region manager of this attempt, if any.
            region_id: The region granted to this attempt, if any.
        """

        def return_region(granted: int) -> None:
            if not self._rpc.return_alloc(self._config.instance_id, granted):
                raise ConnectionError("RETURN_ALLOC was not confirmed")

        stats_rpc, self._stats_rpc = self._stats_rpc, None
        flusher, self._stats_flusher = self._stats_flusher, None

        self._stats_stop.set()
        steps: list[tuple[str, Callable[[], object]]] = []
        if stats_rpc is not None:
            steps.append(("close the stats RPC", stats_rpc.close))
        if flusher is not None and flusher.is_alive():
            steps.append(("stop the stats thread", partial(flusher.join, timeout=2.0)))
        if owned is not None:
            steps.append(("close the owned region", owned.close))
        if region_id is not None:
            steps.append(
                (f"return region {region_id}", partial(return_region, region_id))
            )
        if mapper is not None:
            steps.append(("unmap regions", mapper.close))
        steps.append(("close the RPC connection", self._rpc.close))

        for step, undo in steps:
            try:
                undo()
            except Exception:
                logger.warning(
                    "Failed to %s after a failed connect", step, exc_info=True
                )

    # =========================================================================
    # Timing
    # =========================================================================

    def _record_stats(
        self, op_type: str, size: int, latency_us: float, result: str = "none"
    ) -> None:
        """Buffer a timing entry. Flushed by background thread every 1s."""
        if not self._config.enable_stats or not self._connected:
            return
        entry = {
            "client_id": self._config.instance_id,
            "op_type": op_type,
            "result": result,
            "size": size,
            "latency_us": latency_us,
        }
        with self._stats_lock:
            self._stats_buffer.append(entry)

    def _flush_stats(self) -> None:
        """Send buffered stats via dedicated RPC. Drops on failure (best-effort)."""
        with self._stats_lock:
            buf = self._stats_buffer.copy()
            self._stats_buffer.clear()
        if buf and self._stats_rpc is not None:
            try:
                self._stats_rpc.report_stats(buf)
            except Exception:
                # Stats are best-effort monitoring data. Dropped entries only
                # affect interval accuracy, not application correctness.
                logger.warning("Failed to flush %d stats entries (dropped)", len(buf))

    def _stats_flush_loop(self, stop: threading.Event) -> None:
        """Background loop: flush stats buffer every 1s."""
        while not self._closing.is_set() and not stop.is_set():
            self._closing.wait(timeout=1.0)
            self._flush_stats()

    def close(self) -> None:
        """Close this client's connections and end its buffer access.

        The cxl path sets ``_closing`` and waits on ``_write_lock`` before
        teardown. Node handlers delegate to MaruClient; uncertain native
        transfers retain staging until cleanup is confirmed.
        """
        if self._local_hints is not None:
            # The hints already queued go out first, then the end of every
            # request still open: a hint plugin keeps no connection whose
            # close would end them. Plugins hear no hint after on_close:
            # past the timeout the rest is dropped, and close waits for the
            # callback under way before it goes on.
            if not self._local_hints.close(_LOCAL_HINT_CLOSE_S, end_open=True):
                logger.warning(
                    "memory hints still queued at close are dropped; waiting "
                    "for the handler plugin call under way"
                )
                self._local_hints.abandon()
        if self._cpu is not None:
            self._cpu.close()
            self._connected = False
            return
        if self._config.metadata_only:
            if self._connected:
                # A scheduler's handler maps no region, but its plugins may
                # hold state for the hints they took: let them release it
                # while the RPC connection is live, as a data handler does.
                if self._plugins:
                    self._dispatch_plugins("on_close", self)
                self._rpc.close()
            self._connected = False
            return
        with self._connect_lock:
            self._close_cxl()

    def _close_cxl(self) -> None:
        if not self._connected:
            return

        self._closing.set()  # reject new operations + wake flush thread

        # Stop stats: close dedicated RPC first (unblocks flush thread),
        # then join thread. Flush loop does one final flush before exiting.
        if self._stats_rpc is not None:
            self._stats_rpc.close()
        if self._stats_flusher is not None:
            self._stats_flusher.join(timeout=2.0)
            self._stats_flusher = None
        self._stats_rpc = None

        try:
            with self._write_lock:
                # 0. Let plugins release resources while regions are still
                #    mapped and the RPC connection is live (e.g. unpin device
                #    ranges) — must run before the unmap in step 3.
                if self._plugins:
                    self._dispatch_plugins("on_close", self)

                # 1. Close owned regions (allocator cleanup only) → get region_ids
                owned_region_ids: list[int] = []
                if self._owned is not None:
                    owned_region_ids = self._owned.close()

                # 2. Return allocations to server via RPC
                for rid in owned_region_ids:
                    try:
                        self._rpc.return_alloc(self._config.instance_id, rid)
                    except Exception:
                        logger.error("Failed to return region %d", rid, exc_info=True)

                # 3. Unmap all regions (owned + shared) via DaxMapper
                if self._mapper is not None:
                    self._mapper.close()

                # 4. Close RPC connection
                self._rpc.close()

        except Exception:
            logger.error("Error during close", exc_info=True)

        finally:
            self._connected = False
            self._owned = None
            self._pending_alloc_id = None
            self._key_to_location.clear()

    # =========================================================================
    # KV Operations
    # =========================================================================

    def alloc(
        self,
        size: int,
        route_key: str | None = None,
        wait_s: float | None = 0.0,
        retry_later: bool = False,
        *,
        offthread: bool = False,
    ) -> AllocHandle | CreditHandle:
        """Allocate a page and return a handle with a writable memoryview.

        The caller finishes writing ``handle.buf`` before ``store(key, handle)``.
        With cxl the handle views a mapped page and store registers metadata.
        Node allocations use credit pages or worker staging.

        Args:
            size: Required bytes (must be <= chunk_size)
            route_key: Unused compatibility argument.
            wait_s: maru_node: how long to wait for credit when none is at
                hand (never on the engine thread); others ignore it.
            retry_later: maru_node: the caller retries a miss later, so it
                counts as deferred, not skipped; others ignore it.
            offthread: Allow a background store to wait briefly for the SSD staging lock.

        Returns:
            A backend-specific handle with a writable buffer

        Raises:
            RuntimeError: If not connected or closing
            ValueError: If size exceeds chunk_size or allocation fails
        """
        if self._cpu is not None:
            return cast(
                "AllocHandle | CreditHandle",
                self._cpu.alloc(
                    size,
                    route_key=route_key,
                    wait_s=wait_s,
                    retry_later=retry_later,
                    offthread=offthread,
                ),
            )
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot allocate memory")
        self._ensure_connected()
        t0 = time.monotonic()

        with self._write_lock:
            if self._closing.is_set():
                raise RuntimeError("Handler is closing")

            chunk_size = self._owned.get_chunk_size()
            if size > chunk_size:
                raise ValueError(
                    f"Requested size {size} exceeds chunk_size {chunk_size}"
                )

            result = self._owned.allocate()
            if result is None:
                if not self._expand_region():
                    if not self._auto_expand:
                        raise ValueError(
                            "Cannot allocate page: pool exhausted "
                            "and auto_expand is disabled"
                        )
                    raise ValueError(
                        "Cannot allocate page: pool exhausted after expansion attempt"
                    )
                result = self._owned.allocate()
                if result is None:
                    raise ValueError("Cannot allocate page after expansion")

            region_id, page_index = result

            buf = self._mapper.get_buffer_view(
                region_id,
                page_index * chunk_size,
                size,
            )
            if buf is None:
                self._owned.free(region_id, page_index)
                raise ValueError(f"Failed to get buffer view for region {region_id}")

            handle = AllocHandle(
                buf=buf,
                _region_id=region_id,
                _page_index=page_index,
                _size=size,
            )
            logger.debug(
                "alloc: size=%d, region=%d, page=%d",
                size,
                region_id,
                page_index,
            )

        self._record_stats("alloc", size, (time.monotonic() - t0) * 1e6)
        return handle

    def want_credit(self, pages: int, *, idle: bool = False) -> None:
        """Report step demand on maru_node and release unused local credit when idle."""
        if self._cpu is not None and self._config.maru_node:
            self._cpu.want_credit(pages, idle=idle)

    def free(self, handle: AllocHandle | CreditHandle) -> None:
        """Free a page previously obtained via alloc().

        Can be called before store() (discard) or after (eviction).
        Node stores transfer ownership to the node, including when the
        publication outcome is unknown.

        Args:
            handle: AllocHandle from alloc()

        Raises:
            ValueError: If handle is not tracked (already freed or invalid)
        """
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        if self._cpu is not None:
            return self._cpu.free(handle)
        self._ensure_connected()
        t0 = time.monotonic()

        with self._write_lock:
            region_id = handle._region_id
            page_index = handle._page_index

            # Find and remove the key mapping if stored
            key_to_remove = None
            for key, loc in self._key_to_location.items():
                if loc == (region_id, page_index):
                    key_to_remove = key
                    break

            if key_to_remove is not None:
                del self._key_to_location[key_to_remove]

            self._owned.free(region_id, page_index)

            logger.debug(
                "free: region=%d, page=%d, key=%s",
                region_id,
                page_index,
                key_to_remove,
            )

        self._record_stats("free", 0, (time.monotonic() - t0) * 1e6)

    def store(
        self,
        key: str,
        handle: AllocHandle | CreditHandle,
    ) -> bool:
        """Store a key using a pre-written allocation from this backend.

        Complete payload writes via ``handle.buf`` first. The cxl path only
        checks duplicates and registers metadata; node storage also completes
        an RDMA WRITE from worker staging before publishing the key.

        Args:
            key: The chunk key string
            handle: Backend-specific allocation returned by alloc()

        Returns:
            True if successful
        """
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        if self._cpu is not None:
            return self._cpu.batch_store([key], [handle])[0]
        self._ensure_connected()
        t0 = time.monotonic()
        store_size = 0
        store_ok = False

        with self._write_lock:
            if self._closing.is_set():
                raise RuntimeError("Handler is closing")

            # Duplicate skip. The server decides whether the key exists: the
            # local map does not learn of a delete by another client.
            location = (handle._region_id, handle._page_index)
            same_page = self._key_to_location.get(key) == location
            try:
                exists = self._rpc.exists_kv(key, require_reply=True)
            except Exception:
                if not same_page:
                    self._owned.free(*location)
                logger.error("store: cannot check key=%s", key, exc_info=True)
                return False
            if exists:
                if not same_page:
                    self._owned.free(*location)
                logger.debug("store: key=%s already exists on server, skipping", key)
                store_ok = True
            else:
                if same_page:
                    del self._key_to_location[key]
                else:
                    self._drop_deleted_key_locked(key)
                region_id = handle._region_id
                page_index = handle._page_index
                offset = page_index * self._owned.get_chunk_size()
                total_size = handle._size
                store_size = total_size

                try:
                    is_new = self._rpc.register_kv(
                        key=key,
                        region_id=region_id,
                        kv_offset=offset,
                        kv_length=total_size,
                    )
                except Exception:
                    self._owned.free(region_id, page_index)
                    logger.error(
                        "store: register_kv RPC failed for key=%s, freed page (region=%d, page=%d)",
                        key,
                        region_id,
                        page_index,
                        exc_info=True,
                    )
                    store_size = total_size
                    # store_ok stays False
                else:
                    if not is_new:
                        self._owned.free(region_id, page_index)
                        logger.debug(
                            "store: key=%s lost register race, freed page (region=%d, page=%d)",
                            key,
                            region_id,
                            page_index,
                        )
                    else:
                        self._key_to_location[key] = (region_id, page_index)
                        logger.debug(
                            "store: key=%s, region=%d, page=%d, offset=%d, size=%d",
                            key,
                            region_id,
                            page_index,
                            offset,
                            total_size,
                        )
                    store_ok = True

        self._record_stats("store", store_size, (time.monotonic() - t0) * 1e6)
        return store_ok

    def _drop_deleted_key_locked(self, key: str) -> None:
        """Free the local page under the write lock after a confirmed miss."""
        location = self._key_to_location.pop(key, None)
        if location is None:
            return
        region_id, page_index = location
        self._owned.free(region_id, page_index)
        logger.debug(
            "key=%s was deleted on the server: freed its page (region=%d, page=%d)",
            key,
            region_id,
            page_index,
        )

    def _lookup_view(
        self, handle: MaruHandle, offset: int, size: int
    ) -> memoryview | None:
        try:
            region = self._mapper.get_region_for_handle(handle)
            if region is None:
                if self._owned.is_owned(handle.region_id):
                    return None
                region = self._mapper.map_region(handle)
        except Exception:
            logger.error("Failed to map region %d", handle.region_id, exc_info=True)
            return None
        view = region.get_buffer_view(offset, size)
        if view is None:
            logger.error("Region %d: get_buffer_view returned None", handle.region_id)
        return view

    def retrieve(self, key: str) -> MemoryInfo | ReadLease | None:
        """Retrieve a mapped view or a backend-specific read lease.

        Node stores return read leases. Release them after the
        final CPU read or GPU copy; remote reads protect worker staging
        populated by RDMA.

        The cxl path returns MemoryInfo over a directly mapped region.
        Works for both owned (RW) and shared (RO) regions.

        WARNING: The returned memoryview is only valid while the region
        remains mapped. Do not use after calling close().

        Args:
            key: The chunk key string

        Returns:
            MemoryInfo, a node read buffer, or None on a miss
        """
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        if self._cpu is not None:
            return self._cpu.batch_retrieve([key])[0]
        self._ensure_connected()
        t0 = time.monotonic()

        try:
            result = self._rpc.lookup_kv(key)
        except ConnectionError:
            self._record_stats(
                "retrieve", 0, (time.monotonic() - t0) * 1e6, result="unavailable"
            )
            raise
        if not result.found or result.handle is None:
            logger.debug("Key %s not found", key)
            self._record_stats(
                "retrieve", 0, (time.monotonic() - t0) * 1e6, result="miss"
            )
            return None

        handle = result.handle
        region_id = handle.region_id

        buf = self._lookup_view(handle, result.kv_offset, result.kv_length)
        if buf is None:
            return None

        logger.debug(
            "retrieve: key=%s, region=%d, page=%d, offset=%d, size=%d, "
            "readonly=%s, owned=%s",
            key,
            region_id,
            result.kv_offset // self._owned.get_chunk_size(),
            result.kv_offset,
            result.kv_length,
            buf.readonly,
            self._owned.is_owned(region_id),
        )
        chunk_size = self._owned.get_chunk_size()
        page_index = result.kv_offset // chunk_size
        self._record_stats(
            "retrieve", result.kv_length, (time.monotonic() - t0) * 1e6, result="hit"
        )
        return MemoryInfo(view=buf, region_id=region_id, page_index=page_index)

    def exists(self, key: str) -> bool:
        """Check if a key exists.

        Args:
            key: The chunk key string

        Returns:
            True if exists
        """
        if self._cpu is not None:
            return self._cpu.batch_exists([key])[0]
        self._ensure_connected()
        t0 = time.monotonic()
        result = self._rpc.exists_kv(key)
        self._record_stats(
            "exists",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if result else "miss",
        )
        return result

    def pin(self, key: str) -> bool:
        """Check if a key exists and pin it atomically.

        If the key exists, increments pin_count to protect from eviction.

        Args:
            key: The chunk key string

        Returns:
            True if exists (and was pinned)
        """
        if self._cpu is not None:
            raise NotImplementedError(self._no_pinning())
        self._ensure_connected()
        t0 = time.monotonic()
        result = self._rpc.pin_kv(key)
        self._record_stats(
            "pin", 0, (time.monotonic() - t0) * 1e6, result="hit" if result else "miss"
        )
        return result

    def unpin(self, key: str) -> bool:
        """Unpin a KV entry, making it eligible for eviction.

        Args:
            key: The chunk key string

        Returns:
            True if unpinned successfully
        """
        if self._cpu is not None:
            raise NotImplementedError(self._no_pinning())
        self._ensure_connected()
        t0 = time.monotonic()
        result = self._rpc.unpin(key)
        self._record_stats(
            "unpin",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if result else "miss",
        )
        return result

    def delete(self, key: str) -> bool:
        """Delete a key and free the corresponding page.

        Args:
            key: The chunk key string

        Returns:
            True if deleted
        """
        if self._cpu is not None:
            raise NotImplementedError(self._no_pinning())
        self._ensure_connected()
        t0 = time.monotonic()

        with self._write_lock:
            if self._closing.is_set():
                raise RuntimeError("Handler is closing")

            # RPC first, then local free — prevents inconsistency on RPC failure
            result = self._rpc.delete_kv(key)
            if result:
                location = self._key_to_location.pop(key, None)
                if location is not None:
                    region_id, page_index = location
                    self._owned.free(region_id, page_index)
                logger.debug("Deleted key=%s", key)
            else:
                logger.debug("Delete key=%s: not found on server", key)

        self._record_stats(
            "delete",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if result else "miss",
        )
        return result

    def healthcheck(self) -> bool:
        """Check the local connection and metadata heartbeat.

        Verifies local connection state and sends a heartbeat RPC
        to confirm the MaruServer is responsive. This does not prove an RDMA
        transfer, DAX payload access or GPU restore completed.

        Returns:
            True if connected and server responded to heartbeat
        """
        if self._cpu is not None:
            return self._cpu.healthcheck()
        if not self._connected or self._closing.is_set():
            return False

        try:
            return self._rpc.heartbeat()
        except Exception as e:
            logger.warning("Healthcheck failed: %s", e)
            return False

    def get_stats(self) -> dict:
        """Get server statistics."""
        self._ensure_connected()
        if self._config.maru_node:
            return {"maru_node": self._cpu.local_stats()}

        stats = self._rpc.get_stats()
        result = {
            "kv_manager": {
                "total_entries": stats.kv_manager.total_entries,
                "total_size": stats.kv_manager.total_size,
            },
            "allocation_manager": {
                "num_allocations": stats.allocation_manager.num_allocations,
                "total_allocated": stats.allocation_manager.total_allocated,
                "active_clients": stats.allocation_manager.active_clients,
            },
            "stats_manager": stats.stats_manager,
            "cxl_pool": stats.cxl_pool,
        }

        if self._owned is not None:
            store_stats = self._owned.get_stats()
            result["store_regions"] = store_stats
            # Backward compat: first region stats as "allocator"
            regions_list = store_stats.get("regions", [])
            if regions_list:
                result["allocator"] = regions_list[0]

        # Merge plugin-contributed stats under result["plugins"][<PluginClass>].
        for plugin in self._plugins:
            fn = getattr(plugin, "contribute_stats", None)
            if fn is None:
                continue
            try:
                contrib = fn()
            except Exception:
                logger.exception(
                    "handler plugin %s contribute_stats failed",
                    type(plugin).__name__,
                )
                continue
            if contrib:
                result.setdefault("plugins", {})[type(plugin).__name__] = contrib

        return result

    # =========================================================================
    # Batch Operations
    # =========================================================================

    def batch_retrieve(
        self,
        keys: list[str],
        route_key: str | None = None,
        *,
        offthread=False,
    ) -> list[MemoryInfo | ReadLease | None]:
        """Retrieve mapped views or node read buffers in batch.

        Node results carry read leases; release every
        non-None result after the final read/copy via release_retrieved.

        The cxl path uses one batch lookup RPC and returns views of owned
        (RW) or shared (RO) mappings without an additional host payload copy.

        WARNING: Returned memoryviews are only valid while regions remain mapped.

        A failed cxl lookup RPC returns misses. Storage-session clients follow
        their own transfer, lease and failure rules.

        Args:
            keys: List of chunk key strings
            route_key: Unused compatibility argument.

        Returns:
            List of MemoryInfo (None for keys not found)
        """
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        if self._cpu is not None:
            if self.ssd_load_timeout is not None:
                return self._cpu.batch_retrieve(
                    keys, route_key=route_key, offthread=offthread
                )
            return self._cpu.batch_retrieve(keys, route_key=route_key)
        self._ensure_connected()
        t0 = time.monotonic()

        try:
            batch_resp = self._rpc.batch_lookup_kv(keys)
        except Exception:
            self._record_stats(
                "batch_retrieve", 0, (time.monotonic() - t0) * 1e6, result="unavailable"
            )
            logger.error("batch_retrieve RPC failed", exc_info=True)
            return [None] * len(keys)

        results: list[MemoryInfo | None] = []
        for i, entry in enumerate(batch_resp.entries):
            if not entry.found or entry.handle is None:
                results.append(None)
                continue

            handle = entry.handle
            region_id = handle.region_id

            buf = self._lookup_view(handle, entry.kv_offset, entry.kv_length)
            if buf is None:
                results.append(None)
                continue

            logger.debug(
                "batch_retrieve: key=%s, region=%d, page=%d, "
                "offset=%d, size=%d, readonly=%s",
                keys[i],
                region_id,
                entry.kv_offset // self._owned.get_chunk_size(),
                entry.kv_offset,
                entry.kv_length,
                buf.readonly,
            )
            chunk_size = self._owned.get_chunk_size()
            page_index = entry.kv_offset // chunk_size
            results.append(
                MemoryInfo(view=buf, region_id=region_id, page_index=page_index)
            )

        hits = sum(1 for r in results if r is not None)
        ro_count = sum(1 for r in results if r is not None and r.view.readonly)
        logger.debug(
            "batch_retrieve: %d/%d hits, %d readonly (shared), %d writable (owned)",
            hits,
            len(keys),
            ro_count,
            hits - ro_count,
        )
        # Plugins observe the mapped batch (e.g. issue prefetch/pin hints).
        # Guarded so the empty-plugin common case stays free on the hot path.
        if self._plugins:
            self._dispatch_plugins(
                "on_batch_retrieve",
                self,
                keys,
                self._entries_handed_out(batch_resp, results),
            )

        total_bytes = sum(
            entry.kv_length
            for i, entry in enumerate(batch_resp.entries)
            if results[i] is not None and entry.handle is not None
        )
        self._record_stats(
            "batch_retrieve",
            total_bytes,
            (time.monotonic() - t0) * 1e6,
            result="hit" if hits == len(keys) else ("partial" if hits > 0 else "miss"),
        )
        return results

    @staticmethod
    def _entries_handed_out(
        batch_resp: BatchLookupKVResponse, results: list[MemoryInfo | None]
    ) -> BatchLookupKVResponse:
        """``batch_resp`` as plugins may see it: a found entry that
        ``batch_retrieve`` gave no view for (its region is not mapped, or its
        range is outside the region) is turned into a not-found entry.

        Plugins compute device ranges from ``kv_offset`` and ``kv_length``,
        which MaruServer supplies. This keeps a range the core refused away
        from them. The response itself is returned when no entry was refused.
        """
        # results holds one item per entry (see batch_retrieve).
        refused = [
            entry.found and result is None
            for entry, result in zip(batch_resp.entries, results, strict=True)
        ]
        if not any(refused):
            return batch_resp
        return BatchLookupKVResponse(
            entries=[
                LookupResult(found=False) if no_view else entry
                for entry, no_view in zip(batch_resp.entries, refused, strict=True)
            ]
        )

    def batch_store(
        self,
        keys: list[str],
        handles: list[AllocHandle | CreditHandle],
    ) -> list[bool]:
        """Store multiple pre-written allocations in the selected backend.

        Data must already be written to each page via ``handle.buf``.

        Args:
            keys: List of chunk key strings
            handles: Backend-specific allocations from alloc()

        Returns:
            One bool per key.

            cxl: True means the key is registered in the pool after this
            call: either this call registered it, or it already existed (in
            the local map, on the server, or registered by another client
            while this call ran). The page of a key that already existed or
            lost the register race is freed. False means the register RPC
            failed, in which case every page is freed, or that the server's
            response had no result for the key. The server may still have
            registered that key's page, so the page is retained (allocated,
            untracked) until the handler closes.

            maru_node: True means the StorageService committed the key, or
            the key already existed. False means one of:

            - the node refused the item;
            - the StorageService link was down when the item was due to be
              sent: nothing was sent and its credit goes back for reuse;
            - the client was stopped or closed before the item was sent;
            - no answer came within ``store_timeout_s``. This covers a reply
              lost after the item was sent, a MaruServer outage while it was
              being published, and a BUSY reply. The client keeps such an
              item tracked and sends it again after a short pause (BUSY)
              or after reconnecting, so it can still become visible later.

        Raises:
            RuntimeError: If the handler is metadata-only, not connected, or
                closing.
            ValueError: If keys and handles differ in length, or
                (maru_node) a key or handle is invalid.
            StorageUnavailableError: (maru_node) If the client has not
                connected yet, or is stopped or closing, when the call
                starts. Outages after the client connected, of MaruServer
                or of the StorageService, do not raise; the affected items
                return False.

        Note:
            Handle ownership passes to this call. Every exception above is
            raised before any handle is consumed, so the caller still owns
            every handle and must free them. After a normal return the
            caller must not write to, free, or reuse any handle. On cxl each
            page was registered, freed, or retained here. On maru_node the
            client or the node owns every page, whatever the result;
            ``free()`` of such a handle does nothing.
        """
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        if self._cpu is not None:
            return self._cpu.batch_store(keys, handles)
        self._ensure_connected()
        t0 = time.monotonic()

        if len(keys) != len(handles):
            raise ValueError("keys and handles must have the same length")

        with self._write_lock:
            if self._closing.is_set():
                raise RuntimeError("Handler is closing")

            chunk_size = self._owned.get_chunk_size()
            results = [True] * len(keys)
            register_entries = []
            allocations: dict[int, tuple[int, int]] = {}

            # Phase 1: Batch check which keys already exist
            exists_known = True
            try:
                exists_resp = self._rpc.batch_exists_kv(keys)
                exists_results = exists_resp.results
                if len(exists_results) != len(keys):
                    raise ConnectionError("Incomplete batch_exists reply")
            except ConnectionError:
                for handle in handles:
                    self._owned.free(handle._region_id, handle._page_index)
                self._record_stats(
                    "batch_store",
                    0,
                    (time.monotonic() - t0) * 1e6,
                    result="unavailable",
                )
                return [False] * len(keys)
            except Exception:
                logger.error(
                    "batch_exists RPC failed, proceeding without check", exc_info=True
                )
                exists_results = [False] * len(keys)
                exists_known = False

            skipped = sum(exists_results)
            if skipped > 0:
                logger.debug(
                    "batch_store: %d/%d keys already exist, skipping",
                    skipped,
                    len(keys),
                )

            # Phase 2: Build register entries, free duplicates
            for i, (key, handle) in enumerate(zip(keys, handles, strict=True)):
                if exists_results[i]:
                    self._owned.free(handle._region_id, handle._page_index)
                    logger.debug(
                        "batch_store: key=%s already exists on server, skipping",
                        key,
                    )
                    continue
                if key in self._key_to_location:
                    if exists_known:
                        # Stored here, deleted by another client: store again.
                        self._drop_deleted_key_locked(key)
                    else:
                        self._owned.free(handle._region_id, handle._page_index)
                        logger.debug(
                            "batch_store: key=%s already in local map, skipping",
                            key,
                        )
                        continue

                region_id = handle._region_id
                page_index = handle._page_index
                allocations[i] = (region_id, page_index)
                offset = page_index * chunk_size
                register_entries.append((key, region_id, offset, handle._size))

            # Phase 3: Batch register
            if register_entries:
                try:
                    batch_resp = self._rpc.batch_register_kv(register_entries)
                except ConnectionError:
                    # The server may have registered every page before the reply was lost.
                    self._record_stats(
                        "batch_store",
                        0,
                        (time.monotonic() - t0) * 1e6,
                        result="unavailable",
                    )
                    return [False] * len(keys)
                except Exception:
                    logger.error("Batch register RPC failed", exc_info=True)
                    for _idx, (rid, pidx) in allocations.items():
                        self._owned.free(rid, pidx)
                    return [False] * len(keys)

                if not batch_resp.success:
                    logger.error("Batch register RPC failed")
                    for _idx, (rid, pidx) in allocations.items():
                        self._owned.free(rid, pidx)
                    return [False] * len(keys)

                batch_idx = 0
                for i in range(len(keys)):
                    if i not in allocations:
                        continue
                    if batch_idx >= len(batch_resp.results):
                        # No result for this entry: the server may or may not
                        # have registered it. Report failure, but keep the
                        # page allocated, since freeing it could hand out a
                        # page the server's metadata still points to.
                        rid, pidx = allocations.pop(i)
                        results[i] = False
                        logger.error(
                            "batch_store: no register result for key=%s, "
                            "keeping page untracked (region=%d, page=%d)",
                            keys[i],
                            rid,
                            pidx,
                        )
                        continue
                    is_new = batch_resp.results[batch_idx]
                    batch_idx += 1
                    if is_new:
                        continue
                    # Another client registered the key between the
                    # existence check and this RPC. The key is in the pool,
                    # so it counts as stored (as store() reports it); the
                    # page written here is referenced by nobody and goes
                    # back to the allocator.
                    rid, pidx = allocations.pop(i)
                    self._owned.free(rid, pidx)
                    logger.debug(
                        "batch_store: key=%s lost register race, freed page (region=%d, page=%d)",
                        keys[i],
                        rid,
                        pidx,
                    )

            # Track
            for i, key in enumerate(keys):
                if results[i] and i in allocations:
                    self._key_to_location[key] = allocations[i]

            total_bytes = sum(handles[i]._size for i in range(len(keys)) if results[i])
            logger.debug(
                "batch_store: %d/%d succeeded, total_data=%d bytes",
                sum(results),
                len(keys),
                total_bytes,
            )

        self._record_stats("batch_store", total_bytes, (time.monotonic() - t0) * 1e6)
        return results

    def batch_exists(
        self,
        keys: list[str],
        route_key: str | None = None,
        *,
        strict: bool = False,
    ) -> list[bool]:
        """Check if multiple keys exist.

        Uses a single batch RPC call instead of N individual calls.

        Args:
            keys: List of chunk key strings
            route_key: Unused compatibility argument.
            strict: On cxl, raise on RPC failure. The default returns all False.

        Returns:
            List of booleans indicating existence for each key
        """
        if self._cpu is not None:
            return self._cpu.batch_exists(keys, route_key=route_key)
        self._ensure_connected()
        t0 = time.monotonic()

        try:
            batch_resp = self._rpc.batch_exists_kv(keys)
        except Exception:
            self._record_stats(
                "batch_exists", 0, (time.monotonic() - t0) * 1e6, result="unavailable"
            )
            logger.error("batch_exists RPC failed", exc_info=True)
            if strict:
                raise
            return [False] * len(keys)
        hits = sum(batch_resp.results)
        self._record_stats(
            "batch_exists",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if hits == len(keys) else ("partial" if hits > 0 else "miss"),
        )
        return batch_resp.results

    def residency_scope(self) -> str | None:
        """maru_node: positive ``batch_exists`` answers may be kept while
        this stays the same (MaruClient.residency_scope); None when they last
        one scheduling pass."""
        scope = getattr(self._cpu, "residency_scope", None)
        return scope() if scope is not None else None

    def store_async(self, keys: list[str], handles: list) -> Future:
        """maru_node: ``batch_store`` that never waits; a future of one bool
        per key, completed on a client thread.

        Raises:
            RuntimeError: If the handler is not on maru_node.
        """
        client = self._cpu
        if not self._config.maru_node or client is None:
            raise RuntimeError("store_async needs maru_node")
        return client.store_async(keys, handles)

    def stop(self):
        """Freeze node ownership after a CUDA error."""
        stop = getattr(self._cpu, "stop", None)
        if stop is not None:
            stop()

    def stop_credit_waits(self) -> None:
        """maru_node: end every wait for credit (``alloc(wait_s=...)``), now
        and later; allocations that find credit go on."""
        stop = getattr(self._cpu, "stop_credit_waits", None)
        if stop is not None:
            stop()

    def wait_attached(self, timeout_s: float | None = None) -> bool:
        """maru_node: wait until a background connect mapped the node's pools
        (by default up to ``node_connect_timeout_s``).

        Raises:
            AttachRefusedError: If the node refused this client.
        """
        client = self._cpu
        if not self._config.maru_node or client is None:
            return self.connected
        return client.wait_attached(timeout_s)

    def wait_connected(self, timeout_s: float) -> bool:
        """maru_node: wait until a background connect is done.

        Raises:
            AttachRefusedError: If the node refused this client.
        """
        client = self._cpu
        if not self._config.maru_node or client is None:
            return self.connected
        return client.wait_connected(timeout_s)

    def read_hints_enabled(self) -> bool:
        """Whether storage sends read hints (:meth:`hint_read` does anything)."""
        if self._local_hints is not None:
            return bool(self._config.read_hints)
        return bool(getattr(self._cpu, "read_hints_enabled", False))

    def hint_read(
        self, request_id: str, keys: list[str], route_key: str | None = None
    ) -> None:
        """Tell storage that ``request_id`` will read ``keys`` soon, in order.

        Returns at once. Storage that sends read hints looks the keys up and
        tells the memory side where their bytes are, so it can prepare them
        before the load starts; other storage ignores it. The load still
        reads every key.

        Args:
            request_id: The serving engine's request id.
            keys: Keys of the stored objects the request's load will read
                (with any TP slice or layer suffix), in order.
            route_key: The request's first chunk key (picks the pool, as in
                :meth:`batch_exists`).
        """
        if self._local_hints is not None:
            if self._config.read_hints:
                self._local_hints.hint(request_id, keys)
            return
        hint = getattr(self._cpu, "hint_read", None)
        if hint is not None:
            hint(request_id, keys, route_key=route_key)

    def promote_read(self, request_id: str, route_key: str | None = None) -> None:
        """The load of ``request_id`` starts now; returns at once.

        Storage that sends read promotes tells the memory side, so it brings
        in that request's hinted bytes ahead of other hinted ones. For a
        process that loads what another process hinted (a vLLM worker loads
        what its scheduler hinted with :meth:`hint_read`).

        Args:
            request_id: The serving engine's request id, as hinted.
            route_key: The request's first chunk key (picks the pool).
        """
        if self._local_hints is not None:
            if self._config.read_promotes:
                self._local_hints.promote(request_id, [_LOCAL_HINTS])
            return
        promote = getattr(self._cpu, "promote_read", None)
        if promote is not None:
            promote(request_id, route_key=route_key)

    def end_read_hint(self, request_id: str) -> None:
        """``request_id`` ended; storage may drop what it prepared for it."""
        if self._local_hints is not None:
            if self._config.read_hints:
                self._local_hints.end(request_id)
            return
        end = getattr(self._cpu, "end_read_hint", None)
        if end is not None:
            end(request_id)

    def _local_hint_locate(self, keys: list[str]) -> list[tuple[str, list[dict]]]:
        """The leading hit keys' bytes as hint ranges (cxl backend, on the
        hint thread); one group, empty if the first key misses.

        The RPC client serializes its calls, so this lookup is safe beside
        the caller's own.
        """
        if not self._connected or self._closing.is_set():
            return []
        resp = self._rpc.batch_lookup_kv(keys)
        ranges: list[dict] = []
        for key, entry in zip(keys, resp.entries, strict=False):
            if not entry.found or entry.handle is None:
                break  # the load reads the leading hits only
            handle = entry.handle
            if not self._range_in_region(handle, entry.kv_offset, entry.kv_length):
                # batch_retrieve gives the load no view of this key either.
                logger.warning(
                    "read hint: key=%s offset=%d length=%d does not match "
                    "region %d or its bounds; hinting the keys before it only",
                    key,
                    entry.kv_offset,
                    entry.kv_length,
                    handle.region_id,
                )
                break
            ranges.append(
                {
                    "handle": {
                        "region_id": handle.region_id,
                        "offset": handle.offset,
                        "length": handle.length,
                    },
                    "offset": entry.kv_offset,
                    "length": entry.kv_length,
                }
            )
        return [(_LOCAL_HINTS, ranges)] if ranges else []

    def _range_in_region(self, handle: MaruHandle, offset: int, length: int) -> bool:
        """Whether ``length`` bytes at ``offset`` lie inside the region of
        ``handle``: inside the length the handle names and, when this handler
        maps the region, inside its mapping (the check ``get_buffer_view``
        makes; a metadata-only handler maps no region)."""
        size = handle.length
        if self._mapper is not None:
            try:
                region = self._mapper.get_region_for_handle(handle)
            except RuntimeError:
                return False
            if region is not None:
                size = min(size, region.size)
        return offset >= 0 and length >= 0 and offset + length <= size

    def _local_hint_send(self, _target: str, message: dict) -> bool:
        """Give one hint message to the plugins that take its action (cxl
        backend, on the hint thread); False if none does."""
        took = False
        for plugin in self._hint_plugins:
            if message["action"] not in plugin.hint_actions:
                continue
            took = True
            try:
                plugin.on_memory_hint(self, message)
            except Exception:
                logger.exception(
                    "handler plugin %s hook on_memory_hint failed",
                    type(plugin).__name__,
                )
        return took

    def batch_pin(self, keys: list[str]) -> list[bool]:
        """Check existence and pin multiple keys in a single RPC call.

        Args:
            keys: List of chunk key strings

        Returns:
            List of booleans — True if key exists (and was pinned).
        """
        if self._cpu is not None:
            raise NotImplementedError(self._no_pinning())
        self._ensure_connected()
        t0 = time.monotonic()
        results = self._rpc.batch_pin_kv(keys).results
        hits = sum(results)
        self._record_stats(
            "batch_pin",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if hits == len(keys) else ("partial" if hits > 0 else "miss"),
        )
        return results

    def batch_unpin(self, keys: list[str]) -> list[bool]:
        """Unpin multiple keys in a single RPC call.

        Args:
            keys: List of chunk key strings

        Returns:
            List of booleans — True if successfully unpinned.
        """
        if self._cpu is not None:
            raise NotImplementedError(self._no_pinning())
        self._ensure_connected()
        t0 = time.monotonic()
        results = self._rpc.batch_unpin(keys).results
        hits = sum(results)
        self._record_stats(
            "batch_unpin",
            0,
            (time.monotonic() - t0) * 1e6,
            result="hit" if hits == len(keys) else ("partial" if hits > 0 else "miss"),
        )
        return results

    # =========================================================================
    # Properties
    # =========================================================================

    @property
    def pool_handle(self) -> MaruHandle | None:
        """Get initial pool handle (backward compat)."""
        if self._owned is None:
            return None
        first_rid = self._owned.get_first_region_id()
        if first_rid is None:
            return None
        mapped = self._mapper.get_region(first_rid)
        return mapped.handle if mapped else None

    @property
    def allocator(self) -> PagedMemoryAllocator | None:
        """Get the first region's allocator (backward compat)."""
        if self._owned is None:
            return None
        return self._owned.get_first_allocator()

    @property
    def owned_region_manager(self) -> OwnedRegionManager | None:
        """Deprecated: Use get_owned_region_ids(), get_region_page_count() instead."""
        return self._owned

    @property
    def instance_id(self) -> str:
        """Get instance ID."""
        return self._config.instance_id

    @property
    def connected(self) -> bool:
        """Check if connected."""
        if self._cpu is not None:
            return self._cpu.connected
        return self._connected

    # =========================================================================
    # Helpers
    # =========================================================================

    def _request_region(self, size: int) -> RequestAllocResponse:
        if self._pending_alloc_id is None:
            self._pending_alloc_id = uuid4().hex
        for attempt in range(2 if self._retry_alloc else 1):
            if attempt:
                logger.warning("Retrying timed out REQUEST_ALLOC with the same ID")
            response = self._rpc.request_alloc(
                instance_id=self._config.instance_id,
                size=size,
                request_id=self._pending_alloc_id,
            )
            if response.success or response.error not in (
                "timeout",
                "Allocation queue full",
            ):
                self._pending_alloc_id = None
                break
            if response.error != "timeout":
                break
        return response

    def _expand_region(self) -> bool:
        """Request a new store region from the server and add it.

        Gated by ``auto_expand`` config.

        Returns:
            True if expansion succeeded.
        """
        if not self._auto_expand:
            logger.warning(
                "Pool exhausted but auto_expand is disabled. "
                "Set auto_expand=True in MaruConfig to enable."
            )
            return False

        try:
            response = self._request_region(self._expand_size)
        except Exception:
            logger.error("RPC request_alloc failed during expand", exc_info=True)
            return False

        if not response.success or response.handle is None:
            logger.warning(
                "Region expansion refused: %s",
                getattr(response, "error", "unknown"),
            )
            return False

        handle = response.handle
        try:
            region = self._owned.add_region(handle)
            logger.info("Expanded: new store region %d", handle.region_id)
            if self._on_region_added is not None:
                logger.debug(
                    "on_region_added fire: region=%d pages=%d",
                    handle.region_id,
                    region.allocator.page_count,
                )
                self._on_region_added(handle.region_id, region.allocator.page_count)
            return True
        except Exception:
            logger.error("Failed to init expanded region", exc_info=True)
            try:
                self._rpc.return_alloc(self._config.instance_id, handle.region_id)
            except Exception:
                logger.debug(
                    "Failed to return allocation during expansion cleanup",
                    exc_info=True,
                )
            return False

    def _premap_shared_regions(self, mapper: DaxMapper) -> None:
        """Pre-map all existing shared regions from other instances.

        Called during connect() to eliminate mmap from the retrieve hot path.
        Failures are logged but do not block connection — lazy fallback
        remains as safety net in retrieve().
        """
        try:
            response = self._rpc.list_allocations(
                exclude_instance_id=self._config.instance_id
            )
        except Exception as e:
            logger.warning("Failed to list allocations for pre-map: %s", e)
            return

        if not response.success:
            logger.warning(
                "list_allocations failed: %s",
                response.error or "unknown",
            )
            return

        # NOTE: Race window exists between list_allocations() and map_region().
        # A region owner may disconnect between these calls, making the handle
        # stale. This is safe — map_region() failure is caught below and lazy
        # fallback in retrieve() handles it.
        mapped_count = 0
        for handle in response.allocations:
            try:
                if mapper.get_region_for_handle(handle) is not None:
                    continue
                mapper.map_region(handle, prefault=False)
                mapped_count += 1
            except Exception as e:
                logger.warning(
                    "Failed to pre-map shared region %d: %s",
                    handle.region_id,
                    e,
                )

        logger.info(
            "Pre-mapped %d shared regions (%d total from server)",
            mapped_count,
            len(response.allocations),
        )

    def retrieve_capacity(
        self, wanted: int | None = None, *, offthread=False
    ) -> int | None:
        """How many keys the next ``batch_retrieve`` should ask for at most.

        Args:
            wanted: Keys the caller would read; a node worker reports its free staging slots (None: for all).
            offthread: Allow a background load to wait briefly for the SSD staging lock.

        Returns:
            The read slots a load may use now (node direct reads), or None when retrieves are not bounded.
        """
        capacity = getattr(self._cpu, "retrieve_capacity", None)
        if capacity is None:
            return None
        if offthread:
            return capacity(wanted, offthread=True)
        return capacity(wanted)

    @property
    def ssd_staging_pages(self) -> int:
        info = getattr(self._cpu, "attach_info", None)
        staging = info.ssd_load_staging if info else None
        return staging.size // info.page_size if staging else 0

    @property
    def local_ssd_store(self) -> bool:
        info = getattr(self._cpu, "attach_info", None)
        return info is not None and SSD_STAGE_CAPABILITY in info.capabilities

    @property
    def remote_ssd(self) -> bool:
        info = getattr(self._cpu, "attach_info", None)
        return bool(info and info.remote_stage)

    def remote_ssd_request(self):
        return self._cpu._rdma.stages.load()

    @property
    def ssd_max_frame_items(self) -> int:
        info = getattr(self._cpu, "attach_info", None)
        if info and info.remote_stage:
            return info.ssd_frame_items
        return info.ssd.max_frame_items if info and info.ssd else 1

    @property
    def ssd_load_timeout(self):
        info = getattr(self._cpu, "attach_info", None)
        if info and (staging := info.ssd_load_staging):
            return staging.timeout_s
        return 0.0 if getattr(self._cpu, "_ssd_drained", False) is True else None

    def start_retrieve(
        self,
        keys: list[str],
        route_key: str | None = None,
        *,
        offthread=False,
    ):
        """Start a node retrieve; result() hands over its read ownership."""
        if self._config.metadata_only:
            raise RuntimeError("A metadata-only handler cannot access stored buffers")
        start = getattr(self._cpu, "start_retrieve", None)
        if start is not None:
            if self.ssd_load_timeout is not None:
                return start(keys, route_key=route_key, offthread=offthread)
            return start(keys, route_key=route_key)
        retrieved: Future = Future()
        retrieved.set_result(self.batch_retrieve(keys, route_key=route_key))
        return retrieved

    def last_retrieve_misses(self) -> dict[str, int]:
        """Why keys of this thread's last retrieve (``batch_retrieve``, or
        the ``result()`` of ``start_retrieve``) were not read, counted by
        source and reason (``lookup:absent``, ``reader:no_slot``, ...;
        maru_node); empty elsewhere."""
        misses = getattr(self._cpu, "last_retrieve_misses", None)
        return misses() if misses is not None else {}

    def prepare_read_thread(self) -> None:
        """Connect the calling node read thread before its first request."""
        prepare = getattr(self._cpu, "prepare_read_thread", None)
        if prepare is not None:
            prepare()

    def storage_gpu_accessible(self) -> bool:
        """Whether retrieved and allocated buffers are page-locked for the GPU.

        Returns:
            True when GPU copy kernels may read and write those buffers
            directly (node pools and worker staging registered with CUDA).
        """
        accessible = getattr(self._cpu, "storage_gpu_accessible", None)
        return bool(accessible()) if accessible is not None else False

    def has_local(self, key: str) -> bool:
        """Whether this handler still owns a committed CPU replica."""
        return (
            self._cpu.has_local(key)
            if self._cpu is not None
            else key in self._key_to_location
        )

    def release_retrieved(self, infos: list) -> None:
        """Release node read buffers after the final read/GPU copy has completed."""
        release = getattr(self._cpu, "release_retrieved", None)
        if release is not None:
            # Return the batch together.
            release(infos)
        elif self._cpu is not None:
            for info in infos:
                if info is not None:
                    info.release()

    def _no_pinning(self) -> str:
        return (
            "maru_node handlers pin through retrieve and release_retrieved; "
            "MaruServer decides eviction"
        )

    def _ensure_connected(self) -> None:
        """Ensure connected, raise if not or if closing."""
        if self._cpu is not None:
            self._cpu._ensure(data=False)
            return
        if self._closing.is_set():
            raise RuntimeError("Handler is closing")
        if not self._connected or (
            self._owned is None and not self._config.metadata_only
        ):
            raise RuntimeError("Not connected. Call connect() first.")

    # =========================================================================
    # Context Manager
    # =========================================================================

    def __enter__(self) -> "MaruHandler":
        """Context manager entry."""
        if self._config.auto_connect:
            self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        self.close()
