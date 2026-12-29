# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Memory node capabilities and store policy."""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from maru_common.remote_protocol import RemoteHintResponse
from maru_common.storage_types import (
    MEMORY_CAPABILITY,
    POOL_GROWTH_CAPABILITY,
    POOL_RECLAIM_CAPABILITY,
    SSD_CAPABILITY,
    SSD_REMOTE_CAPABILITY,
    CloseMode,
    KeptCause,
    PoolInfo,
    PoolKind,
)

from .. import region_extension
from ..config import TierTraits
from ..drivers.cxl import CxlTier
from ..node_store import NodeStore
from ..placement import PlacementPolicy
from ..pool_manager import PageRef
from ..ports import ServerStopped
from ..region_generation import MemoryGeneration, MemoryGenerationError
from ..server_client import read_host_boot_id
from ..tiers import L1Pool, Leased

if TYPE_CHECKING:
    from ..node_run import NodeRun

logger = logging.getLogger(__name__)
EXTENSION_DRAIN_S = 30.0
MAX_HINT_RANGES = 4096
#: Write-hinted pages the memory node keeps for their write hint end; past
#: it the oldest are forgotten (their end is advice and never comes)
MAX_WRITE_HINTED_PAGES = 1 << 16

#: A write hint: the connection it came on and its request
WriteHint = tuple[int, str]


class _WriteHinted:
    """The credited pages whose write hint awaits its end, on every
    connection.

    A page is kept once, by pool and offset: a new credit for a page, on any
    connection, means the old one came back (CANCEL, or a fence after the
    reserve TTL), so it replaces the old entry, and a write hint left with no
    page then ends.
    """

    def __init__(self) -> None:
        # (pool_id, offset) -> (credited location, its write hint)
        self.pages: OrderedDict[tuple[str, int], tuple[object, WriteHint]] = (
            OrderedDict()
        )
        # write hint -> its pages still kept
        self.requests: dict[WriteHint, set[tuple[str, int]]] = {}

    def add(self, request: WriteHint, credits) -> list[WriteHint]:
        """Keep ``credits`` under ``request``; the requests this left with no
        page (their pages were credited again), to end."""
        ended = []
        for credit in credits:
            page = (credit.pool_id, credit.offset)
            old = self._remove(page)
            if old is not None and old != request and not self.requests.get(old):
                self.requests.pop(old, None)
                ended.append(old)
            self.pages[page] = (credit, request)
            self.requests.setdefault(request, set()).add(page)
        while len(self.pages) > MAX_WRITE_HINTED_PAGES:
            page = next(iter(self.pages))
            old = self._remove(page)
            if old is not None and not self.requests.get(old):
                self.requests.pop(old, None)  # forgotten: no end
        return ended

    def pop(self, locations, request: WriteHint | None = None) -> list[WriteHint]:
        """Forget ``locations`` (exact credits) and every page of ``request``;
        the write hints that had one of them, in order."""
        found = []
        for location in locations:
            page = (location.pool_id, location.offset)
            kept = self.pages.get(page)
            if kept is not None and kept[0] == location:
                found.append(self._remove(page))
        if request is not None:
            for page in list(self.requests.get(request, ())):
                self._remove(page)
            if request in self.requests:
                found.append(request)
        for name in found:
            if not self.requests.get(name):
                self.requests.pop(name, None)
        return list(dict.fromkeys(found))

    def drop_connection(self, conn: int) -> None:
        """Forget the write hints of a closed connection, with no end."""
        for request in [r for r in self.requests if r[0] == conn]:
            for page in self.requests.pop(request):
                self.pages.pop(page, None)

    def _remove(self, page) -> WriteHint | None:
        kept = self.pages.pop(page, None)
        if kept is None:
            return None
        pages = self.requests.get(kept[1])
        if pages is not None:
            pages.discard(page)
        return kept[1]


class MemoryNode:
    """A store without local workers or local readers."""

    name = "memory"
    local = None

    def __init__(self, ssd=False):
        self.ssd = ssd
        self.parts = None
        self.ops = None
        self.run = None
        self.extension = None
        self.generation = None
        self.hint_actions = []
        # The extension takes write hint ends (region_extension.WRITE_HINT_END)
        self.write_ends = False
        self._regions = {}
        self._mappings = []
        self._hint_requests = {}
        # Pages whose write hint awaits an end
        self._write_hinted = _WriteHinted()
        self._extension_lock = threading.Lock()
        self._fence_failed = None
        self._extension_closed = False
        from ..memory_node import RunOps

        self.remote_ops = RunOps()

    def capabilities(self) -> list[str]:
        return (
            [MEMORY_CAPABILITY, SSD_CAPABILITY, SSD_REMOTE_CAPABILITY]
            if self.ssd
            else [MEMORY_CAPABILITY]
        )

    def bind(self, run: NodeRun) -> None:
        self.run = run
        config = run.config.region_extension
        if config is not None:
            try:
                self.extension = region_extension.load_region_extension(
                    config.name, run.node_epoch, config.config
                )
                while True:
                    try:
                        self.generation = MemoryGeneration(
                            self.extension,
                            run.host_boot_id or read_host_boot_id(),
                            grace_s=config.generation_grace_s,
                            state_path=Path(run.config.state_dir)
                            / f"{run.config.node_id}.generation",
                            on_change=self._generation_changed,
                        )
                        break
                    except MemoryGenerationError:
                        if not run.later_run:
                            raise
                        if run._interrupted.wait(config.generation_poll_s):
                            raise ServerStopped() from None
                run.host_boot_id = self.generation.boot
                self.hint_actions = [
                    action
                    for action in region_extension.HINT_ACTIONS
                    if action
                    in getattr(
                        self.extension,
                        "hint_actions",
                        region_extension.DEFAULT_HINT_ACTIONS,
                    )
                ]
                self.write_ends = region_extension.WRITE_HINT_END in getattr(
                    self.extension, "hint_actions", ()
                )
            except ServerStopped:
                raise
            except Exception as exc:
                raise MemoryGenerationError(
                    f"cannot start region extension: {exc}"
                ) from exc
        if run.config.remote_server is not None:
            from ..memory_node import make_remote_parts

            self.parts = make_remote_parts(run)
            self.parts.server.start()

    def make_store(
        self, run: NodeRun, placement: PlacementPolicy, traits: dict[str, TierTraits]
    ) -> NodeStore:
        if self.parts is not None:
            from ..tiers import L1Tier

            for tier in run._tiers.values():
                if isinstance(tier, L1Tier):
                    for pool in list(tier.pools):
                        self.prepare_pool(tier, pool)
        return NodeStore(
            node_epoch=run.node_epoch,
            pool_manager=run.pools,
            placement=placement,
            local_pins=self,
            metadata=run.server,
            evict_interval_s=run.evict_interval_s,
            traits=traits,
            on_end=lambda reason: run._end_run(reason, CloseMode.RESTART, new_run=True),
        )

    def prepare_pool(self, tier, pool):
        if not self.check_generation():
            raise ServerStopped("memory generation changed before mapping")
        handle = None
        if self.extension is not None and isinstance(tier, CxlTier):
            handle = pool.region.handle.to_dict()
            try:
                self.extension.validate_access(handle, pool.region)
            except Exception:
                logger.warning("region extension refused %s", pool.pool_id)
                if self.run.dynamic:
                    raise RuntimeError(f"access refused for {pool.pool_id}") from None
                tier.pools.remove(pool)
                return
        if not self.check_generation():
            raise ServerStopped("memory generation became unknown before mapping")
        if handle is not None:
            self._regions[pool.pool_id] = pool
        mapping = tier.map_for_transfers(pool)
        if mapping is None:
            raise RuntimeError("pool mapping failed")
        if self.parts is None:
            self._mappings.append(mapping)
        else:
            self.parts.attach(pool.pool_id, mapping)
        if handle is not None:
            try:
                self.extension.mapped(handle, pool.region, fresh=not pool.claimed)
            except Exception as exc:
                raise region_extension.RegionExtensionError(
                    f"region extension mapping failed: {exc}"
                ) from exc
        if not self.check_generation():
            raise ServerStopped("memory reset while region was mapped")

    def publish_pool(self, pool, registration):
        if self.parts:
            remote = self.parts.publish(pool.info(), registration)
            self.parts.server.add_pool(remote)

    def retire_pool(self, pool_id):
        """Under the pool lock, as the pool is taken back: its peer row stays
        until a newer registration of the pool replaces it, and grants take
        only pools at the registration a worker installed."""

    def peer_rows(self) -> int:
        """Peer rows published in this run, one per pool registration; at
        most MAX_POOLS_PER_NODE."""
        return self.parts.server.row_count() if self.parts is not None else 0

    def serve(self, run: NodeRun) -> None:
        if self.parts is None:
            if self.generation is not None:
                self.generation.start(run.config.region_extension.generation_poll_s)
            return
        from ..peer_ops import PeerOps

        rs = run.config.remote_server
        capacity = sum(
            info.capacity
            for info in (run.pools.pool_info(p) for p in run.pools.pool_ids())
        )
        if run.dynamic and not self.ssd:
            self.parts.dynamic = True
            self.parts.server.capabilities.append(POOL_GROWTH_CAPABILITY)
            if run.pool_reclaim:
                self.parts.server.capabilities.append(POOL_RECLAIM_CAPABILITY)
            self.parts.server.agent_metadata = lambda: self.parts.identity
        if not self.ssd:
            for pool_id in run.pools.pool_ids():
                self.parts.publish(
                    run.pools.pool_info(pool_id), run.pool_registrations[pool_id]
                )
        self.ops = PeerOps(
            run.store,
            self.parts,
            reserve_ttl_s=rs.reserve_ttl_s,
            peer_quarantine_max=rs.peer_quarantine_max,
            quarantine_max=rs.quarantine_max
            or max(
                run.config.page_size,
                (run.config.top.size if run.dynamic else capacity) // 8,
            ),
            check_memory=self.check_generation,
        )
        self.parts.extension_finished = self.ops.extension_finished
        stage = None
        if self.ssd:
            from .ssd_remote import (
                ReadLeases,
                StagingRegions,
                WriteStaging,
                check_alignment,
            )

            tier = run.tier("ssd")
            if tier.extents is None:
                return
            regions = run.staging_regions
            if regions is None:
                run.staging_regions = regions = StagingRegions(run.config)
            check_alignment(regions, tier.file.alignment.memory)
            registration = run.pool_registrations[tier.file.info.pool_id]

            def staging_info(label, region):
                return PoolInfo(
                    f"{label}:{run.config.node_id}@{run.node_epoch}",
                    PoolKind.DRAM,
                    run.config.node_id,
                    run.opened.epoch_seq,
                    len(region.mapping),
                    regions.page,
                )

            read_stage = self.parts.register_staging(
                staging_info("rstage", regions.read),
                regions.read.mapping,
                registration,
                write=False,
            )
            write_info = staging_info("wstage", regions.write)
            self.parts.register_staging(
                write_info, regions.write.mapping, registration, write=True
            )
            reads = ReadLeases(
                regions,
                tier.extents,
                run.node_epoch,
                registration,
                read_stage,
                tier.config.options,
            )
            self.parts.server.reads = reads
            self.ops.write_staging = WriteStaging(
                regions,
                tier.extents,
                write_info.pool_id,
                run.config,
                enabled=rs.ssd_write_qualified and self.parts.server.write_pinned,
            )
            run.store.ssd_staging = regions
            regions.metrics["writes_closed"] = int(not self.ops.write_staging.enabled)
            stage = reads.peer
        self.remote_ops.target = self.ops
        self.ops.start()
        self.parts.server.boot = run.server.host_boot_id
        self.parts.server.ready(
            run.server.server_epoch, [] if stage else self.parts.remote_pools()
        )
        if self.generation is not None:
            self.generation.start(run.config.region_extension.generation_poll_s)

    def check_generation(self) -> bool:
        if self.generation is None:
            return True
        usable = self.generation.check()
        if self.parts is not None:
            self.parts.server.boot = self.generation.boot
        return usable

    def _generation_changed(self) -> None:
        if self.parts is not None:
            self.parts.server.boot = self.generation.boot
            try:
                self.parts.revoke()
            except Exception as exc:
                self._fence_failed = exc
        self.run._end_run(
            "memory generation changed or unknown", CloseMode.LEAVE, new_run=True
        )

    def unmap_leased(
        self, run: NodeRun, tiers: Sequence[Leased], pools: Sequence[L1Pool]
    ) -> set[str]:
        earlier: set[str] = set()
        for tier in tiers:
            earlier |= set(tier.earlier_holds())
        return {p.pool_id for p in pools} - earlier

    def stop_workers(self) -> None:
        if self.generation is not None:
            self.generation.stop()
        if self.parts is not None:
            self.parts.server.stop()
        if self.ops is not None:
            try:
                self.ops.stop()
            except TimeoutError:
                if self.parts is not None:
                    self.parts.revoke()
                raise

    def close_exports(self) -> None:
        if self._fence_failed is not None:
            raise RuntimeError(
                "memory registration revocation failed"
            ) from self._fence_failed
        if self.parts is not None:
            if not self.parts.revoke() and (self.ssd or self.run._leases()):
                raise TimeoutError("private registration still holds memory")
        if self.extension is not None:
            deadline = time.monotonic() + EXTENSION_DRAIN_S
            try:
                while True:
                    if self.sweep_regions():
                        break
                    if time.monotonic() >= deadline:
                        raise RuntimeError("region extension still holds memory")
                    time.sleep(0.05)
            finally:
                if not self._extension_closed:
                    self.extension.close()
                    self._extension_closed = True
            self.extension = None
        if self.parts is not None:
            self.parts.close()
        for mapping in self._mappings:
            mapping.close()
        self._mappings.clear()

    def sweep_regions(self) -> bool:
        """Ask about fenced regions; False keeps mappings and RM holds alive."""
        with self._extension_lock:
            for pool_id, pool in list(self._regions.items()):
                if self.extension.retire(pool.region.handle.to_dict()):
                    del self._regions[pool_id]
            return not self._regions

    def connection_closed(self, conn: int) -> None:
        with self._extension_lock:
            self._hint_requests.pop(conn, None)
            self._write_hinted.drop_connection(conn)
        callback = getattr(self.extension, "connection_closed", None)
        if callback is not None:
            try:
                callback(conn)
            except Exception:
                logger.debug("extension connection cleanup failed", exc_info=True)

    def _ranges(self, locations) -> list[dict]:
        ranges = []
        for location in locations:
            pool = self._regions.get(location.pool_id)
            page = self.run.pools.find(location)
            if pool is None or page is None or location.kind != pool.info().kind:
                raise ValueError("hint range is not current")
            if not (
                0 < location.length
                and page.index * pool.page_size <= location.offset
                and location.offset + location.length
                <= (page.index + 1) * pool.page_size
            ):
                raise ValueError("hint range is outside its page")
            ranges.append(
                {
                    "handle": pool.region.handle.to_dict(),
                    "offset": location.offset,
                    "length": location.length,
                }
            )
        return ranges

    def hint(self, conn, request, done, is_closed=lambda: False) -> None:
        from maru_common.storage_types import Status

        action = request.action
        if (
            action not in self.hint_actions
            or action not in region_extension.READ_HINT_ACTIONS
        ):
            done(RemoteHintResponse(Status.REJECTED, error="hint action unsupported"))
            return
        added = False
        try:
            if not self.check_generation():
                raise ValueError("memory generation unavailable")
            if not request.request:
                raise ValueError("hint request is empty")
            if len(request.ranges) > MAX_HINT_RANGES:
                raise ValueError("too many hint ranges")
            with self._extension_lock:
                if is_closed():
                    return
                ranges = self._ranges(request.ranges)
                opened = self._hint_requests.setdefault(conn, set())
                if action in ("read_hint", "read_batch_hint"):
                    if (
                        request.request not in opened
                        and len(opened)
                        >= self.run.config.region_extension.hint_requests_max
                    ):
                        raise ValueError("too many hint requests")
                    added = request.request not in opened
                    opened.add(request.request)
                elif action == "read_hint_end":
                    opened.discard(request.request)
            self.extension.hint(
                conn,
                {
                    "action": str(action),
                    "request": request.request,
                    "epoch": self.run.node_epoch,
                },
                ranges,
            )
        except Exception as exc:
            if added:
                with self._extension_lock:
                    self._hint_requests.get(conn, set()).discard(request.request)
            done(RemoteHintResponse(Status.REJECTED, error=str(exc)))
        else:
            done(RemoteHintResponse(Status.OK))

    def reserve_hint(self, conn, request, credits, is_closed=lambda: False) -> None:
        if is_closed():
            return
        token = f"{request.op.origin}:{request.op.seq}"
        try:
            self.extension.hint(
                conn,
                {
                    "action": str(request.hint),
                    "request": token,
                    "epoch": self.run.node_epoch,
                    "timeout_ms": request.wait_ms,
                },
                self._ranges(credits),
            )
        except Exception:
            logger.debug("extension write hint failed", exc_info=True)
            return
        if self.write_ends:
            with self._extension_lock:
                if is_closed():
                    return
                ended = self._write_hinted.add((conn, token), credits)
            self._send_write_ends(ended)

    def write_end(self, conn, locations, is_closed=lambda: False, reserve=None):
        """The WRITEs to ``locations`` are over, committed or not.

        Called after a WRITE_DONE (its items' locations) and after a CANCEL
        (its locations, and with ``reserve``, the ``(origin, seq)`` of the
        RESERVE whose credits it returned). Sends the extension a write hint
        end for each write hint that named one of those pages.
        """
        if not self.write_ends or is_closed():
            return
        request = (conn, f"{reserve[0]}:{reserve[1]}") if reserve is not None else None
        with self._extension_lock:
            ended = self._write_hinted.pop(locations, request)
        self._send_write_ends(ended)

    def _send_write_ends(self, write_hints: list[WriteHint]) -> None:
        for conn, request in write_hints:
            try:
                self.extension.hint(
                    conn,
                    {
                        "action": region_extension.WRITE_HINT_END,
                        "request": request,
                        "epoch": self.run.node_epoch,
                    },
                    [],
                )
            except Exception:
                logger.debug("extension write hint end failed", exc_info=True)

    def worker_settled(self, run: NodeRun, incarnation: str) -> None:
        pass

    def block(self, refs: Iterable[PageRef]) -> None:
        pass

    def unblock(self, refs: Iterable[PageRef]) -> None:
        pass

    def after_kept(self, ref: PageRef, cause: KeptCause) -> None:
        pass

    def forget(self, ref: PageRef) -> None:
        pass

    def readers(self, ref: PageRef) -> int:
        return 0
