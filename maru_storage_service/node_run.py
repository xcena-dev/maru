# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Pool, metadata session and teardown for one node run."""

import logging
import mmap
import threading
import time
import uuid
from collections.abc import Callable

from maru_common.storage_types import (
    POOL_GROWTH_CAPABILITY,
    POOL_KINDS,
    POOL_RECLAIM_CAPABILITY,
    CloseMode,
    PoolInfo,
    run_holder,
)

from .config import (
    DEFAULT_HIGH_WATERMARK,
    DEFAULT_LOW_WATERMARK,
    NodeConfig,
    NodeConfigError,
    TierConfig,
)
from .config_fields import NotServableError as NotServableError
from .drivers.cxl import (
    DEFAULT_RENEW_S,
    OWN_HOLDER,
    CxlRegionPool,
    RegionSource,
)
from .drivers.dram import DramPoolError
from .drivers.registry import TIERS
from .drivers.ssd import SsdFile, SsdTier
from .node_store import DEFAULT_EVICT_INTERVAL_S, NodeStore
from .op_ledger import OP_WINDOW
from .ownership import NodeOwnership
from .placement import DEFAULT_KEPT_BACKOFF_S, PlacementPolicy
from .pool_manager import PageState, PoolManager
from .pool_set import PoolSet
from .ports import EpochChanged, NodeOpenError, NodeRole, ServerStopped
from .server_client import ServerClient
from .tiers import L1Tier, Leased, Tier, TierEnv

logger = logging.getLogger("maru_storage_service.service")


# How long a leave waits for the workers to unmap the leased pools (CXL)
DEFAULT_UNMAP_TIMEOUT_S = 30.0
# A DRAM pool that does not fit is tried again, this often (doubled up to the
# max), and logged this often
DRAM_RETRY_S = 1.0
DRAM_RETRY_MAX_S = 30.0
DRAM_LOG_S = 30.0


SERVED_TIERS = {
    "gpu": (["dram"], ["local_cxl"], ["remote"], ["ssd"]),
    "memory": (["dram"], ["local_cxl"], ["ssd"]),
}


class CapabilityRefusedError(RuntimeError):
    """MaruServer did not accept what the node needs to serve its role."""


def check_servable(config: NodeConfig) -> None:
    """Refuse configs that cannot be served in full."""
    stores = [t.store for t in config.tiers]
    if stores not in SERVED_TIERS.get(config.role, ()):
        served = ", ".join(
            f"[{', '.join(s)}]" for s in SERVED_TIERS.get(config.role, ())
        )
        raise NotServableError(
            f"serving the tiers {stores} is not implemented: only {served} are served"
        )
    for t in config.tiers:
        TIERS[t.store].check_servable(t)


class NodeRun:
    def __init__(
        self,
        config: NodeConfig,
        *,
        role: NodeRole,
        rpc_timeout_s: float = 2.0,
        gpu_drain_grace_s: float = 5.0,
        evict_interval_s: float = DEFAULT_EVICT_INTERVAL_S,
        kept_backoff_s: float = DEFAULT_KEPT_BACKOFF_S,
        host_boot_id: str | None = None,
        node_epoch: str | None = None,
        op_window: int = OP_WINDOW,
        region_source: RegionSource | None = None,
        cxl_renew_s: float = DEFAULT_RENEW_S,
        unmap_timeout_s: float = DEFAULT_UNMAP_TIMEOUT_S,
        map_region: Callable[[CxlRegionPool], mmap.mmap] | None = None,
    ):
        """``map_region`` supplies the node's mapping of a CXL region."""
        check_servable(config)
        self.config = config
        self.role = role
        self.node_epoch = node_epoch or uuid.uuid4().hex
        # This process's RM hold on its mapped regions
        self.own_holder = run_holder(OWN_HOLDER, self.node_epoch)
        self.rpc_timeout_s = rpc_timeout_s
        self.gpu_drain_grace_s = gpu_drain_grace_s
        self.evict_interval_s = evict_interval_s
        self.kept_backoff_s = kept_backoff_s
        self.host_boot_id = host_boot_id
        self.op_window = op_window
        self.region_source = region_source
        self.cxl_renew_s = cxl_renew_s
        self.unmap_timeout_s = unmap_timeout_s
        self.map_region = map_region
        # The run's tiers by store name, in the order they started
        self._tiers: dict[str, Tier] = {}
        # Why the run ended on its own, and whether a new run follows
        self.ended: str | None = None
        self.new_run = False
        # An earlier run of this process may still have its pool mapped
        self.later_run = False
        # Why tearing the run down failed: nothing may run after it
        self.teardown_failed: str | None = None
        self._interrupted = threading.Event()
        self._finished = threading.Event()
        # One stop at a time, and never while a start is half done
        self._stop_lock = threading.Lock()
        self._lifecycle = threading.Lock()
        self.dynamic = False
        self.pool_set = None
        # MaruServer accepts NODE_POOL_REMOVE: idle pools go to other strides
        self.pool_reclaim = False
        self.pools: PoolManager | None = None
        self.server: ServerClient | None = None
        self.store: NodeStore | None = None
        self._ownership = NodeOwnership(
            config.state_dir,
            config.node_id,
            config.socket if config.role == "gpu" else None,
        )
        self._owns_ownership = True
        self.ssd_file = SsdFile(self._ownership)
        self.staging_ledger = None
        self.staging_regions = None
        self.lease_releases = None
        # Pools taken over from the run before: adopted or claimed from the RM
        self.adopted: list[str] = []
        self._credit_tiers: set[str] = set()
        self._stopped = threading.Event()

    def tier(self, store: str) -> Tier | None:
        """The run's tier ``store``, once made."""
        return self._tiers.get(store)

    def capabilities(self) -> list[str]:
        """The capability required for this node's role."""
        return self.role.capabilities() + (
            [POOL_GROWTH_CAPABILITY] if self.dynamic else []
        )

    def _leases(self) -> list[Leased]:
        """The run's leased tiers; a tier's thread may ask during the start."""
        return [t for t in list(self._tiers.values()) if isinstance(t, Leased)]

    def _closing_order(self) -> list[Tier]:
        """How a teardown stops and closes the tiers: the leased ones first,
        then the others in the order they started."""
        tiers = list(self._tiers.values())
        return [t for t in tiers if isinstance(t, Leased)] + [
            t for t in tiers if not isinstance(t, Leased)
        ]

    @property
    def claimed_elsewhere(self) -> bool:
        """A lessor gave the node to another run: never claimed back."""
        return any(t.claimed_elsewhere for t in self._leases())

    def _env(self) -> TierEnv:
        return TierEnv(
            node_id=self.config.node_id,
            node_epoch=self.node_epoch,
            page_size=self.config.page_size,
            own_holder=self.own_holder,
            interrupted=self._interrupted,
            later_run=self.later_run,
            on_lost=self._lose_regions,
            renew_s=self.cxl_renew_s,
            region_source=self.region_source,
            map_region=self.map_region,
        )

    def _make(self, tier: TierConfig) -> Tier:
        """The tier object of ``tier``, made by its store's TierSpec; the run
        keeps it."""
        spec = TIERS[tier.store]
        assert spec.make is not None  # check_servable lets served stores only
        made = spec.make(tier, self._env())
        if spec.leased != isinstance(made, Leased):
            raise TypeError(
                f"store {tier.store}: its spec says leased={spec.leased}, "
                f"but it made a {type(made).__name__}"
            )
        self._tiers[tier.store] = made
        return made

    def start(self) -> None:
        """Bring the node up; on failure everything started is undone.
        ServerStopped if stopped meanwhile, or if the run ended during the
        start (``ended``)."""
        try:
            with self._lifecycle:
                self._start()
        except EpochChanged as e:
            self._end_run(
                f"MaruServer no longer knows the session ({e})",
                CloseMode.RESTART,
                new_run=True,
            )
            raise ServerStopped(str(e)) from e
        except CapabilityRefusedError:
            self.stop(CloseMode.LEAVE)  # it never serves: gone, not back soon
            raise
        except BaseException:
            self.stop(CloseMode.RESTART)
            raise

    def _check_stopped(self) -> None:
        """After a blocking step: a stop asked meanwhile ends the start."""
        if self._stopped.is_set():
            raise ServerStopped()

    def _start(self) -> None:
        config = self.config
        top = config.top
        size = top.size
        high = (
            top.high_watermark
            if top.high_watermark is not None
            else DEFAULT_HIGH_WATERMARK
        )
        low = (
            top.low_watermark
            if top.low_watermark is not None
            else DEFAULT_LOW_WATERMARK
        )
        if size is None and top.store != "remote":
            raise NodeConfigError(f"the {top.store} tier needs a size")
        if self._interrupted.is_set():
            raise ServerStopped()
        self._ownership.claim()
        self.role.bind(self)
        for t in sorted(config.tiers, key=lambda t: TIERS[t.store].leased):
            self._make(t)
        self.server = ServerClient(
            config.server,
            config.node_id,
            self.node_epoch,
            rpc_timeout_s=self.rpc_timeout_s,
            host_boot_id=self.host_boot_id,
        )
        if self._interrupted.is_set():  # before interrupt() could stop it
            raise ServerStopped()
        observed = self.server.observe_run()
        self.dynamic = POOL_GROWTH_CAPABILITY in observed.capabilities
        if not self.dynamic and top.store == "dram" and top.region_size is not None:
            if top.region_size != top.size or top.region_size % config.page_size:
                raise NodeOpenError("fixed DRAM requires one page-aligned extent")
        previous = {}
        if self.dynamic and observed.node_epoch:
            previous = {
                r.pool.pool_id: r.pool
                for r in self.server.pool_list(
                    observed.server_epoch, observed.node_epoch, observed.pool_version
                )
            }
        for tier in self._tiers.values():
            if isinstance(tier, Leased):
                if self.dynamic:
                    tier.previous = previous
                tier.open()
                tier.claim()
                if self._interrupted.is_set():
                    raise ServerStopped()
                tier.start_renewing()
                self._check_stopped()
            elif not self.dynamic or top.store == "remote":
                self._open(tier)
        # In the order they started: the order pools are announced and logged
        tiers = self._tiers
        self.pools = PoolManager(
            config.budgets,
            config.page_size,
            ssd_write_timeout_s=top.options.get("timeout_s", 30),
        )
        ssd = tiers.get("ssd")
        if isinstance(ssd, SsdTier):
            ssd.open_run(self.ssd_file, self.pools)
        traits = config.traits()
        if self.dynamic and isinstance(tiers[top.store], L1Tier):
            tier = tiers[top.store]
            self.pool_set = PoolSet(self, tier)
            self.pools.growth = self.pool_set
            if config.role == "gpu" or self.role.parts is None:
                for pool in tier.pools:
                    self.pool_set.prepare(pool)
        self._credit_tiers = {name for name, t in traits.items() if t.credit}
        # A pool that ends with its run (DRAM) is never adopted
        for t in config.tiers:
            for info in self._listed(tiers[t.store]):
                if POOL_KINDS[info.kind].run_scoped:
                    self.pools.add_pool(
                        info, creditable=t.store in self._credit_tiers, tier=t.store
                    )
        placement = PlacementPolicy(high, low, kept_backoff_s=self.kept_backoff_s)
        self.store = self.role.make_store(self, placement, traits)
        leases = [t for t in tiers.values() if isinstance(t, Leased)]
        # The tier of each pool this run opens: adopted ones are among them
        announced = [(n, i) for n, t in tiers.items() for i in self._listed(t)]
        pool_tiers = {info.pool_id: name for name, info in announced}
        rm_domains = [d for t in leases for d in t.rm_domains()]
        reclaim = [POOL_RECLAIM_CAPABILITY] if self.pool_set is not None else []
        opened = self.server.open(
            [info for _, info in announced],
            rm_domains=rm_domains,
            capabilities=self.capabilities() + reclaim,
            observed=observed,
            quarantined=[p for t in leases for p in getattr(t, "quarantined", ())],
        )
        self._check_stopped()
        refused = set(self.capabilities()) - set(opened.capabilities)
        if refused:
            raise CapabilityRefusedError(
                f"MaruServer {config.server} does not accept {sorted(refused)}: "
                f"it cannot serve a {config.role} node"
            )
        self.opened = opened
        self.pool_reclaim = bool(reclaim) and reclaim[0] in opened.capabilities
        self.pool_registrations = dict(opened.pool_registrations)
        self.pools.set_epoch_seq(opened.epoch_seq)
        adopted_ids = {info.pool_id for info in opened.adopted}
        for info in opened.adopted:
            # Committed pages are READY; the rest wait for earlier holds.
            name = pool_tiers.get(info.pool_id)
            if name is None:
                raise RuntimeError(f"MaruServer adopted {info.pool_id}, not opened")
            self.pools.add_pool(
                info,
                creditable=False,
                state=PageState.QUARANTINED,
                tier=name,
                registration=self.pool_registrations.get(info.pool_id, 0),
            )
            self.pools.quarantine_pool(info.pool_id)
            items = self.server.recover_list(info.pool_id)
            refs = self.pools.recovered(
                info.pool_id, [(i.key, i.location) for i in items]
            )
            for ref in refs:
                placement.on_ready(ref, recovered=True)
            self.adopted.append(info.pool_id)
            logger.info("adopted pool %s: %d committed pages", info.pool_id, len(refs))
        # Claimed pools without Catalog entries start quarantined.
        for t in config.tiers:
            tier = tiers[t.store]
            for info in self._listed(tier):
                if info.pool_id in adopted_ids or POOL_KINDS[info.kind].run_scoped:
                    continue
                if isinstance(tier, Leased) and tier.taken_over(info.pool_id):
                    # The run before may have written it: quarantined as an
                    # adopted pool, with no committed page
                    self.pools.add_pool(
                        info,
                        creditable=False,
                        state=PageState.QUARANTINED,
                        tier=t.store,
                        registration=self.pool_registrations.get(info.pool_id, 0),
                    )
                    self.pools.quarantine_pool(info.pool_id)
                    self.adopted.append(info.pool_id)
                else:
                    self.pools.add_pool(
                        info,
                        creditable=t.store in self._credit_tiers,
                        tier=t.store,
                        registration=self.pool_registrations.get(info.pool_id, 0),
                    )
        self.store.start()
        # Quarantined while an earlier run holds the region in the RM
        earlier: dict[str, set[str]] = {}
        for lease in leases:
            earlier.update(lease.earlier_holds())
        for pool_id in self.adopted:
            if pool_id in earlier:
                logger.info(
                    "pool %s stays quarantined while earlier runs hold it: %s",
                    pool_id,
                    sorted(earlier[pool_id]),
                )
            else:
                self._end_quarantine(pool_id)
        for lease in leases:
            lease.watch_holds(self._end_quarantine)
        self.store.start_heartbeat()
        self.role.serve(self)
        if self.pool_set is not None:
            self.pool_set.start()
        logger.info(
            "StorageService %s serving %s node %s, pages of %d KiB",
            self.node_epoch,
            config.role,
            config.node_id,
            config.page_size >> 10,
        )
        for name, tier in tiers.items():
            if tier.pool_infos():
                logger.info("%s tier: %s", name, tier.describe(adopted_ids))

    def _listed(self, tier: Tier) -> list[PoolInfo]:
        """The pools opened by the store."""
        return tier.pool_infos()

    def _open(self, tier: Tier) -> None:
        """Open ``tier``. A DRAM pool that ran short of memory may fit once
        workers unmap an earlier run's pool: tried again with a backoff until
        it fits or the run is stopped, as is any DRAM failure of a later run
        in this process."""
        pause, logged = DRAM_RETRY_S, None
        while True:
            try:
                tier.open()
                return
            except DramPoolError as e:
                if not (e.short or self.later_run):
                    raise
                now = time.monotonic()
                if logged is None or now - logged >= DRAM_LOG_S:
                    logged = now
                    logger.warning(
                        "cannot allocate the dram pool yet; workers may still map "
                        "the pool of an earlier run. Trying again: %s",
                        e,
                    )
            if self._interrupted.wait(pause):
                raise ServerStopped("stopped while waiting for the dram pool")
            pause = min(pause * 2, DRAM_RETRY_MAX_S)

    def _end_quarantine(self, pool_id: str) -> None:
        """No earlier run holds the pool: its quarantined pages are free, and
        it gives credit if its tier does and MaruServer did not call it
        invalid. Never after a stop began."""
        assert self.pools is not None and self.store is not None
        with self._stop_lock:
            if self._stopped.is_set():
                return
            tier = self.pools.tier_of(pool_id)
            if tier is None:  # returned to the RM
                if self.pool_set is not None:
                    self.pool_set.capacity_changed()
                return
            creditable = tier in self._credit_tiers and not self.store.is_invalid(
                pool_id
            )
            freed = self.pools.end_pool_quarantine(pool_id, creditable)
        logger.info(
            "pool %s: no earlier run holds it; %d quarantined pages are free",
            pool_id,
            freed,
        )

    def interrupt(self) -> None:
        """Interrupt startup waits for storage or MaruServer."""
        self._interrupted.set()
        if self.config.top.store == "ssd":
            self.ssd_file.wake_drain_waiters()
        if self.server is not None:
            self.server.stop()

    def _lose_regions(self, reason: str) -> None:
        """A lease may end: stop with leave so no location keeps pointing at
        the leased pools and no worker copies into them. A new run follows
        unless another run claimed the node."""
        self._end_run(reason, CloseMode.LEAVE, new_run=not self.claimed_elsewhere)

    def _end_run(self, reason: str, mode: CloseMode, new_run: bool) -> None:
        """The run ends on its own: stop with ``mode`` on a thread of its own
        (the caller may be a thread the stop joins). The first reason wins;
        none after a stop began."""
        with self._stop_lock:
            if self.ended is not None or self._stopped.is_set():
                return
            self.ended, self.new_run = reason, new_run
        logger.warning("run %s ends (%s): %s", self.node_epoch, mode.value, reason)
        threading.Thread(
            target=self.stop, args=(mode,), name="maru-run-end", daemon=True
        ).start()

    def stop(self, mode: CloseMode = CloseMode.RESTART) -> None:
        """Stop serving, then NODE_CLOSE (restart: back soon; leave: gone)."""
        with self._stop_lock:
            if self._stopped.is_set():
                return
            self._stopped.set()
        self.interrupt()
        try:
            with self._lifecycle:  # a start still running gives up first
                self._teardown(mode)
                if self._owns_ownership and self.ssd_file.close():
                    if self.staging_regions is not None:
                        self.staging_regions.close()
                    if self.staging_ledger:
                        self.staging_ledger.close()
                    self._ownership.close()
        except Exception as e:
            self.teardown_failed = f"{type(e).__name__}: {e}"
            logger.exception("tearing run %s down failed", self.node_epoch)
        finally:
            self._finished.set()

    def _teardown(self, mode: CloseMode) -> None:
        if self.config.top.store == "remote" and self.server is not None:
            self.server.clear_memory_peer()
        if self.config.role == "memory":
            self.role.stop_workers()
        if self.pool_set is not None:
            self.pool_set.stop()
        tiers = self._closing_order()
        leases = self._leases()
        if self.config.role != "memory" and self.config.top.store == "ssd":
            self.role.stop_workers()
        for tier in tiers:
            tier.stop()
        # On leave workers unmap these before they go back
        unmapped = [
            t
            for t in tiers
            if isinstance(t, L1Tier) and isinstance(t, Leased) and t.unmap_on_leave
        ]
        if unmapped and mode == CloseMode.LEAVE:
            gone = self.role.unmap_leased(
                self, unmapped, [p for t in unmapped for p in t.pools]
            )
            for tier in unmapped:
                still = {p.pool_id for p in tier.pools} - gone
                if still:
                    # Their holds keep them out of reuse in the RM until unmapped
                    logger.warning(
                        "%s regions still mapped by a worker: %s",
                        tier.name,
                        sorted(still),
                    )
        if self.config.role != "memory" and self.config.top.store != "ssd":
            self.role.stop_workers()
        if self.server is not None:
            self.server.stop()
        if self.store is not None:
            self.store.stop()
            stats = self.store.stats()
            logger.info(
                "this run's retire results: %s; credit short bytes: %s",
                stats["retire_results"],
                stats["credit_short_bytes"],
            )
        self.role.close_exports()
        if self.pool_set is not None:
            self.pool_set.close()
        if self.config.role == "memory" or self.pool_set is not None:
            for lease in leases:
                lease.after_transfers_closed()
        if self.server is not None:
            if self.server.close_session(mode):
                logger.info("node session closed (%s)", mode.value)
            self.server.close()
        if mode == CloseMode.LEAVE:
            for lease in leases:
                lease.release()
        for tier in tiers:
            tier.close()

    def wait(self, timeout: float | None = None) -> bool:
        """Whether stopping has begun."""
        return self._stopped.wait(timeout)

    def wait_finished(self, timeout: float | None = None) -> bool:
        """Whether a stop has run to its end."""
        return self._finished.wait(timeout)
