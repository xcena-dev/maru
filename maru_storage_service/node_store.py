# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Page publication, retirement, central deletion and eviction."""

import collections
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from maru_common.protocol import CommitItem, NodeHeartbeatResponse
from maru_common.storage_types import (
    MAX_BATCH,
    BlockRequest,
    ItemOutcome,
    ItemResult,
    KeptCause,
    KeyLocation,
    PoolKind,
    Status,
)

from .config import TierTraits
from .placement import PlacementPolicy
from .pool_manager import InvalidTransitionError, PageRef, PageState, PoolManager
from .ports import EpochChanged, LocalPinPort, MetadataPort, ReplyError, ServerStopped
from .tiers import Level

logger = logging.getLogger("maru_storage_service.storage_manager")

DEFAULT_EVICT_INTERVAL_S = 0.05
# Wait for more WRITE_DONE items to join a COMMIT batch
COMMIT_LINGER_S = 0.002


@dataclass(eq=False)
class _WriteDone:
    """Written pages committing: ``finish`` gets every item's outcome."""

    finish: Callable[[list[ItemOutcome]], None]
    outcomes: list[ItemOutcome | None]
    remaining: int
    on_unknown: Callable[[], None] | None
    unknown: bool = False


@dataclass(eq=False)
class _HandOver:
    """A request for a region of another stride: a starved stride's, or
    (``colder``) one that would otherwise retire a page used after every
    READY page of that region."""

    stride: int
    # Pools the requesting workers cannot use, and regions a held key kept
    excluded: set[str]
    colder: bool = False
    # The region chosen and closed to new credit, at its registration
    pool_id: str | None = None
    registration: int = 0
    # A peer row is reserved for it
    row: bool = False


@dataclass(eq=False)
class _Ticket:
    ref: PageRef
    item: CommitItem
    write_done: _WriteDone
    index: int


class NodeStore:
    def __init__(
        self,
        *,
        node_epoch: str,
        pool_manager: PoolManager,
        placement: PlacementPolicy,
        local_pins: LocalPinPort,
        metadata: MetadataPort,
        evict_interval_s: float = DEFAULT_EVICT_INTERVAL_S,
        traits: dict[str, TierTraits] | None = None,
        on_end: Callable[[str], None] = lambda reason: None,
    ):
        """``on_end`` ends a run whose metadata result stays unknown."""
        self.node_epoch = node_epoch
        # By tier name, in config order
        self.traits = traits or {
            "dram": TierTraits(
                "dram", Level.L1, PoolKind.DRAM, credit=True, evicts=False
            )
        }
        self.credit_tiers = [n for n, t in self.traits.items() if t.credit]
        self.pools = pool_manager
        self.placement = placement
        self.local_pins = local_pins
        self.ssd_staging = None
        self.metadata = metadata
        self.evict_interval_s = evict_interval_s
        self._on_end = on_end
        self._lock = threading.RLock()
        self._cv = threading.Condition(self._lock)
        self._tickets: collections.deque[_Ticket] = collections.deque()
        self._demand_retire = collections.deque()
        self._active_retire = collections.Counter()
        self._retiring: set[PageRef] = set()
        # Pages of block requests to RETIRE at a time (they stay blocked)
        self._retire_queue: dict[PageRef, float] = {}
        self._central: set[PageRef] = set()
        self._blocks: dict[str, set[PageRef]] = {}
        self._evict_wake = threading.Event()
        # Why this run is over: nothing more goes to MaruServer
        self._ended: str | None = None
        self._stopping = False
        self._threads: list[threading.Thread] = []
        # RETIRE results by outcome ("RETIRED", "KEPT:PINNED", ...)
        self.retire_results: collections.Counter[str] = collections.Counter()
        # Pools MaruServer called INVALID: no credit or eviction
        self._invalid_pools: set[str] = set()
        # One hand-over of a region to another stride at a time
        self._hand_over: _HandOver | None = None
        # Strides granted or short of space since the last eviction pass,
        # with the pools their workers cannot use
        self._write_demand: dict[int, set[str]] = {}
        # By stride: the regions a held key kept from a colder hand-over, with
        # their newest use and registration; not compared while both stay
        self._kept_regions: dict[int, dict[str, tuple[int, int]]] = {}
        # The region last given to the pool thread came from a colder one
        self._handed_colder = False

    def start(self) -> None:
        """After the session opened."""
        for target, name in (
            (self._commit_loop, "maru-commit"),
            (self._evict_loop, "maru-evict"),
        ):
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)

    def start_heartbeat(self) -> None:
        """Report pool usage and act on each reply; a lost session ends the
        run."""
        self.metadata.start_heartbeat(
            lambda: self.pools.usage(page=True), self.on_heartbeat, self.end_run
        )

    def stop(self) -> None:
        """Stop the threads; unresolved requests are given up."""
        with self._cv:
            self._stopping = True
            abandoned = list(self._tickets)
            self._tickets.clear()
            self._cv.notify_all()
        self._abandon(abandoned)
        self._evict_wake.set()
        self.metadata.stop()
        for thread in self._threads:
            thread.join(timeout=10.0)
        self._threads.clear()

    @property
    def ended(self) -> str | None:
        """Why this run is over, or None."""
        return self._ended

    def end_run(self, reason: str) -> None:
        """This run cannot go on (MaruServer restarted or ended it, or a
        result stays unknown): no new credit, nothing more to MaruServer, and
        ``on_end`` starts a new run. Pages whose state is unknown are never
        reused: they go with the run."""
        with self._cv:
            if self._ended is not None or self._stopping:
                return
            self._ended = reason
            self._hand_over = None
            self._cv.notify_all()
        self.pools.stop_credit(reason)
        logger.error("this run ends: %s", reason)
        self._on_end(reason)

    def stats(self) -> dict:
        with self._lock:
            return {
                **(
                    {"ssd_staging": self.ssd_staging.stats()}
                    if self.ssd_staging
                    else {}
                ),
                "ended": self._ended,
                "pending_commits": len(self._tickets),
                "retire_results": dict(self.retire_results),
                "credit_short": dict(self.pools.credit_short),
                "credit_short_bytes": dict(self.pools.credit_short_bytes),
            }

    def commit_written(
        self,
        outcomes: list[ItemOutcome | None],
        pages: dict[int, tuple[PageRef, CommitItem]],
        finish: Callable[[list[ItemOutcome]], None],
        *,
        on_unknown: Callable[[], None] | None = None,
    ) -> None:
        """COMMIT written PENDING pages, by item index, in the next batches;
        ``finish`` gets every item's outcome once all are known (``outcomes``
        holds those of the other items)."""
        wd = _WriteDone(
            finish=finish,
            outcomes=list(outcomes),
            remaining=len(pages),
            on_unknown=on_unknown,
        )
        tickets = [
            _Ticket(ref=ref, item=item, write_done=wd, index=i)
            for i, (ref, item) in pages.items()
        ]
        if not tickets:
            self._finish_write_done(wd)
            return
        with self._cv:
            if on_unknown is None or (not self._stopping and self._ended is None):
                self._tickets.extend(tickets)
                self._cv.notify_all()
                return
        self._finish_write_done(wd)

    def _finish_write_done(self, wd: _WriteDone) -> None:
        unknown = None in wd.outcomes
        assert wd.on_unknown is not None or not unknown
        try:
            if wd.on_unknown is not None and (
                wd.unknown or self._stopping or self._ended or unknown
            ):
                wd.on_unknown()
            else:
                wd.finish(wd.outcomes)
        except Exception:
            logger.exception("finishing a WRITE_DONE failed")

    def _paused(self) -> bool:
        """Caller holds the lock: nothing goes to MaruServer now."""
        return self._ended is not None

    def _commit_loop(self) -> None:
        while True:
            with self._cv:
                while not self._stopping and (not self._tickets or self._paused()):
                    self._cv.wait()
                if self._stopping:
                    return
                if len(self._tickets) < MAX_BATCH:
                    self._cv.wait(COMMIT_LINGER_S)
                    if self._stopping:
                        return
                    if self._paused():
                        continue
                batch = [
                    self._tickets.popleft()
                    for _ in range(min(MAX_BATCH, len(self._tickets)))
                ]
            if batch:
                self._commit_batch(batch)
            if self._stopping:
                return

    def _abandon(self, batch):
        with self._cv:
            self._tickets.extendleft(
                t for t in reversed(batch) if t.write_done.on_unknown is None
            )
        for ticket in batch:
            wd = ticket.write_done
            if wd.on_unknown is not None:
                with self._lock:
                    wd.remaining -= 1
                    finished = wd.remaining == 0
                if finished:
                    self._finish_write_done(wd)

    def _commit_batch(self, batch: list[_Ticket]) -> None:
        try:
            response = self.metadata.commit([t.item for t in batch])
        except (EpochChanged, ServerStopped) as e:
            # Not sent again: the run is over
            self._abandon(batch)
            if isinstance(e, EpochChanged):
                self.end_run(f"MaruServer no longer knows the session ({e})")
            return
        except ReplyError:
            # It ran, but the results are unusable
            self._apply_commit(batch, None)
            return
        except Exception:
            logger.exception("COMMIT failed; the pages stay PENDING")
            with self._cv:
                retry = not self._stopping and not self._ended
                if retry:
                    self._tickets.extendleft(reversed(batch))
            if not retry:
                self._abandon(batch)
            time.sleep(0.1)
            return
        self._apply_commit(batch, response)

    def _apply_commit(self, batch: list[_Ticket], response) -> None:
        outcomes: list[ItemOutcome | None]
        if response is None:
            outcomes = [None] * len(batch)
        elif response.status == Status.OK:
            outcomes = response.items
        else:
            # Not run: none of these locations is in the Catalog
            logger.error(
                "COMMIT refused as a whole (%s %s); %d pages are freed",
                response.status,
                response.error,
                len(batch),
            )
            outcomes = [ItemOutcome(ItemResult.REJECTED)] * len(batch)
        added = False
        finished = []
        for ticket, outcome in zip(batch, outcomes, strict=True):
            try:
                if ticket.item.location.kind == PoolKind.SSD and (
                    self._stopping or self._ended
                ):
                    answer = None
                else:
                    answer, freshly_added = self._apply_outcome(ticket, outcome)
                    added = added or freshly_added
            except Exception:
                logger.exception("applying the COMMIT result of %s failed", ticket.ref)
                answer = None
                if ticket.write_done.on_unknown is not None:
                    self.end_run("could not apply COMMIT result")
            wd = ticket.write_done
            if answer is None and wd.on_unknown is None:
                answer = ItemOutcome(ItemResult.REJECTED)
            with self._lock:
                wd.outcomes[ticket.index] = answer
                wd.remaining -= 1
                if wd.remaining == 0:
                    finished.append(wd)
        for wd in finished:
            self._finish_write_done(wd)
        if added:
            self._evict_wake.set()

    def _apply_outcome(self, ticket: _Ticket, outcome: ItemOutcome | None):
        """Move the page by its COMMIT result; returns (answer, added)."""
        result = outcome.result if outcome is not None else None
        if result == ItemResult.ADDED:
            # Read first: a READY page may leave with its region
            stride = self.pools.pool_info(ticket.ref.pool_id).page_size
            self.pools.commit_added(ticket.ref)
            self.placement.on_ready(ticket.ref)
            if self.pools.grant_changes.enabled:
                self.pools.grant_changes.changed("pending", ("space", stride))
            return outcome, True
        if result in (ItemResult.DUPLICATE, ItemResult.REJECTED):
            self.pools.commit_freed(ticket.ref)
            return outcome, False
        # Unknown whether the location is in the Catalog: the page stays
        # PENDING and goes with the run
        ticket.write_done.unknown = True
        self.end_run(f"COMMIT of page {ticket.ref} answered {result}")
        return None, False

    def wake_eviction(self) -> None:
        self._evict_wake.set()

    def _evict_loop(self) -> None:
        while True:
            self._evict_wake.wait(self.evict_interval_s)
            self._evict_wake.clear()
            with self._cv:
                if self._stopping:
                    return
                run = not self._paused()
            try:
                self._reclaim_retiring()
                if run:
                    with self._lock:
                        demand = list(self._demand_retire)
                        self._demand_retire.clear()
                    for refs, items in demand:
                        self.retire(refs, items)
                    self._retire_queued()
                    self._hand_over_step()
                    self._evict_once()
            except ServerStopped:
                return
            except Exception:
                logger.exception("eviction pass failed")

    def _evict_once(self) -> None:
        with self._lock:
            demand, self._write_demand = self._write_demand, {}
        for name, traits in self.traits.items():
            if self._halted():
                return
            if not traits.evicts:
                continue
            pools = self._evictable_pools(name)
            if not pools:
                continue
            growth = self.pools.growth
            if growth is None:
                self._evict_pools(name, pools, traits.credit)
                continue
            grades = {}
            for pool_id in pools:
                info = self.pools.pool_info(pool_id)
                if info is not None:  # not handed over meanwhile
                    grades.setdefault(info.page_size, []).append(pool_id)
            for stride, group in grades.items():
                if not growth.can_grow(stride) and not self._region_coming(
                    name, group, stride, demand.get(stride)
                ):
                    self._evict_pools(name, group, traits.credit, stride)

    def _evict_pools(self, name, pools, credit, stride=None):
        refs, items = self._eviction_batch(name, pools, credit, stride)
        if refs:
            self.retire(refs, items)

    def unmap_pools(self, pools, timeout_s, cancelled=lambda: False):
        """No worker maps a memory node's pools: each is done. The node keeps
        its own mapping and NIC registrations for the next registration."""
        return {pool_id for pool_id, _ in pools}

    def request_remote_retire(self, stride, excluded):
        """Make room for a short store of ``stride``: "retire" when pages of
        its own leave, "region" when a colder region of another stride is
        asked for instead (see _ask_colder), "" when neither."""
        for name, traits in self.traits.items():
            if not traits.evicts or not traits.credit:
                continue
            pools = self._stride_pools(name, stride, excluded)
            if not pools:
                continue
            with self._lock:
                if any(self._active_retire[p] for p in pools):
                    return "retire"
            if self.placement.retiring_from(pools):
                return "retire"
            if self._ask_colder(name, pools, stride, excluded):
                return "region"
            refs, items = self._eviction_batch(name, pools, True, stride)
            if refs:
                with self._lock:
                    self._demand_retire.append((refs, items))
                self.wake_eviction()
                return "retire"
            if self.placement.retiring_from(pools):
                return "retire"
        return ""

    def note_write_demand(self, stride: int, excluded) -> None:
        """A store of ``stride`` got credit or lacked space: the next
        eviction pass compares its pages with colder regions once."""
        with self._lock:
            self._write_demand.setdefault(stride, set()).update(excluded)

    def want_region(self, stride: int, excluded) -> None:
        """A store of ``stride`` was refused for lack of space: ask the
        evictor for a region of another stride, for the next stores.
        Requests of the same starved stride join; any other waits its turn."""
        with self._lock:
            want = self._hand_over
            if want is None:
                self._hand_over = _HandOver(stride, set(excluded))
            elif want.stride == stride and want.pool_id is None and not want.colder:
                want.excluded.update(excluded)
            else:
                return
        self._evict_wake.set()

    def _ask_colder(self, name, pools, stride, excluded) -> bool:
        """Ask the evictor to hand ``stride`` a region of another stride
        instead of retiring pages of ``pools``, when every READY page of
        that region was used before the next of them; whether it did. Such
        a request of the same stride not closed yet takes this one in."""
        growth = self.pools.growth
        if growth is None or growth.tier.name != name:
            return False
        with self._lock:
            want = self._hand_over
            if want is not None:
                if want.colder and want.stride == stride and want.pool_id is None:
                    want.excluded.update(excluded)
                    return True
                return False
        if not growth.short_of_space(stride):
            return False
        excluded = set(excluded)
        with self._lock:
            kept = dict(self._kept_regions.get(stride, ()))
        for pool_id, seen in kept.items():
            use = self.placement.newest_use(pool_id)
            if seen == (use, self.pools.registration(pool_id)):
                excluded.add(pool_id)
        donors = self.pools.donors(name, stride, excluded)
        if self._colder_region(name, pools, stride, donors) is None:
            return False
        with self._lock:
            want = self._hand_over
            if want is not None:
                if want.colder and want.stride == stride and want.pool_id is None:
                    want.excluded.update(excluded)
                    return True
                return False
            if self._paused() or self._stopping:
                return False
            self._hand_over = _HandOver(stride, excluded, colder=True)
        self._evict_wake.set()
        return True

    def _region_coming(self, name, pools, stride, excluded) -> bool:
        """A colder region is on its way to ``stride``, or is asked for now
        when ``excluded`` comes with write demand: the same shortfall does
        not retire pages of ``pools`` as well."""
        with self._lock:
            want = self._hand_over
            if want is not None and want.colder and want.stride == stride:
                return True
            handed = self._handed_colder
        if handed and self.pools.growth.handing_over(stride):
            return True
        return excluded is not None and self._ask_colder(name, pools, stride, excluded)

    def _colder_region(self, name, pools, stride, donors):
        """placement.colder_region for the next eviction batch of ``pools``."""
        if not pools or not donors:
            return None
        usage = self._pressure(name, pools, self.traits[name].credit, stride)
        if usage is None:
            return None
        return self.placement.colder_region(name, usage["strides"], donors, **usage)

    def _stride_pools(self, name, stride, excluded) -> list[str]:
        """The evictable pools of ``stride`` in tier ``name``, not
        ``excluded``."""
        return [
            p
            for p in self._evictable_pools(name)
            if p not in excluded
            and getattr(self.pools.pool_info(p), "page_size", None) == stride
        ]

    def _hand_over_step(self) -> None:
        """Serve the hand-over request: close a donor region, REMOVE it from
        MaruServer with its keys and give it to the pool thread. A pinned or
        preserved key keeps the region: the next pass tries another one."""
        with self._lock:
            want = self._hand_over
        if want is None:
            return
        growth = self.pools.growth
        try:
            if want.pool_id is None and not self._close_donor(want, growth):
                return
            refs = self.pools.pages_in(want.pool_id, PageState.READY)
            if not self.placement.claim(want.pool_id, refs):
                # A RETIRE or COMMIT there is not over: the next pass looks again
                return
            if not self.metadata.remove_pool(
                want.pool_id, want.registration, with_keys=True
            ):
                self.placement.release(refs, backoff=False)
                self._keep_donor(want, growth)
                return
            with self._lock:
                self.retire_results[ItemResult.RETIRED.value] += len(refs)
            for ref in refs:
                self._retired(ref)
            self._reclaim_retiring()
            growth.hand_over(want.pool_id, want.registration, want.stride)
            with self._lock:
                want.row = False  # its row goes with it
                self._handed_colder = want.colder
            self._end_hand_over(want, growth)
        except Exception as exc:
            self._end_hand_over(want, growth)
            if isinstance(exc, ServerStopped):
                raise
            logger.exception("hand-over of pool %s failed", want.pool_id)
            if want.pool_id is not None:
                # Closed, and maybe removed: it is not used again in this run
                self.end_run(f"hand-over of pool {want.pool_id} failed: {exc}")

    def _close_donor(self, want: _HandOver, growth) -> bool:
        """Check the request again, then close the donor region for it."""
        with self._lock:
            excluded = set(want.excluded)
        if (
            growth is None
            or not growth.short_of_space(want.stride)
            or not growth.reserve_row()
        ):
            self._end_hand_over(want, None)
            return False
        with self._lock:
            want.row = True
        name = growth.tier.name
        found = None
        if want.colder:
            # Compared again with the stride's current next page
            pools = self._stride_pools(name, want.stride, excluded)

            def pick(donors):
                nonlocal found
                found = self._colder_region(name, pools, want.stride, donors)
                return found and found[0]

        else:

            def pick(donors):
                if self.pools.available_pool(self.credit_tiers, want.stride, excluded):
                    return None  # pages of its own came free meanwhile
                return min(donors, key=self.placement.newest_use, default=None)

        chosen = self.pools.close_donor(name, want.stride, excluded, pick)
        if chosen is None:
            self._end_hand_over(want, growth)
            return False
        with self._lock:
            want.pool_id, want.registration = chosen
        if found is not None:
            logger.info(
                "pool %s (last used at %d, before %d) closed to hand it over "
                "to %d-byte pages",
                want.pool_id,
                found[1],
                found[2],
                want.stride,
            )
        else:
            logger.info(
                "pool %s closed to hand it over to %d-byte pages",
                want.pool_id,
                want.stride,
            )
        return True

    def _keep_donor(self, want: _HandOver, growth) -> None:
        """Give the donor back to its stride if it is still a valid region of
        this run at the same registration, and go on to another one."""
        pool_id = want.pool_id
        use = self.placement.newest_use(pool_id)
        self._release_row(want, growth)
        with self._lock:
            ended = self._ended is not None or self._stopping
            if want.colder:
                kept = self._kept_regions.setdefault(want.stride, {})
                kept[pool_id] = use, want.registration
            want.excluded.add(pool_id)
            want.pool_id = None
        stride = None
        if not ended and not self.is_invalid(pool_id):
            stride = self.pools.reopen(pool_id, want.registration)
        logger.info("pool %s keeps its page size: a key of it is held", pool_id)
        if stride is not None:
            self.pools.grant_changes.changed(("space", stride))
        self._evict_wake.set()

    def _end_hand_over(self, want: _HandOver, growth) -> None:
        """Forget the request and release its peer row."""
        with self._lock:
            if self._hand_over is want:
                self._hand_over = None
        self._release_row(want, growth)

    def _release_row(self, want: _HandOver, growth) -> None:
        """Release the request's peer row, once, through ``growth``."""
        with self._lock:
            row, want.row = want.row, False
        if row and growth is not None:
            growth.release_row()

    def _eviction_batch(self, name, pools, credit, stride):
        usage = self._pressure(name, pools, credit, stride)
        if usage is None:
            return [], []
        return self._ready_items(
            self.placement.candidates(name, usage["strides"], limit=MAX_BATCH, **usage)
        )

    def _pressure(self, name, pools, credit, stride) -> dict | None:
        """The usage of ``pools`` as candidates() takes it, without those
        handed over meanwhile; None if all were."""
        capacity, free, retiring, strides = self._tier_usage(pools)
        if not strides:
            return None
        page_size = min(strides.values())
        reserve = self.pools.budgets.transfer_reserve_bytes.get(name, 0)
        if stride is not None and reserve:
            other_free = self.pools.bytes_in(PageState.FREE) - free
            reserve = max(0, reserve - other_free)
        return {
            "capacity": capacity,
            "free_bytes": free,
            "retiring_bytes": retiring,
            "page_size": page_size,
            "strides": strides,
            "demand_bytes": reserve + page_size if credit else 0,
        }

    def _halted(self) -> bool:
        """Nothing may go to MaruServer now."""
        with self._lock:
            paused = self._paused() or self._stopping
        return paused or self.metadata.epoch_lost

    def _evictable_pools(self, name: str) -> list[str]:
        """The tier's pools pressure is measured over and removed from: not
        invalid, not quarantined for an earlier run and (in the credit tier)
        creditable."""
        traits = self.traits[name]
        with self._lock:
            invalid = set(self._invalid_pools)
        pools = []
        for pool_id in self.pools.pool_ids():
            if (
                self.pools.tier_of(pool_id) != name
                or pool_id in invalid
                or self.pools.pool_quarantined(pool_id)
                or (traits.credit and not self.pools.creditable(pool_id))
            ):
                continue
            pools.append(pool_id)
        return pools

    def _tier_usage(self, pools: list[str]) -> tuple[int, int, int, dict[str, int]]:
        """Capacity, FREE bytes, RETIRING bytes and page size over ``pools``."""
        capacity = free = retiring = 0
        strides = {}
        for pool_id in pools:
            info = self.pools.pool_info(pool_id)
            if info is None:
                continue
            capacity += info.capacity
            free += self.pools.bytes_in(PageState.FREE, pool_id)
            retiring += self.pools.bytes_in(PageState.RETIRING, pool_id)
            strides[pool_id] = info.page_size
        return capacity, free, retiring, strides

    def _ready_items(self, candidates) -> tuple[list[PageRef], list[KeyLocation]]:
        refs, items = [], []
        for ref in candidates:
            page = self.pools.page(ref)
            if (
                page is None
                or page.state != PageState.READY
                or page.key is None
                or page.location is None
            ):
                self.placement.on_gone(ref)
                self._forget_queued(ref)
                continue
            refs.append(ref)
            items.append(KeyLocation(key=page.key, location=page.location))
        return refs, items

    def _retire_queued(self) -> None:
        """RETIRE pages of block requests; one that is in flight already is
        looked at again after that."""
        now = time.monotonic()
        with self._lock:
            due = [r for r, at in self._retire_queue.items() if at <= now]
        due = [r for r in due if not self.placement.in_flight(r)]
        with self._lock:
            for ref in due:
                self._retire_queue[ref] = float("inf")  # in flight
        for i in range(0, len(due), MAX_BATCH):
            refs, items = self._ready_items(due[i : i + MAX_BATCH])
            if refs:
                self.retire(refs, items)

    def retire(
        self, refs: list[PageRef], items: list[KeyLocation]
    ) -> list[ItemOutcome] | None:
        """Block local pins, RETIRE, act on each result; returns the results,
        None if there are none. A result left unknown holds the pages (never
        reused) and ends the run."""
        if not self.pools.grant_changes.enabled:
            return self._retire(refs, items)
        pools = {r.pool_id for r in refs}
        # Taken first: a pool handed over later has another page size
        strides = {info.page_size for info in map(self.pools.pool_info, pools) if info}
        with self._lock:
            self._active_retire.update(pools)
        try:
            return self._retire(refs, items)
        finally:
            with self._lock:
                self._active_retire.subtract(pools)
            self.pools.grant_changes.changed(*(("space", stride) for stride in strides))

    def _retire(self, refs, items):
        with self._lock:
            paused = self._paused()
        if paused or self.metadata.epoch_lost:
            self._retire_failed(refs)  # not sent
            return None
        self.local_pins.block(refs)
        try:
            response = self.metadata.retire(items)
        except ServerStopped:
            self._hold(refs)
            raise
        except EpochChanged as e:
            self._hold(refs)
            self.end_run(f"MaruServer no longer knows the session ({e})")
            return None
        except Exception as e:
            if not isinstance(e, ReplyError):
                logger.exception("RETIRE failed")
            self._hold(refs)
            self.end_run(f"RETIRE of {len(refs)} pages: result unknown ({e})")
            return None
        if response.status != Status.OK:
            logger.error(
                "RETIRE refused as a whole: %s %s", response.status, response.error
            )
            self._retire_failed(refs)
            return None
        for ref, outcome in zip(refs, response.items, strict=True):
            try:
                self._apply_retire(ref, outcome)
            except Exception:
                logger.exception("applying the RETIRE result of %s failed", ref)
                self._hold([ref])
        self._reclaim_retiring()
        return list(response.items)

    def _apply_retire(
        self,
        ref: PageRef,
        outcome: ItemOutcome,
        results: collections.Counter[str] | None = None,
    ) -> None:
        with self._lock:
            central = ref in self._central
            cause = f":{outcome.cause.value}" if outcome.cause else ""
            counts = self.retire_results if results is None else results
            counts[f"{outcome.result.value}{cause}"] += 1
        if outcome.result == ItemResult.RETIRED:
            self._retired(ref)
        elif outcome.result == ItemResult.KEPT and outcome.cause == KeptCause.PINNED:
            if central:
                self._retry_queued([ref])  # stays blocked
            else:
                self.local_pins.after_kept(ref, KeptCause.PINNED)
                self.placement.kept(ref, KeptCause.PINNED)
        elif outcome.result == ItemResult.KEPT and outcome.cause == KeptCause.MOVED:
            self._reconcile_moved(ref, outcome.key, outcome.location)
        elif outcome.result == ItemResult.KEPT and outcome.cause == KeptCause.INVALID:
            self._pool_invalid(ref)
        else:
            self._hold([ref])
            self.end_run(f"RETIRE of {ref} answered {outcome.result} {outcome.cause}")

    def _retired(self, ref: PageRef) -> None:
        self.pools.retired(ref)
        self.placement.retired(ref)
        self._forget_queued(ref)
        with self._lock:
            self._retiring.add(ref)

    def _reconcile_moved(self, ref: PageRef, key, occupant) -> None:
        """KEPT(MOVED): another published location occupies the page. Never
        free it; the ledger takes the occupant as its READY entry."""
        self._forget_queued(ref)
        if key is None or occupant is None:
            logger.error("RETIRE of %s: MOVED without an occupant; page held", ref)
            self.placement.hold(ref)
            return
        try:
            new = self.pools.reconcile(ref, key, occupant)
        except InvalidTransitionError as e:
            logger.error(
                "RETIRE of %s: MOVED to %s does not fit (%s); page held",
                ref,
                occupant,
                e,
            )
            self.placement.hold(ref)
            return
        logger.warning("page %s holds %s %s per the Catalog", ref, key, occupant)
        self.placement.on_gone(ref)
        self.local_pins.forget(ref)
        self.placement.on_ready(new)

    def is_invalid(self, pool_id: str) -> bool:
        """MaruServer said the pool is no longer valid for this node."""
        with self._lock:
            return pool_id in self._invalid_pools

    def _pool_invalid(self, ref: PageRef) -> None:
        with self._lock:
            self._invalid_pools.add(ref.pool_id)
        if self.pools.disable_pool(ref.pool_id):
            logger.error(
                "MaruServer says pool %s is no longer valid for this node; it is "
                "not used any more",
                ref.pool_id,
            )
        self._hold([ref])

    def _retire_failed(self, refs: list[PageRef]) -> None:
        """No usable result: queued pages are tried again, others reopened."""
        with self._lock:
            queued = [r for r in refs if r in self._central]
        self._retry_queued(queued)
        others = [r for r in refs if r not in queued]
        self.local_pins.unblock(others)
        self.placement.release(others)

    def _hold(self, refs: list[PageRef]) -> None:
        for ref in refs:
            self._forget_queued(ref)
            self.placement.hold(ref)

    def _retry_queued(self, refs: list[PageRef]) -> None:
        """Their RETIRE is over; they stay blocked and are sent again."""
        at = time.monotonic() + self.placement.kept_backoff_s
        for ref in refs:
            self.placement.hold(ref)
        with self._lock:
            for ref in refs:
                self._retire_queue[ref] = at

    def _forget_queued(self, ref: PageRef) -> None:
        with self._lock:
            self._retire_queue.pop(ref, None)
            self._central.discard(ref)

    def _reclaim_retiring(self) -> None:
        with self._lock:
            refs = list(self._retiring)
        for ref in refs:
            # Not reused while a reader or an I/O may still touch it
            if self.local_pins.readers(ref) or not self.pools.reclaim(ref):
                continue
            self.local_pins.forget(ref)
            with self._lock:
                self._retiring.discard(ref)

    def on_heartbeat(self, response: NodeHeartbeatResponse) -> None:
        for block in response.blocks:
            self._block(block)
        sent = {b.block_id for b in response.blocks}
        with self._lock:
            for block_id in list(self._blocks):
                if block_id not in sent and not self._blocks[block_id] & self._central:
                    del self._blocks[block_id]
        if response.access:  # last: malformed hints raise ValueError
            self.placement.on_access(self.pools.find_ready(response.access.reads()))

    def _block(self, block: BlockRequest) -> None:
        """A central delete: block new local pins, then RETIRE the items. It is
        sent again until done, so pages already taken are skipped."""
        refs: list[PageRef] = []
        for item in block.items:
            ref = self.pools.find(item.location)
            page = self.pools.page(ref) if ref is not None else None
            if (
                ref is not None
                and page is not None
                and page.state == PageState.READY
                and page.key == item.key
            ):
                refs.append(ref)
        with self._lock:
            done = self._blocks.setdefault(block.block_id, set())
            refs = [r for r in refs if r not in done]
            done.update(refs)
        if not refs:
            return
        self.local_pins.block(refs)
        for ref in refs:
            self.placement.block(ref)  # never an eviction candidate
        with self._lock:
            for ref in refs:
                self._central.add(ref)
                self._retire_queue[ref] = 0.0
        logger.info(
            "block %s (%s): %d pages blocked", block.block_id, block.reason, len(refs)
        )
        self._evict_wake.set()

    def pending_commits(self) -> int:
        with self._lock:
            return len(self._tickets)
