# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""PoolManager: the node's pools, credit budgets, generations and quarantine.

The pages of each pool are in its PageTable. A page gets a new generation each
time it leaves FREE. Worker requests that do not match the ledger are refused;
a wrong transition asked by the service is a bug (InvalidTransitionError).
"""

import collections
import logging
import math
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, replace

from maru_common.node_protocol import Budgets
from maru_common.storage_types import (
    GENERATION_COUNTER_MAX,
    MAX_BATCH,
    POOL_KINDS,
    Key,
    Location,
    PoolInfo,
    PoolUsage,
    generation_epoch_seq,
    make_generation,
)

from .page_table import (
    RECOVERY_TAG,
    InvalidTransitionError,
    Page,
    PageRef,
    PageState,
    PageTable,
    Transitions,
)

__all__ = [
    "RECOVERY_TAG",
    "InvalidTransitionError",
    "Page",
    "PageRef",
    "PageState",
    "PoolManager",
    "holder_tag",
]

logger = logging.getLogger(__name__)

# A holder short of credit by the node-total budget keeps its claim this long
# (it asks again meanwhile); a holder asked to return credit is asked again
# only after CREDIT_ASK_S
CREDIT_WAIT_S = 1.0
CREDIT_ASK_S = 0.5


def holder_tag(holder: str) -> str:
    """Quarantine tag of a worker's pages; never equal to RECOVERY_TAG."""
    return f"worker:{holder}"


@dataclass
class LocalHolder:
    stride: int
    requested: int
    target: int = 0
    notify: Callable[[int], None] | None = None
    waiting: bool = False


class GrantChanges:
    """One-shot subscriptions to the work named by a short remote grant."""

    def __init__(self):
        self._lock = threading.Lock()
        self.enabled = False
        self.version = 0
        self._versions = {}
        self._waiting = {}

    def advanced(self, key, version):
        with self._lock:
            return self._versions.get(key, 0) > version

    def watch(self, owner, key, version, notify):
        with self._lock:
            if self._versions.get(key, 0) <= version:
                self._waiting[owner] = (key, notify)
                return
        notify()

    def changed(self, *keys, error=None):
        if not self.enabled:
            return
        with self._lock:
            self.version += 1
            for key in keys:
                self._versions[key] = self.version
            ready = [owner for owner, (key, _) in self._waiting.items() if key in keys]
            callbacks = [self._waiting.pop(owner)[1] for owner in ready]
        for notify in callbacks:
            notify(error)

    def forget_domain(self, domain):
        with self._lock:
            for owner in list(self._waiting):
                if owner[3] == domain:
                    del self._waiting[owner]

    def cancel(self, origin, worker=None, seq=None):
        with self._lock:
            for owner in list(self._waiting):
                if (
                    owner[0] == origin
                    and worker in (None, owner[1])
                    and seq in (None, owner[2])
                ):
                    del self._waiting[owner]


class PoolManager:
    """The pools of this node and their PageTables. Thread safe."""

    def __init__(
        self, budgets: Budgets, page_size: int, *, ssd_write_timeout_s: float = 30.0
    ):
        self.budgets = budgets
        self.page_size = page_size
        self._lock = threading.RLock()
        self._tables: dict[str, PageTable] = {}
        # The tier (store name) of each pool
        self._tier: dict[str, str] = {}
        self._io_refs: collections.Counter[PageRef] = collections.Counter()
        self.ssd_persist_slots: int | None = None
        self._ssd_writes: dict[PageRef, float] = {}
        self._ssd_write_timeout_s = ssd_write_timeout_s
        # Pools that give credit; a quarantined or a disabled one does not
        self._creditable: set[str] = set()
        # Pools an earlier run may still write (see quarantine_pool)
        self._quarantined: set[str] = set()
        # The Catalog registration of each pool (0: not given)
        self._registrations: dict[str, int] = {}
        self.growth = None
        self.grant_changes = GrantChanges()
        self._local: dict[str, LocalHolder] = {}
        # Strides of attached workers without local credit (they may write)
        self._writers: dict[str, int] = {}
        self._epoch_seq: int | None = None
        self._counter = 0
        self._usage_order = []
        self._usage_offset = 0
        self._credit_stopped: str | None = None
        # Credited bytes per holder (worker incarnation)
        self._held: collections.Counter[str] = collections.Counter()
        # Holders below their fair share, short by the node-total budget:
        # bytes still owed and when they last asked
        self._waiting: dict[str, tuple[int, float, int]] = {}
        # When each holder was last asked to return credit
        self._asked: dict[str, float] = {}
        # How many times each transition ran, for tests and metrics
        self.transitions: Transitions = collections.Counter()
        # CREDITs answered short, and the bytes they lacked, by the limit
        # that bound them: space, worker_cap, node_cap, pending, stopped
        self.credit_short: collections.Counter[str] = collections.Counter()
        self.credit_short_bytes: collections.Counter[str] = collections.Counter()

    # ------------------------------------------------------------------ pools

    def add_pool(
        self,
        info: PoolInfo,
        *,
        creditable: bool = True,
        state: PageState = PageState.FREE,
        tier: str,
        registration: int = 0,
    ) -> None:
        """Add a pool under its store name, FREE or QUARANTINED."""
        if state not in (PageState.FREE, PageState.QUARANTINED):
            raise ValueError(f"a pool starts FREE or QUARANTINED, not {state}")
        if creditable and not POOL_KINDS[info.kind].gives_credit:
            raise ValueError(f"pool {info.pool_id}: an unmapped pool gives no credit")
        table = PageTable(info, state, self.transitions)
        with self._lock:
            if info.pool_id in self._tables:
                raise ValueError(f"pool {info.pool_id} added twice")
            self._tables[info.pool_id] = table
            self._usage_order.append(info.pool_id)
            self._tier[info.pool_id] = tier
            self._registrations[info.pool_id] = registration
            if creditable:
                self._creditable.add(info.pool_id)
                self.notify_room()

    def pool_info(self, pool_id: str) -> PoolInfo | None:
        with self._lock:
            table = self._tables.get(pool_id)
            return table.info if table else None

    def tier_of(self, pool_id: str) -> str | None:
        """The pool's tier; None for a pool this node does not have."""
        with self._lock:
            return self._tier.get(pool_id)

    def registration(self, pool_id: str) -> int | None:
        """The pool's registration; None for a pool this node does not have."""
        with self._lock:
            return self._registrations.get(pool_id)

    def creditable(self, pool_id: str) -> bool:
        with self._lock:
            return pool_id in self._creditable

    def disable_pool(self, pool_id: str) -> bool:
        """No more credit from a pool MaruServer no longer accepts (KEPT INVALID);
        whether it was enabled."""
        with self._lock:
            if pool_id not in self._creditable:
                return False
            self._creditable.discard(pool_id)
            return True

    def enable_pool(self, pool_id: str) -> None:
        """Enable credit from a mapped pool."""
        with self._lock:
            table = self._tables.get(pool_id)
            if table is not None and POOL_KINDS[table.info.kind].gives_credit:
                self._creditable.add(pool_id)
                self.notify_room()

    def quarantine_pool(self, pool_id: str) -> None:
        """An earlier run may still write the pool: no credit from it, and a
        page of it that would become FREE is QUARANTINED instead, until
        end_pool_quarantine. Its READY pages are read and retired as usual."""
        with self._lock:
            if pool_id not in self._tables:
                raise InvalidTransitionError(f"no pool {pool_id}")
            self._quarantined.add(pool_id)
            self._creditable.discard(pool_id)

    def pool_quarantined(self, pool_id: str) -> bool:
        with self._lock:
            return pool_id in self._quarantined

    def end_pool_quarantine(self, pool_id: str, creditable: bool) -> int:
        """No earlier run writes the pool any more: its quarantined pages are
        FREE (returns how many) and it gives credit if ``creditable``."""
        with self._lock:
            self._quarantined.discard(pool_id)
            freed = self.release_quarantine(RECOVERY_TAG, pool_id)
            if creditable:
                self.enable_pool(pool_id)
            return freed

    def pool_ids(self) -> list[str]:
        with self._lock:
            return list(self._tables)

    def reclaimable(self, tier: str, stride: int) -> bool:
        with self._lock:
            return self._reclaimable(tier, stride) is not None

    def take_back(
        self, tier: str, stride: int, retire: Callable[[str], None]
    ) -> str | None:
        """Disable a reclaimable pool and call ``retire(pool_id)`` under the
        lock, so no grant or local writer comes between; its id, or None."""
        with self._lock:
            pool_id = self._reclaimable(tier, stride)
            if pool_id is not None:
                self._creditable.discard(pool_id)
                retire(pool_id)
            return pool_id

    def donors(self, tier: str, stride: int, excluded: Set[str]) -> list[str]:
        """The pools close_donor may close to hand them to ``stride``."""
        with self._lock:
            return self._donors(tier, stride, excluded)

    def close_donor(
        self,
        tier: str,
        stride: int,
        excluded: Set[str],
        pick: Callable[[list[str]], str | None],
    ) -> tuple[str, int] | None:
        """Stop credit from the pool ``pick`` chooses among the donors to
        ``stride``, to hand it over. Chosen and closed under one lock, so no
        grant comes between. Its (pool_id, registration), or None."""
        with self._lock:
            pool_id = pick(self._donors(tier, stride, excluded))
            if pool_id is None:
                return None
            self._creditable.discard(pool_id)
            return pool_id, self._registrations[pool_id]

    def _donors(self, tier: str, stride: int, excluded: Set[str]) -> list[str]:
        """Caller holds the lock. Pools of ``tier`` of another page size,
        creditable, not quarantined or ``excluded``, with FREE and READY
        pages only."""
        return [
            pool_id
            for pool_id, table in self._tables.items()
            if self._tier[pool_id] == tier
            and table.page_size != stride
            and pool_id in self._creditable
            and pool_id not in self._quarantined
            and pool_id not in excluded
            and table.bytes[PageState.FREE] + table.bytes[PageState.READY]
            == table.info.capacity
        ]

    def reopen(self, pool_id: str, registration: int) -> int | None:
        """Credit again from a pool closed by close_donor, if it is still at
        ``registration`` and not quarantined; its page size, or None."""
        with self._lock:
            table = self._tables.get(pool_id)
            if (
                table is None
                or self._registrations[pool_id] != registration
                or pool_id in self._quarantined
            ):
                return None
            self._creditable.add(pool_id)
            self.notify_room()
            return table.page_size

    def remove_pool(self, pool_id: str) -> None:
        """Forget a disabled pool whose pages are all FREE."""
        with self._lock:
            table = self._tables[pool_id]
            if pool_id in self._creditable or table.free_count() != len(table.pages):
                raise InvalidTransitionError(f"pool {pool_id} is in use")
            del self._tables[pool_id]
            del self._tier[pool_id]
            del self._registrations[pool_id]
            self._usage_order.remove(pool_id)

    def _reclaimable(self, tier: str, stride: int) -> str | None:
        """Caller holds the lock. A pool of another stride with every page
        FREE, not quarantined, whose stride no attached local writer has."""
        used = {e.stride for e in self._local.values()} | set(self._writers.values())
        for pool_id, table in self._tables.items():
            if (
                self._tier[pool_id] == tier
                and table.page_size != stride
                and table.page_size not in used
                and pool_id in self._creditable
                and pool_id not in self._quarantined
                and table.free_count() == len(table.pages)
            ):
                return pool_id
        return None

    # ------------------------------------------------------------------ epoch

    def set_epoch_seq(self, epoch_seq: int) -> None:
        """The epoch_seq MaruServer gave in NODE_OPEN; credit starts with it."""
        make_generation(epoch_seq, 0)  # range check
        with self._lock:
            if self._epoch_seq is not None and self._epoch_seq != epoch_seq:
                raise InvalidTransitionError(
                    f"epoch_seq already {self._epoch_seq}; changing it is not supported"
                )
            self._epoch_seq = epoch_seq

    @property
    def epoch_seq(self) -> int | None:
        return self._epoch_seq

    def stop_credit(self, reason: str) -> None:
        """No new credit from now on (safe state, exhausted counter)."""
        with self._lock:
            if self._credit_stopped is None:
                self._credit_stopped = reason
                logger.warning("New credit stopped: %s", reason)

    @property
    def credit_stopped(self) -> str | None:
        return self._credit_stopped

    def _next_generation(self) -> int:
        """Caller holds the lock and checked the counter is not exhausted."""
        if self._epoch_seq is None:
            raise InvalidTransitionError("no page leaves FREE before the epoch_seq")
        generation = make_generation(self._epoch_seq, self._counter)
        self._counter += 1
        return generation

    # ----------------------------------------------------------------- credit

    def admit_local(self, holder, stride, requested):
        """Divide the node credit budget among attached writers in whole pages."""
        with self._lock:
            self._local[holder] = LocalHolder(
                stride, min(requested, self.budgets.credit_max_bytes)
            )
            self._share_local()
            return self._local[holder].target

    def subscribe_local(self, holder, target, notify):
        with self._lock:
            entry = self._local.get(holder)
            if entry is not None:
                entry.notify = notify
                if entry.target != target:
                    notify(entry.target)

    def _share_local(self, first=None):
        tier = self.growth.tier
        usable = (
            tier.tier.size
            - self._bytes(PageState.QUARANTINED)
            - self.budgets.transfer_reserve_bytes.get(tier.name, 0)
        )
        other_credit = sum(
            held for h, held in self._held.items() if h not in self._local
        )
        room = max(0, min(self.budgets.credit_total_max_bytes, usable) - other_credit)
        writers = sorted(self._local.values(), key=lambda entry: entry.requested)
        reserved = first.stride if first and first.stride <= room else 0
        room -= reserved
        for i, entry in enumerate(writers):
            base = reserved if entry is first else 0
            share = min(entry.requested - base, room // (len(writers) - i))
            target = base + share // entry.stride * entry.stride
            room -= target - base
            if entry.target != target:
                entry.target = target
                if entry.notify:
                    entry.waiting = False
                    entry.notify(target)

    def attach_writer(self, holder, stride):
        """A worker without local credit: its stride's pools stay assigned."""
        with self._lock:
            self._writers[holder] = stride

    def _forget_local(self, holder):
        left = self._writers.pop(holder, None) is not None
        if self._local.pop(holder, None) is not None:
            self._share_local()
            left = True
        if left:
            self.notify_room()  # its stride's idle pools may be taken back now

    def notify_room(self):
        with self._lock:
            for entry in self._local.values():
                if entry.waiting and entry.notify:
                    entry.waiting = False
                    entry.notify(entry.target)

    def grant_local(self, holder, want, real_need, tiers, mapped, failed, workers):
        """Check room, record a short grant and select donors under one lock."""
        with self._lock:
            entry = self._local[holder]
            if real_need and not entry.target and entry.requested >= entry.stride:
                self._share_local(first=entry)
            limit = min(want, entry.target)
            worker_room = max(0, self.budgets.credit_max_bytes - self._held[holder])
            credits, cause = self.grant(
                holder,
                limit,
                tiers,
                page_size=entry.stride,
                allowed=mapped,
                demand=not failed,
                local=True,
            )
            if not limit:
                cause = "node_cap"
            elif cause in ("ineligible", "unmapped") or failed and cause == "space":
                cause = (
                    "mapping"
                    if failed or self.grade_room(tiers[0], entry.stride)
                    else "space"
                )
            entry.waiting = cause is not None
            deficit = min(real_need, want, worker_room) - len(credits) * entry.stride
            asks = []
            if (
                entry.requested >= entry.stride
                and deficit > 0
                and cause in ("space", "preparing", "node_cap")
            ):
                for other, held in self._held.most_common():
                    donor = workers.get(other)
                    if other == holder or not donor or not donor.conn or not held:
                        continue
                    stride = donor.ident.page_size or self.page_size
                    if cause != "node_cap" and stride != entry.stride:
                        continue
                    amount = min(
                        held,
                        (deficit + stride - 1) // stride * stride,
                    )
                    asks.append((other, amount))
            return credits, cause, asks

    def credit(
        self,
        holder: str,
        want_bytes: int,
        tiers: str | Sequence[str] | None = None,
        *,
        unmapped_pools: Set[str] = frozenset(),
        page_size: int | None = None,
    ) -> list[Location]:
        """Grant FREE pages within all budgets, visiting ``tiers`` in order
        (all tiers when None). Fill creditable pools in registration order
        within each tier, keeping its transfer reserve. Empty when credit is
        stopped or commit-pending bytes reach their cap. A short grant counts
        its cause in ``credit_short``."""
        credits, _ = self.grant(
            holder,
            want_bytes,
            tiers,
            unmapped_pools=unmapped_pools,
            page_size=page_size,
        )
        return credits

    def grant(
        self,
        holder: str,
        want_bytes: int,
        tiers: str | Sequence[str] | None = None,
        *,
        unmapped_pools: Set[str] = frozenset(),
        page_size: int | None = None,
        allowed: Set[str] | Mapping[str, int] | None = None,
        demand: bool = False,
        local: bool = False,
        remote: bool = False,
        probe: bool = False,
    ) -> tuple[list[Location], str | None]:
        """Allocate pages and report the limiting resource under the same lock."""
        if want_bytes <= 0:
            return [], None
        ps = self.page_size if page_size is None else page_size
        if ps <= 0:
            raise ValueError("page_size must be positive")
        want = min(MAX_BATCH, (want_bytes + ps - 1) // ps)
        with self._lock:
            if self._credit_stopped is not None or self._epoch_seq is None:
                self._short("stopped", want * ps)
                return [], "stopped"
            if self.ssd_stalled():
                self._short("stalled", want * ps)
                return [], "stalled"
            if self._write_pending() >= self.budgets.commit_pending_max_bytes:
                self._short("pending", want * ps)
                return [], "pending"
            rooms, space, unheld, worker_room, node_room = self._rooms(
                holder, tiers, unmapped_pools, ps, allowed, remote=remote
            )
            held = self._held[holder]
            # What the node cap or others' credit on SSD persist slots
            # withholds is owed; writes in flight free their slots themselves
            uncapped = min(want, worker_room, unheld)
            granted = max(min(uncapped, node_room, space), 0)
            if probe and granted > 0:
                return [], None
            if not local and not remote:
                self._note_waiting(
                    holder, (uncapped - granted) * ps, held + granted * ps, ps
                )
            cause = None
            if granted < want:
                limits = {
                    "space": space,
                    "worker_cap": worker_room,
                    "node_cap": node_room,
                }
                cause = min(limits, key=limits.__getitem__)
                if not any(tables for tables, _ in rooms):
                    cause = "ineligible"
                elif cause == "space" and not space and unmapped_pools:
                    # Tier eviction cannot supply a specific mapped pool.
                    if any(
                        room for _, room in self._credit_tiers(tiers, frozenset(), ps)
                    ):
                        cause = "unmapped"
                if demand and self.growth and min(want, worker_room, node_room) > space:
                    goal = min(want, worker_room, node_room)
                    physical = sum(
                        room for _, room in self._credit_tiers(tiers, frozenset(), ps)
                    )
                    if physical < goal and self.growth.request(ps, goal - granted):
                        cause = "preparing"
                    elif physical > space and allowed is not None:
                        cause = "mapping"
                self._short(cause, (want - granted) * ps)
            if granted <= 0:
                return [], cause
            left = GENERATION_COUNTER_MAX - self._counter + 1
            if granted > left:
                cause = "stopped"
                self._short(cause, (granted - max(left, 0)) * ps)
                granted = left
                if granted <= 0:
                    self._credit_stopped = (
                        "the generation counter is exhausted; restart the "
                        "StorageService"
                    )
                    logger.error("New credit stopped: %s", self._credit_stopped)
                    return [], cause
            out: list[Location] = []
            for tables, room in rooms:
                target = min(granted, len(out) + room)
                for table in tables:
                    if len(out) == target:
                        break
                    for _ in range(min(table.free_count(), target - len(out))):
                        page = table.take(PageState.CREDITED, self._next_generation())
                        page.holder = holder
                        self._held[holder] += ps
                        out.append(table.location(page))
                if len(out) >= granted:
                    break
            return out, cause

    def available_pool(self, tiers, stride, excluded, installed=None):
        """A pool with room for ``stride`` outside ``excluded``, and not one
        whose current registration ``installed`` names (see _allowed)."""
        with self._lock:
            if installed is not None:
                excluded = set(excluded)
                excluded.update(p for p in installed if self._allowed(p, installed))
            for tables, room in self._credit_tiers(tiers, excluded, stride):
                if room:
                    return next(t.pool_id for t in tables if t.free_count())
        return None

    def grade_room(self, tier, stride):
        with self._lock:
            return sum(
                room for _, room in self._credit_tiers(tier, frozenset(), stride)
            )

    def budget_fits(self, holder: str, stride: int) -> bool:
        """Credit is on and one page of ``stride`` fits the pending, the
        holder's and the node's credit budgets."""
        with self._lock:
            return (
                self._credit_stopped is None
                and self._epoch_seq is not None
                and self._write_pending() < self.budgets.commit_pending_max_bytes
                and self.budgets.credit_max_bytes - self._held[holder] >= stride
                and self.budgets.credit_total_max_bytes
                - self._bytes(PageState.CREDITED)
                >= stride
            )

    def credit_room(self, holder: str, tiers: str | Sequence[str] | None = None) -> int:
        """The bytes credit() would give ``holder`` now, at most."""
        with self._lock:
            if self._credit_stopped is not None or self._epoch_seq is None:
                return 0
            if (
                self.ssd_stalled()
                or self._write_pending() >= self.budgets.commit_pending_max_bytes
            ):
                return 0
            _, space, _, worker_room, node_room = self._rooms(
                holder, tiers, frozenset(), self.page_size
            )
            return max(0, min(space, worker_room, node_room)) * self.page_size

    def _rooms(
        self,
        holder: str,
        tiers: str | Sequence[str] | None,
        unmapped_pools: Set[str],
        ps: int,
        allowed: Set[str] | Mapping[str, int] | None = None,
        *,
        remote: bool = False,
    ) -> tuple[list[tuple[list[PageTable], int]], int, int, int, int]:
        """Caller holds the lock. The credit tiers' rooms, and the pages
        ``holder`` may get by space, by space if others returned their
        credit, by its own cap and by the node cap."""
        rooms = self._credit_tiers(tiers, unmapped_pools, ps, allowed)
        unheld = self._credit_tiers(tiers, unmapped_pools, ps, allowed, holder=holder)
        now = time.monotonic()
        self._waiting = {
            h: w for h, w in self._waiting.items() if now - w[1] < CREDIT_WAIT_S
        }
        # Room owed to other waiting holders is not given away
        owed = (
            0 if remote else sum(w[0] for h, w in self._waiting.items() if h != holder)
        )
        worker_room = (self.budgets.credit_max_bytes - self._held[holder]) // ps
        node_room = (
            self.budgets.credit_total_max_bytes - self._bytes(PageState.CREDITED) - owed
        ) // ps
        return (
            rooms,
            sum(room for _, room in rooms),
            sum(room for _, room in unheld),
            worker_room,
            node_room,
        )

    def _credit_tiers(
        self,
        tiers: str | Sequence[str] | None,
        unmapped_pools: Set[str],
        ps: int,
        allowed: Set[str] | Mapping[str, int] | None = None,
        *,
        holder: str | None = None,
    ) -> list[tuple[list[PageTable], int]]:
        """Caller holds the lock. Per tier in credit order: its creditable
        pools and the pages it may give (FREE less its transfer reserve; on
        SSD also within the persist slots that writes in flight and credit
        leave, counting only ``holder``'s credit if given)."""
        if tiers is None:
            order = list(
                dict.fromkeys(
                    self._tier[p] for p in self._tables if p in self._creditable
                )
            )
        elif isinstance(tiers, str):
            order = [tiers]
        else:
            order = list(tiers)
        out = []
        for tier in order:
            tables = [
                t
                for p, t in self._tables.items()
                if p in self._creditable and self._tier[p] == tier
            ]
            if not tables:
                continue
            reserve = self.budgets.transfer_reserve_bytes.get(tier, 0)
            free = sum(t.bytes[PageState.FREE] for t in tables)
            room = max(0, (free - reserve) // ps)
            if tier == "ssd" and self.ssd_persist_slots is not None:
                if holder is None:
                    credited = sum(t.bytes[PageState.CREDITED] for t in tables) // ps
                else:  # SSD is the only credit tier
                    credited = self._held[holder] // ps
                room = min(
                    room,
                    max(0, self.ssd_persist_slots - credited - len(self._ssd_writes)),
                )
            tables = [
                t
                for t in tables
                if t.page_size == ps
                and t.pool_id not in unmapped_pools
                and (allowed is None or self._allowed(t.pool_id, allowed))
            ]
            room = min(room, sum(t.free_count() for t in tables))
            out.append((tables, room))
        return out

    def _allowed(self, pool_id: str, allowed: Set[str] | Mapping[str, int]) -> bool:
        """Caller holds the lock. ``allowed`` names pools, or maps each to the
        registration a worker installed: only the pool's current one counts."""
        if isinstance(allowed, Mapping):
            return allowed.get(pool_id) == self._registrations.get(pool_id)
        return pool_id in allowed

    def settling_for(self, stride, excluded):
        with self._lock:
            return any(
                t.page_size == stride
                and p in self._creditable
                and p not in excluded
                and (t.bytes[PageState.PENDING] or t.bytes[PageState.RETIRING])
                for p, t in self._tables.items()
            )

    def write_pending_bytes(self) -> int:
        """Bytes waiting for a COMMIT result."""
        with self._lock:
            return self._write_pending()

    def _write_pending(self) -> int:
        """Caller holds the lock."""
        return self._bytes(PageState.PENDING) + self._bytes(PageState.TRANSFER)

    def ssd_stalled(self) -> bool:
        """Caller holds io_lock."""
        if not self._ssd_writes:
            return False
        oldest = next(iter(self._ssd_writes.values()))
        return time.monotonic() - oldest >= self._ssd_write_timeout_s

    def _short(self, cause: str, nbytes: int) -> None:
        """Caller holds the lock."""
        self.credit_short[cause] += 1
        self.credit_short_bytes[cause] += nbytes

    def _fair_share(self, holder: str, ps: int) -> int:
        """The node-total budget split among holders and waiting holders."""
        holders = {h for h, b in self._held.items() if b > 0}
        holders.update(self._waiting, (holder,))
        return max(ps, self.budgets.credit_total_max_bytes // len(holders) // ps * ps)

    def _note_waiting(self, holder: str, short: int, held: int, ps: int) -> None:
        """Caller holds the lock. ``holder``, holding ``held`` bytes, got
        ``short`` bytes less than it asked for (beyond its own limits)."""
        owed = min(short, self._fair_share(holder, ps) - held)
        if owed > 0:
            self._waiting[holder] = (owed, time.monotonic(), ps)
        else:
            self._waiting.pop(holder, None)

    def credit_asks(self, holder: str) -> list[tuple[str, int]]:
        """Holders above their fair share to ask for credit back while
        ``holder`` waits, largest first; each is asked once per CREDIT_ASK_S.
        Credit only comes back by their CREDIT_RETURN."""
        with self._lock:
            waiting = self._waiting.get(holder)
            if waiting is None:
                return []
            need = waiting[0]
            ps = waiting[2]
            fair = self._fair_share(holder, ps)
            now = time.monotonic()
            asks = []
            for other, held in self._held.most_common():
                if need <= 0 or held <= fair:
                    break
                if other == holder:
                    continue
                ask = min(held - fair, math.ceil(need / ps) * ps)
                need -= ask
                if now - self._asked.get(other, -CREDIT_ASK_S) >= CREDIT_ASK_S:
                    self._asked[other] = now
                    asks.append((other, ask))
            return asks

    def held_bytes(self, holder: str) -> int:
        with self._lock:
            return self._held[holder]

    def forget_holder(self, holder: str) -> bool:
        """Drop a holder's records; False (nothing dropped) while it holds credit."""
        with self._lock:
            if self._held[holder]:
                return False
            del self._held[holder]
            self._waiting.pop(holder, None)
            self._asked.pop(holder, None)
            self._forget_local(holder)
            return True

    # ------------------------------------------------- worker-named transitions

    def check_credit(
        self, holder: str, credit: Location, *, returning: bool = False
    ) -> tuple[Page | None, str]:
        """The page ``credit`` names if ``holder`` holds it, else the reason.
        Credit of a disabled pool can still come back (``returning``), not be
        written."""
        table = self._tables.get(credit.pool_id)
        if table is None or (credit.pool_id not in self._creditable and not returning):
            return None, f"pool {credit.pool_id!r} is not a pool of this node"
        if generation_epoch_seq(credit.generation) != self._epoch_seq:
            return None, "the credit comes from another StorageService run"
        if credit.kind != table.info.kind:
            return None, f"kind {credit.kind} is not the pool's {table.info.kind}"
        page = table.at(credit.offset)
        if page is None:
            return None, f"offset {credit.offset} is not a page of the pool"
        if credit.length != table.page_size:
            return None, f"length {credit.length} is not the page size"
        if page.generation != credit.generation:
            return None, "the page is at another generation"
        if page.allocation_id != credit.allocation_id:
            return None, "the allocation id does not match"
        if page.state != PageState.CREDITED:
            return None, f"the page is {page.state}, not credited"
        if page.holder != holder:
            return None, "the page is credited to another worker"
        return page, ""

    def write_done(
        self, holder: str, credit: Location, key: Key, logical_bytes: int
    ) -> tuple[PageRef | None, Location | None, str]:
        """CREDITED -> PENDING; the location to commit has length=logical_bytes."""
        with self._lock:
            page, reason = self.check_credit(holder, credit)
            if page is None:
                return None, None, reason
            if POOL_KINDS[credit.kind].service_io:
                return None, None, "SSD writes require service I/O"
            if not 0 < logical_bytes <= credit.length:
                return (
                    None,
                    None,
                    (f"logical_bytes {logical_bytes} is not within 1..{credit.length}"),
                )
            table = self._tables[credit.pool_id]
            table.move(page, PageState.CREDITED, PageState.PENDING)
            self._held[holder] -= table.page_size
            page.holder = None
            page.key = key
            page.location = replace(credit, length=logical_bytes)
            self.grant_changes.changed(
                "credit", ("credit", holder), ("space", table.page_size)
            )
            self.notify_room()
            return table.ref(page), page.location, ""

    def abort(self, holder: str, credit: Location) -> tuple[bool, str]:
        """CREDITED -> FREE: the worker drained its GPU work on the page."""
        with self._lock:
            page, reason = self.check_credit(holder, credit, returning=True)
            if page is None:
                return False, reason
            self._free_credited(page, credit.pool_id, holder)
            return True, ""

    def credit_return(self, holder: str, credit: Location) -> tuple[bool, str]:
        """CREDITED -> FREE. CREDIT_RETURN has no op, so a credit already back is
        OK again (no change)."""
        with self._lock:
            page, reason = self.check_credit(holder, credit, returning=True)
            if page is not None:
                self._free_credited(page, credit.pool_id, holder)
                return True, ""
            table = self._tables.get(credit.pool_id)
            if (
                table is not None
                and generation_epoch_seq(credit.generation) == self._epoch_seq
            ):
                current = table.at(credit.offset)
                if current is not None and (
                    (
                        current.generation == credit.generation
                        and current.allocation_id == credit.allocation_id
                        and current.state == PageState.FREE
                    )
                    or current.generation > credit.generation
                ):
                    return True, "already returned"
            return False, reason

    def _free_credited(self, page: Page, pool_id: str, holder: str) -> None:
        table = self._tables[pool_id]
        table.free(page, PageState.CREDITED)
        self._held[holder] -= table.page_size
        self.grant_changes.changed(
            "credit", ("credit", holder), ("space", table.page_size)
        )
        self.notify_room()

    # ------------------------------------------------ service-side transitions

    @property
    def io_lock(self):
        """Serialize SSD admission, staging retirement and slot transitions."""
        return self._lock

    @property
    def io_ref_count(self) -> int:
        with self._lock:
            return self._io_refs.total()

    def check_ssd_slot(
        self, holder: str, location: Location, key: Key, write: bool
    ) -> PageRef | None:
        """Caller holds io_lock through acquisition of the whole batch."""
        table = self._tables.get(location.pool_id)
        if table is None or not POOL_KINDS[table.info.kind].service_io:
            return None
        if write:
            page, _ = self.check_credit(holder, location)
        else:
            page = table.at(location.offset)
            if (
                page is None
                or page.state != PageState.READY
                or page.key != key
                or page.location != location
            ):
                return None
        return None if page is None else table.ref(page)

    def acquire_io(
        self, ref: PageRef, write_location: Location | None, key: Key
    ) -> None:
        """Acquire a validated slot under io_lock."""
        if write_location is not None:
            table, page = self._page(ref, PageState.CREDITED)
            table.move(page, PageState.CREDITED, PageState.TRANSFER)
            self._held[page.holder] -= table.page_size
            self.grant_changes.changed("credit", ("credit", page.holder))
            page.holder = None
            self._ssd_writes[ref] = time.monotonic()
            page.location = write_location
            page.key = key
        self._io_refs[ref] += 1

    def finish_io(self, ref: PageRef, *, write: bool, success: bool) -> None:
        with self._lock:
            if not self._io_refs[ref]:
                raise InvalidTransitionError(f"no I/O ref for {ref}")
            if write:
                table, page = self._page(ref, PageState.TRANSFER)
                del self._ssd_writes[ref]
                if success:
                    table.move(page, PageState.TRANSFER, PageState.PENDING)
                else:
                    self._to_free(table, page, PageState.TRANSFER)
                    self.grant_changes.changed("pending")
            self._io_refs[ref] -= 1
            if not self._io_refs[ref]:
                del self._io_refs[ref]

    def commit_added(self, ref: PageRef) -> Location:
        """PENDING -> READY: MaruServer added the location."""
        with self._lock:
            table, page = self._page(ref, PageState.PENDING)
            if page.location is None:
                raise InvalidTransitionError(f"PENDING page {ref} has no location")
            table.move(page, PageState.PENDING, PageState.READY)
            self.notify_room()
            return page.location

    def commit_freed(self, ref: PageRef) -> None:
        """PENDING -> FREE: DUPLICATE or REJECTED."""
        with self._lock:
            table, page = self._page(ref, PageState.PENDING)
            self._to_free(table, page, PageState.PENDING)

    def retired(self, ref: PageRef) -> None:
        """READY -> RETIRING: MaruServer removed the location (RETIRED)."""
        with self._lock:
            table, page = self._page(ref, PageState.READY)
            table.move(page, PageState.READY, PageState.RETIRING)

    def reclaim(self, ref: PageRef) -> bool:
        """RETIRING -> FREE after local readers release the page."""
        with self._lock:
            table, page = self._page(ref, PageState.RETIRING)
            if self._io_refs[ref]:
                return False
            self._to_free(table, page, PageState.RETIRING)
            return True

    def reconcile(self, ref: PageRef, key: Key, location: Location) -> PageRef:
        """READY page takes the Catalog's occupant (KEPT MOVED): its key,
        allocation and generation. Returns the page at its new generation."""
        with self._lock:
            table, page = self._page(ref, PageState.READY)
            if (
                location.pool_id != ref.pool_id
                or location.offset != page.index * table.page_size
                or not 0 < location.length <= table.page_size
                or location.kind != table.info.kind
            ):
                raise InvalidTransitionError(f"{location} is not page {page.index}")
            if self._io_refs[ref]:
                raise InvalidTransitionError(f"SSD I/O still holds {ref}")
            other = table.index_of(location.allocation_id)
            if other is not None and other != page.index:
                raise InvalidTransitionError(
                    f"allocation {location.allocation_id} is page {other} already"
                )
            table.bind(page, location.allocation_id, location.generation)
            page.key = key
            page.location = location
            return table.ref(page)

    def quarantine_holder(self, holder: str, tag: str | None = None) -> list[PageRef]:
        """CREDITED -> QUARANTINED for an ended holder, under ``tag``
        (holder_tag by default)."""
        tag = holder_tag(holder) if tag is None else tag
        with self._lock:
            out = []
            for table in self._tables.values():
                for page in table.pages:
                    if page.state == PageState.CREDITED and page.holder == holder:
                        if POOL_KINDS[table.info.kind].service_io:
                            self._free_credited(page, table.pool_id, holder)
                            continue
                        table.quarantine(page, PageState.CREDITED, tag)
                        self._held[holder] -= table.page_size
                        out.append(table.ref(page))
            if self._held[holder] == 0:
                del self._held[holder]
            self._waiting.pop(holder, None)
            self._asked.pop(holder, None)
            self._forget_local(holder)
            return out

    def quarantine_credit(
        self, holder: str, credit: Location, tag: str
    ) -> PageRef | None:
        """CREDITED -> QUARANTINED under ``tag`` for the one page ``holder``
        holds at ``credit``; None if it holds none there."""
        with self._lock:
            page, _ = self.check_credit(holder, credit, returning=True)
            if page is None:
                return None
            table = self._tables[credit.pool_id]
            table.quarantine(page, PageState.CREDITED, tag)
            self._held[holder] -= table.page_size
            return table.ref(page)

    def release_quarantine(self, tag: str, pool_id: str | None = None) -> int:
        """QUARANTINED -> FREE for pages waiting on ``tag``; returns the count."""
        with self._lock:
            freed = 0
            for table in self._tables.values():
                if pool_id is not None and table.pool_id != pool_id:
                    continue
                for page in table.pages:
                    if page.state == PageState.QUARANTINED and page.tag == tag:
                        self._to_free(table, page, PageState.QUARANTINED)
                        freed += 1
            return freed

    def recovered(
        self, pool_id: str, items: Iterable[tuple[Key, Location]]
    ) -> list[PageRef]:
        """QUARANTINED -> READY for pages NODE_RECOVER_LIST lists."""
        with self._lock:
            table = self._tables.get(pool_id)
            if table is None:
                raise InvalidTransitionError(f"no pool {pool_id}")
            out = []
            for key, location in items:
                page = table.at(location.offset)
                if location.pool_id != pool_id or page is None:
                    raise InvalidTransitionError(
                        f"{location} is not a page of {pool_id}"
                    )
                if page.state != PageState.QUARANTINED or page.tag != RECOVERY_TAG:
                    raise InvalidTransitionError(f"page {page.index} listed twice")
                table.move(page, PageState.QUARANTINED, PageState.READY)
                page.tag = None
                page.key = key
                page.location = location
                table.bind(page, location.allocation_id, location.generation)
                out.append(table.ref(page))
            return out

    def ready_pages(self) -> list[tuple[PageRef, Key, Location]]:
        """Every READY page with its key and location."""
        with self._lock:
            out = []
            for table in self._tables.values():
                for page in table.pages:
                    if (
                        page.state == PageState.READY
                        and page.key is not None
                        and page.location is not None
                    ):
                        out.append((table.ref(page), page.key, page.location))
            return out

    # ---------------------------------------------------------------- queries

    def page(self, ref: PageRef) -> Page | None:
        """A copy of the page if it is still at ``ref``'s generation."""
        with self._lock:
            table = self._tables.get(ref.pool_id)
            if table is None or not 0 <= ref.index < len(table.pages):
                return None
            page = table.pages[ref.index]
            if page.generation != ref.generation:
                return None
            return replace(page)

    def find(self, location: Location) -> PageRef | None:
        """The non-FREE page at exactly this location."""
        with self._lock:
            table = self._tables.get(location.pool_id)
            return table.find(location) if table else None

    def find_allocation(
        self, pool_id: str, allocation_id: str, generation: int
    ) -> PageRef | None:
        """The page holding this allocation at this generation, if any."""
        with self._lock:
            table = self._tables.get(pool_id)
            return table.find_allocation(allocation_id, generation) if table else None

    def find_ready(self, reads: Iterable[tuple[str, int, int]]) -> list[PageRef]:
        """The READY pages at these (pool_id, offset, generation), in order;
        others are skipped. The lock is taken per page, never for long."""
        out = []
        for pool_id, offset, generation in reads:
            with self._lock:
                table = self._tables.get(pool_id)
                page = table.at(offset) if table is not None else None
                if (
                    page is None
                    or page.generation != generation
                    or page.state != PageState.READY
                ):
                    continue
            out.append(PageRef(pool_id, page.index, generation))
        return out

    def page_states(self, pool_id: str) -> dict[PageState, int]:
        """The pool's page count by state, for states it has; empty for a
        pool this node does not have."""
        with self._lock:
            table = self._tables.get(pool_id)
            if table is None:
                return {}
            return {s: n // table.page_size for s, n in table.bytes.items() if n}

    def pages_in(self, pool_id: str, state: PageState) -> list[PageRef]:
        with self._lock:
            return self._tables[pool_id].pages_in(state)

    def bytes_in(self, state: PageState, pool_id: str | None = None) -> int:
        with self._lock:
            if pool_id is not None:
                return self._tables[pool_id].bytes[state]
            return self._bytes(state)

    def usage(self, *, page: bool = False) -> list[PoolUsage]:
        with self._lock:
            ids = self._usage_order
            if page:
                ids = ids[self._usage_offset : self._usage_offset + MAX_BATCH]
                self._usage_offset += len(ids)
                if self._usage_offset >= len(self._usage_order):
                    self._usage_offset = 0
            return [
                PoolUsage(
                    pool_id=table.pool_id,
                    capacity=table.info.capacity,
                    free=table.bytes[PageState.FREE],
                    credited=table.bytes[PageState.CREDITED],
                    transfer=table.bytes[PageState.TRANSFER],
                    pending=table.bytes[PageState.PENDING],
                    ready=table.bytes[PageState.READY],
                    retiring=table.bytes[PageState.RETIRING],
                    quarantined=table.bytes[PageState.QUARANTINED],
                )
                for pool_id in ids
                for table in (self._tables[pool_id],)
            ]

    def check(self) -> None:
        """Assert the invariants of every pool and the credit per holder."""
        with self._lock:
            held: collections.Counter[str] = collections.Counter()
            for table in self._tables.values():
                held += table.check()
            assert +held == +self._held, (held, self._held)

    # ---------------------------------------------------------------- helpers

    def _bytes(self, state: PageState) -> int:
        return sum(table.bytes[state] for table in self._tables.values())

    def _page(self, ref: PageRef, state: PageState) -> tuple[PageTable, Page]:
        table = self._tables.get(ref.pool_id)
        if table is None:
            raise InvalidTransitionError(f"no page {ref}")
        return table, table.get(ref, state)

    def _to_free(self, table: PageTable, page: Page, src: PageState) -> None:
        """``src`` -> FREE, or QUARANTINED while its pool is quarantined."""
        if table.pool_id in self._quarantined:
            if src == PageState.QUARANTINED:
                page.tag = RECOVERY_TAG
            else:
                table.quarantine(page, src, RECOVERY_TAG)
        else:
            table.free(page, src)
            self.grant_changes.changed(("space", table.page_size))
        if src == PageState.PENDING:
            self.grant_changes.changed("pending")
        self.notify_room()
