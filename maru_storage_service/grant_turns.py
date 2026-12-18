# SPDX-License-Identifier: Apache-2.0
"""Byte deficit round robin among live remote grant requests."""

import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field

from maru_common.storage_types import MAX_BATCH, WriteDomain

logger = logging.getLogger(__name__)


@dataclass(eq=False)
class Demand:
    group: str
    worker: str
    stride: int
    pages: int
    seq: int
    notify: Callable
    domain: WriteDomain | None = None
    ready: bool = False


@dataclass
class _Group:
    workers: OrderedDict = field(default_factory=OrderedDict)
    deficit: int = 0
    visiting: bool = False


class GrantTurns:
    """A selected sender consumes its turn on the next RESERVE."""

    def __init__(self, quantum, *, clock=time.monotonic):
        self.quantum = quantum
        self._clock = clock
        self._notified_at = None
        self._lock = threading.Lock()
        self._groups = OrderedDict()
        self._active = None

    @classmethod
    def for_budget(cls, page_size, credit_bytes, *, clock=time.monotonic):
        stride = page_size or (1 << 20)
        pages = max(1, min(MAX_BATCH, credit_bytes // (2 * stride)))
        return cls(pages * stride, clock=clock)

    def request(self, group, worker, stride, pages, seq, notify, *, domain=None):
        with self._lock:
            row = self._groups.setdefault(group, _Group())
            demand = row.workers.get(worker)
            if demand is None:
                demand = row.workers[worker] = Demand(
                    group, worker, stride, pages, seq, notify
                )
            demand.domain = domain
            demand.seq = seq
            demand.pages = pages
            demand.notify = notify
            demand.ready = True
            wake = self._select()
            allowed = 0
            if self._active is demand:
                self._notified_at = None
                demand.ready = False
                allowed = self._allowance(row, demand)
                wake = None
        if wake:
            wake()
        return demand, allowed

    def _allowance(self, row, demand):
        if len(self._groups) == 1 and len(row.workers) == 1:
            return demand.pages
        return min(demand.pages, row.deficit // demand.stride)

    def _select(self):
        if self._active is not None:
            return None
        # Skip complete empty rounds for strides larger than the quantum.
        while self._groups:
            rounds = None
            for group, row in list(self._groups.items()):
                demand = next((d for d in row.workers.values() if d.ready), None)
                if demand is None:
                    continue
                if not row.visiting:
                    row.deficit += self.quantum
                    row.visiting = True
                if self._allowance(row, demand):
                    row.deficit = max(row.deficit, demand.stride)
                    self._active = demand
                    self._notified_at = self._clock()
                    demand.ready = False
                    return demand.notify
                row.visiting = False
                self._groups.move_to_end(group)
                missing = (demand.stride - row.deficit - 1) // self.quantum
                rounds = missing if rounds is None else min(rounds, missing)
            if rounds is None:
                break
            if rounds:
                for row in self._groups.values():
                    if any(d.ready for d in row.workers.values()):
                        row.deficit += rounds * self.quantum
        return None

    def finish(self, demand, issued, *, more=False, ready=None):
        """Charge issued bytes. A blocked remainder rejoins when it can run."""
        with self._lock:
            if self._active is not demand:
                return
            row = self._groups[demand.group]
            row.deficit = max(0, row.deficit - issued * demand.stride)
            self._active = None
            if more:
                demand.pages -= issued
                demand.ready = ready is not None
                if ready is not None:
                    demand.notify = ready
                row.workers.move_to_end(demand.worker)
            else:
                del row.workers[demand.worker]
            if not row.workers:
                del self._groups[demand.group]
            else:
                first = next((d for d in row.workers.values() if d.ready), None)
                if first is None or row.deficit < first.stride:
                    row.visiting = first is None and row.deficit >= demand.stride
                    self._groups.move_to_end(demand.group)
            wake = self._select()
        if wake:
            wake()

    def resume(self, demand, seq, notify):
        with self._lock:
            row = self._groups.get(demand.group)
            if (
                row is None
                or row.workers.get(demand.worker) is not demand
                or demand.seq != seq
            ):
                return
            demand.notify = notify
            demand.ready = True
            wake = self._select()
        if wake:
            wake()

    def _remove(self, demand):
        row = self._groups[demand.group]
        del row.workers[demand.worker]
        if not row.workers:
            del self._groups[demand.group]
        if self._active is demand:
            self._active = None
            self._notified_at = None

    def cancel(self, group, worker=None, *, seq=None, domain=None):
        waiters = []
        with self._lock:
            row = self._groups.get(group)
            if row is None:
                return waiters
            for demand in list(row.workers.values()):
                if (
                    worker in (None, demand.worker)
                    and seq in (None, demand.seq)
                    and domain in (None, demand.domain)
                ):
                    waiters.append(demand.notify)
                    self._remove(demand)
            wake = self._select()
        if wake:
            wake()
        return waiters

    def release_unclaimed(self, timeout_s):
        """Release only the scheduling turn after an unanswered GRANT_READY."""
        with self._lock:
            if (
                self._active is None
                or self._notified_at is None
                or self._clock() - self._notified_at < timeout_s
            ):
                return
            demand = self._active
            self._remove(demand)
            wake = self._select()
        logger.warning("unclaimed grant turn for %s/%s", demand.group, demand.worker)
        if wake:
            wake()

    def clear(self):
        with self._lock:
            self._groups.clear()
            self._active = None
            self._notified_at = None
