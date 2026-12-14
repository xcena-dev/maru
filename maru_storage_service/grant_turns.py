# SPDX-License-Identifier: Apache-2.0
"""Byte deficit round robin among live remote grant requests."""

import threading
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass(eq=False)
class Demand:
    group: str
    worker: str
    stride: int
    pages: int
    seq: int
    ready: Callable | None = None


@dataclass
class _Group:
    workers: OrderedDict = field(default_factory=OrderedDict)
    deficit: int = 0
    visiting: bool = False


class GrantTurns:
    """A selected sender consumes its turn on the next RESERVE."""

    def __init__(self, quantum):
        self.quantum = quantum
        self._lock = threading.Lock()
        self._groups = OrderedDict()
        self._active = None

    def request(self, group, worker, stride, pages, seq, notify):
        with self._lock:
            row = self._groups.setdefault(group, _Group())
            demand = row.workers.get(worker)
            if demand is None:
                demand = row.workers[worker] = Demand(group, worker, stride, pages, seq)
            demand.seq = seq
            demand.pages = pages
            demand.ready = notify
            wake = self._select()
            allowed = 0
            if self._active is demand:
                demand.ready = None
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
                    wake, demand.ready = demand.ready, None
                    return wake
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
                demand.ready = ready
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

    def resume(self, demand, notify):
        with self._lock:
            row = self._groups.get(demand.group)
            if row is None or row.workers.get(demand.worker) is not demand:
                return
            demand.ready = notify
            wake = self._select()
        if wake:
            wake()

    def cancel(self, group, worker=None, seq=0):
        with self._lock:
            row = self._groups.get(group)
            if row is None:
                return
            if seq and (worker not in row.workers or row.workers[worker].seq != seq):
                return
            active = self._active
            if active and active.group == group and worker in (None, active.worker):
                self._active = None
            if worker is not None:
                row.workers.pop(worker, None)
            if worker is None or not row.workers:
                del self._groups[group]
            wake = self._select()
        if wake:
            wake()
