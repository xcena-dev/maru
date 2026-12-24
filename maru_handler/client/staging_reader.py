# SPDX-License-Identifier: Apache-2.0
"""Staging page ownership from read reservation through the last consumer."""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import Counter, deque
from collections.abc import Callable
from concurrent.futures import wait
from dataclasses import dataclass, field
from functools import partial
from itertools import batched

from maru_common.storage_types import ItemOutcome, Location, StorageLocation
from maru_handler.storage.cpu import CpuReadLease
from maru_handler.storage.lease import RELEASED_VIEW

logger = logging.getLogger(__name__)
_GATE_WAIT_S = 0.002


def acquire_gate(lock, deadline=None, *, wait=True):
    if not wait:
        return lock.acquire(False)
    timeout = _GATE_WAIT_S
    if deadline is not None:
        timeout = min(timeout, max(0, deadline - time.monotonic()))
    return lock.acquire(timeout=timeout)


@dataclass(eq=False)
class ReadRequest:
    owner: StagingReader
    outcome: ItemOutcome
    generation: int
    unpin: Callable[[list[str]], None]
    deadline: float
    offthread: bool = True
    pin_released: bool = False
    flight: Flight | None = None
    reason: str = ""
    decided: bool = False
    _decision: dict[str, str] = field(default_factory=dict, repr=False)
    ready: threading.Event = field(default_factory=threading.Event)

    def done(self) -> bool:
        return self.ready.is_set() or time.monotonic() >= self.deadline

    def result(self) -> RemoteRead | None:
        while not self.owner.stopped.is_set() and not self.ready.is_set():
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                break
            self.ready.wait(None if math.isinf(remaining) else remaining)
        return self.owner.finish(self)

    def cancel(self) -> None:
        self.reason = "cancelled"
        self.ready.set()


@dataclass(eq=False)
class Flight:
    location: Location
    registration: int
    peer: object
    generation: int
    slot: int
    current: Callable[[], bool] = lambda: True
    session: str = ""
    key: object = None
    pending: object = None
    state: str = "reserved"
    waiters: list[ReadRequest] = field(default_factory=list)
    consumers: set[RemoteRead] = field(default_factory=set)

    @staticmethod
    def join_key(location, registration, peer, generation, session):
        return (location, registration, id(peer), generation, session)


@dataclass(eq=False)
class RemoteRead(CpuReadLease):
    owner: StagingReader = None
    flight: Flight = None

    def release(self) -> None:
        self.owner.release(self)


class StagingReader:
    def _init_reader(self, config, staging):
        self.config = config
        self.staging = staging
        self.gate = threading.Lock()
        self._slot_available = threading.Condition()
        self.generation = 0
        self.closed = False
        self.stopped = threading.Event()
        self.stats = Counter()
        self._free = deque(range(staging.count))
        self._flights = set()
        self._joining = {}
        self._releases = deque()
        self._pin_waiters = deque()
        self._pin_lock = threading.Lock()
        self._pins_ended = False
        self._writing = set()
        self._wake = threading.Event()

    def _joined(self, flight, request):
        pass

    def _post_group(self, flight):
        return id(flight.peer)

    def _item_pending(self, pending, flight):
        return pending

    def _ended(self, flight):
        return flight.pending.finished and flight.pending.completed

    def _finish_gate(self, request):
        return self._acquire_gate(request.deadline)

    def _drop_read_view(self, read):
        read.view = RELEASED_VIEW

    @property
    def slot_count(self):
        return self.staging.count

    def _acquire_gate(self, deadline=None, *, offthread=True):
        return acquire_gate(self.gate, deadline)

    def capacity(self, *, offthread=False):
        if not self._acquire_gate(offthread=offthread):
            return 0
        try:
            if self.stopped.is_set() or self.closed:
                return 0
            if sum(f.state == "kept" for f in self._flights) >= self.kept_limit:
                return 0
            return len(self._free)
        finally:
            self.gate.release()

    def snapshot(self):
        if not self.gate.acquire(False):
            return {"slots": self.slot_count, "busy": True}
        try:
            if not self._slot_available.acquire(False):
                return {"slots": self.slot_count, "busy": True}
            try:
                free_slots, write_slots = len(self._free), len(self._writing)
            finally:
                self._slot_available.release()
            kept = sum(f.state == "kept" for f in self._flights)
            return {
                "slots": self.slot_count,
                "free_slots": free_slots,
                "kept_slots": kept,
                "kept_bytes": kept * self.staging.slot_bytes,
                "consumers": sum(len(f.consumers) for f in self._flights),
                "write_slots": write_slots,
            }
        finally:
            self.gate.release()

    def capture(self, *, offthread=False):
        if self.stopped.is_set() or not self._acquire_gate(offthread=offthread):
            return None
        try:
            return None if self.closed or self.stopped.is_set() else self.generation
        finally:
            self.gate.release()

    def advance(self):
        """Invalidate reads before a lifecycle operation drops their pins."""
        with self.gate:
            self._advance()

    def invalidate_reads(self):
        if self.gate.acquire(False):
            try:
                for flight in self._flights:
                    if not self._valid(flight):
                        for request in flight.waiters:
                            request._decision.setdefault("reason", "generation")
                            request.ready.set()
            finally:
                self.gate.release()
        self._wake.set()

    def _advance(self):
        self.generation += 1
        for flight in self._flights:
            for request in flight.waiters:
                request.reason = "generation"
                request.ready.set()
        self._wake.set()

    def _reservation_deadline(self):
        return time.monotonic() + self.config.rdma_timeout_s

    def start(
        self,
        outcome,
        generation,
        unpin,
        *,
        deadline=None,
        current=lambda: True,
        batch=None,
        key=None,
        session="",
        offthread=True,
        out=None,
    ):
        own = [] if batch is None else batch
        (request,) = self.start_many(
            [(outcome, generation, current, key)],
            unpin,
            deadline=deadline,
            batch=own,
            session=session,
            offthread=offthread,
            out=out,
        )
        if batch is None and own:
            self.post_reads(own)
        return request

    def start_many(
        self,
        items,
        unpin,
        *,
        deadline=None,
        batch,
        session="",
        offthread=True,
        out=None,
    ):
        """Reserve reads for ``items`` ``(outcome, generation, current, key)``
        under one gate hold; new flights join ``batch`` for ``post_reads``. The
        requests go to ``out`` before any is reserved, so a caller that sees
        an exception can still finish each one."""
        if deadline is None:
            deadline = self._reservation_deadline()
        requests = [
            ReadRequest(self, o, g, unpin, deadline, offthread) for o, g, _, _ in items
        ]
        if out is not None:
            out.extend(requests)
        if self.stopped.is_set() or not self._acquire_gate(
            deadline, offthread=offthread
        ):
            reason = "generation" if self.stopped.is_set() else "gate_busy"
            for request in requests:
                request.reason = reason
                request.ready.set()
            return requests
        log_kept_limit = False
        try:
            # A batch adds only reserved flights, so the kept count holds.
            kept = sum(f.state == "kept" for f in self._flights)
            for request, (_, _, current, key) in zip(requests, items, strict=True):
                if self._reserve(request, current, key, session, batch, kept):
                    log_kept_limit = True
        finally:
            self.gate.release()
            if log_kept_limit:
                logger.error("staging kept slot limit reached")
        return requests

    def _reserve(self, request, current, key, session, batch, kept):
        """Join or reserve the read under the gate. True on the first kept-limit stop."""
        outcome, generation = request.outcome, request.generation
        loc = outcome.location
        peer, reason = self._read_peer(outcome, generation, current)
        if reason:
            request.reason = reason
            request.ready.set()
            return False
        join_key = Flight.join_key(
            loc, outcome.pool_registration, peer, generation, session
        )
        flight = self._joining.get(join_key) if request.offthread else None
        if (
            flight is not None
            and flight.state == "reading"
            and not flight.pending.completed
            and not flight.pending.finished
        ):
            if request.deadline == math.inf:
                request.deadline = flight.waiters[0].deadline
            request.flight = flight
            flight.waiters.append(request)
            self._joined(flight, request)
            return False
        if kept >= self.kept_limit:
            request.reason = "kept_limit"
            self.stats[request.reason] += 1
            request.ready.set()
            return self.stats[request.reason] == 1
        with self._slot_available:
            if not self._free:
                request.reason = "no_slot"
                self.stats[request.reason] += 1
                request.ready.set()
                return False
            slot = self._free.popleft()
        flight = Flight(
            loc,
            outcome.pool_registration,
            peer,
            generation,
            slot,
            current,
            session,
            key,
        )
        request.flight = flight
        flight.waiters.append(request)
        self._flights.add(flight)
        self._joining[join_key] = flight
        # Ownership is visible before the transport can post.
        batch.append(flight)
        return False

    def post_reads(self, batch, *, offthread=True):
        """Post reserved reads by peer, with ownership and checks under the gate."""
        if not batch:
            return
        deadline = min(r.deadline for flight in batch for r in flight.waiters)
        if not self._acquire_gate(deadline, offthread=offthread):
            for flight in batch:
                for request in flight.waiters:
                    request.reason = "gate_busy"
                    request.ready.set()
            return
        try:
            by_peer = {}
            for flight in batch:
                by_peer.setdefault(self._post_group(flight), []).append(flight)
            for flights in by_peer.values():
                self._post_reads(flights)
        finally:
            self.gate.release()
        self._wake.set()

    @staticmethod
    def post_frames(batch, limit, post, offthread, conn):
        if len(batch) <= limit:
            post(batch)
            return
        frames = batched(batch, limit)
        posted = 0

        def post_frames(_=None):
            nonlocal posted
            for frame in frames:
                posted += len(frame)
                post(frame)
                if frame[-1] is batch[-1]:
                    return
                # Only the preceding frame of this lookup can delay the next.
                flight = next((f for f in frame if f.pending), None)
                if flight is None or (conn is not None and conn.closed):
                    continue
                sent = flight.pending.answer
                if sent.done():
                    continue
                deadline = sent.deadline
                if offthread:
                    # Unsent frames can wait only for this outstanding answer.
                    for later in batch[posted:]:
                        for request in later.waiters:
                            request.deadline = deadline
                    sent.add_done_callback(post_frames)
                    return
                if not wait([sent], timeout=max(0, deadline - time.monotonic())).done:
                    for later in batch[posted:]:
                        for request in later.waiters:
                            request.reason = "timeout"
                            request.ready.set()
                    return

        post_frames()

    def _post_reads(self, flights):
        valid = []
        for flight in flights:
            if flight.state != "reserved" or flight not in self._flights:
                continue
            current = self._valid(flight)
            waiting = []
            now = time.monotonic()
            for request in flight.waiters:
                if not current:
                    request.reason = "generation"
                elif not request.reason and now >= request.deadline:
                    request.reason = "timeout"
                if request.reason or request.decided:
                    request.flight = None
                    request.ready.set()
                else:
                    waiting.append(request)
            flight.waiters = waiting
            if waiting:
                valid.append(flight)
            else:
                flight.state = "done"
                self._reclaim(flight)
        if not valid:
            return
        pending = None
        state, reason = "done", "transport_busy"
        try:
            pending = self._submit_reads(valid)
            if pending is not None:
                state, reason = "reading", ""
        except BaseException as exc:
            pending = getattr(exc, "pending_transfer", None)
            state, reason = "kept" if pending is not None else "done", "io_error"
            if not isinstance(exc, Exception):
                raise
        finally:
            for flight in valid:
                flight.pending, flight.state = (
                    self._item_pending(pending, flight),
                    state,
                )
                for request in flight.waiters:
                    if not self._valid(flight):
                        request.reason = "generation"
                    elif reason:
                        request.reason = reason
                    if request.reason:
                        request.ready.set()

    def _advance_reads(self):
        active = False
        unpins = []
        for flight in list(self._flights):
            if flight.consumers:
                continue
            pending = flight.pending
            if pending is not None and pending.finished:
                flight.state = "done" if self._ended(flight) else "kept"
            if flight.state != "reading":
                self._remove_join(flight)
            for request in flight.waiters:
                if request.decided:
                    continue
                if not self._valid(flight):
                    request.reason = "generation"
                elif not request.reason and time.monotonic() >= request.deadline:
                    request.reason = "timeout"
                elif flight.state == "kept":
                    request.reason = "io_error"
                if request.reason or flight.state == "done":
                    request.ready.set()
            self._reclaim(flight)
            active = active or (pending is not None and not pending.finished)
        for _ in range(len(self._pin_waiters)):
            request = self._pin_waiters.popleft()
            flight = request.flight
            if flight is None or flight.pending is None or self._ended(flight):
                unpins.append(request)
            else:
                self._pin_waiters.append(request)
        return active, unpins

    def progress(self):
        if self.stopped.is_set() or not (
            self._flights or self._releases or self._pin_waiters
        ):
            return False
        if not self.gate.acquire(False):
            return True
        try:
            for _ in range(len(self._releases)):
                self._releases.popleft()()
            active, unpins = self._advance_reads()
        finally:
            self.gate.release()
        for request in unpins:
            self.release_pin(request)
        return active

    def _remove_join(self, flight):
        key = Flight.join_key(
            flight.location,
            flight.registration,
            flight.peer,
            flight.generation,
            flight.session,
        )
        if self._joining.get(key) is flight:
            self._joining.pop(key)

    def _reclaim(self, flight):
        if (
            flight not in self._flights
            or self.stopped.is_set()
            or flight.consumers
            or any(not r.decided for r in flight.waiters)
        ):
            return
        self._remove_join(flight)
        if flight.pending is not None and (not self._ended(flight)):
            flight.state = "kept"
            return
        self._flights.discard(flight)
        if not self.closed:
            with self._slot_available:
                self._free.append(flight.slot)
                self._slot_available.notify_all()

    def _confirm_read(self, request):
        # Order invalidation and the HIT decision.
        request.reason = request._decision.setdefault("reason", request.reason)

    def finish(self, request):
        if request.decided or self.stopped.is_set():
            return None
        result = None
        defer_pin = False
        if not self._finish_gate(request):
            request.reason = request._decision.setdefault("reason", "gate_busy")
            request.decided = True
            defer_pin = request.flight is not None
            self._wake.set()
        else:
            try:
                flight = request.flight
                if self.stopped.is_set():
                    return None
                if not request.reason and time.monotonic() >= request.deadline:
                    request.reason = "timeout"
                if not request.reason and (flight is None or not self._valid(flight)):
                    request.reason = "generation"
                if not request.reason and (
                    flight.pending is None
                    or not flight.pending.finished
                    or not flight.pending.completed
                ):
                    request.reason = "timeout"
                if not request.reason:
                    loc = flight.location
                    result = RemoteRead(
                        view=self.staging.view(flight.slot)[: loc.length],
                        location=StorageLocation(
                            loc.pool_id,
                            loc.allocation_id,
                            loc.generation,
                            loc.offset,
                            loc.length,
                            loc.kind.value,
                        ),
                        _release=lambda: None,
                        owner=self,
                        flight=flight,
                    )
                    flight.consumers.add(result)
                self._confirm_read(request)
                request.decided = True
                if self.stopped.is_set():
                    return None
                if result is not None:
                    if request.reason:
                        self._drop_read_view(result)
                        flight.consumers.discard(result)
                        result = None
                    else:
                        self._remove_join(flight)
                if flight is not None:
                    # Reclaiming can end an unsent read: unpin it now
                    self._reclaim(flight)
                    defer_pin = flight.pending is not None and not self._ended(flight)
            finally:
                self.gate.release()
        if (
            not self.stopped.is_set()
            and request.outcome.pin_id
            and not request.pin_released
        ):
            if defer_pin:
                self._defer_unpin(request)
            else:
                try:
                    self.release_pin(request)
                except BaseException:
                    # The caller never received this lease to release it.
                    if result is not None:
                        result.release()
                    raise
        return None if self.stopped.is_set() else result

    def release_pin(self, request):
        with self._pin_lock:
            if request.pin_released or self.stopped.is_set():
                return
            request.pin_released = True
        request.unpin([request.outcome.pin_id])

    def _defer_unpin(self, request):
        with self._pin_lock:
            if not self._pins_ended:
                self._pin_waiters.append(request)
                self._wake.set()
                return
        # Progress has ended after every read's answer: unpin a read that
        # ended; one whose send failed keeps its pin
        flight = request.flight
        if flight is None or flight.pending is None or self._ended(flight):
            self.release_pin(request)

    def release(self, read):
        if self.stopped.is_set() or read._released:
            return
        self._release_or_defer(self._release_read, read)

    def _release_or_defer(self, release, *args):
        if not self.gate.acquire(False):
            self._releases.append(partial(release, *args))
            self._wake.set()
            return
        try:
            release(*args)
        finally:
            self.gate.release()

    def _release_read(self, read):
        if self.stopped.is_set() or read._released:
            return
        read._released = True
        self._drop_read_view(read)
        read.flight.consumers.discard(read)
        self._reclaim(read.flight)

    def stop(self):
        """Record CUDA stop immediately, including during a post."""
        self.stopped.set()
        for flight in tuple(self._flights):
            for request in tuple(flight.waiters):
                request.ready.set()
        self._wake.set()
