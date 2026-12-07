# SPDX-License-Identifier: Apache-2.0
"""A worker's SSD staging and operations on its originating connection."""

import logging
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import CancelledError, Future, wait
from dataclasses import dataclass
from itertools import batched

from maru_common.node_protocol import (
    NodeMessageType,
    SsdOp,
    SsdWriteItem,
    SsdWriteRequest,
    StageEnd,
    StageItem,
    StageRequest,
)
from maru_common.storage_types import PoolKind, StorageUnavailableError

from .staging_reader import StagingReader, acquire_gate
from .storage_conn import SSD_BUSY

logger = logging.getLogger(__name__)
UNMAP_RECHECK_S = 0.01


@dataclass(eq=False)
class WritePage:
    owner: "WorkerSsd"
    slot: int
    view: memoryview


@dataclass(eq=False)
class ReadEnd:
    answer: Future | None = None
    finished: bool = False
    completed: bool = False
    cancel_unsent: object = None


class SsdStageSource:
    """One sender in wire order. Every queued item already owns a page."""

    def __init__(self, reader):
        self.reader = reader
        self.cv = threading.Condition()
        self.reads = deque()
        self.writes = deque()
        self.sending = False
        self.seq = 0
        self.thread = threading.Thread(target=self._run, name="ssd-sender", daemon=True)

    def post(self, items, *, read=False, nowait=False, future=None, deadline=None):
        if future is None:
            future = Future()
        if read:
            if not acquire_gate(self.cv, deadline, wait=not nowait):
                return None
        else:
            self.cv.acquire()
        try:
            if self.reader.closed or self.reader.conn.closed:
                return None
            if deadline is not None and time.monotonic() >= deadline:
                return None
            if nowait and (self.sending or self.reads or self.writes):
                self.cv.notify()  # a send_queued() that found the lock busy relies on it
                return None
            future.deadline = (
                time.monotonic() + self.reader.desc.timeout_s if read else None
            )
            task = (items, future.deadline, future)
            if nowait:
                self.sending = True
            elif read:
                # Sent by send_queued() once the poster leaves the reader gate.
                self.reads.append(task)
                return future
            else:
                self.writes.append(task)
                self.cv.notify()
                return future
        finally:
            self.cv.release()
        try:
            return self._send(task, True)
        finally:
            with self.cv:
                self.sending = False
                self.cv.notify()

    def send_queued(self):
        """Send the next read on this thread unless a send is going on; else
        wake the sender. Call it outside the reader gate after posting reads.

        A busy send lock or socket, or a frame that could go out in part,
        leaves the read at the head of the queue for the sender.
        """
        if not self.cv.acquire(False):
            return  # the holder notifies the sender when it is done
        try:
            if self.sending or self.writes or not self.reads:
                self.cv.notify()
                return
            task = self.reads.popleft()
            self.sending = True
        finally:
            self.cv.release()
        busy = False
        try:
            busy = self._submit(task, True, inline=True) is SSD_BUSY
        finally:
            with self.cv:
                self.sending = False
                if busy and self.reader.closed:
                    # The sender may have drained the queue and stopped.
                    task[2].set_result(None)
                elif busy:
                    self.reads.appendleft(task)
                self.cv.notify()

    def _send(self, task, nowait):
        if not task[2].set_running_or_notify_cancel():
            return
        return self._submit(task, nowait)

    def _submit(self, task, nowait, inline=False):
        items, deadline, future = task
        reader = self.reader
        read = deadline is not None

        def request():
            if reader.closed or reader.stopped.is_set() or reader.conn.closed:
                return None
            self.seq += 1
            op = SsdOp(reader.run, reader.origin, reader.desc.staging_id, self.seq)
            if read:
                ms = math.ceil((deadline - time.monotonic()) * 1000)
                return StageRequest(op, items, ms) if ms > 0 else None
            return SsdWriteRequest(op, items)

        def answer(sent):
            try:
                reply = sent.result()
            except Exception as exc:
                future.set_exception(exc)
            else:
                future.set_result(reply)

        try:
            sent = reader.conn.submit_ssd(
                NodeMessageType.STAGE if read else NodeMessageType.SSD_WRITE,
                request,
                nowait=nowait,
                deadline=deadline,
                inline=inline,
            )
            if sent is SSD_BUSY:
                return sent
            if sent is None:
                future.set_result(None)
                return None
            sent.add_done_callback(answer)
        except Exception as exc:
            reader.conn.break_ssd_link(str(exc))
            future.set_exception(exc)
        return future

    def cancel_unsent(self, future):
        if not self.cv.acquire(False):
            return
        try:
            for task in self.reads:
                if task[2] is future:
                    self.reads.remove(task)
                    future.cancel()
                    break
        finally:
            self.cv.notify()  # a send_queued() that found the lock busy relies on it
            self.cv.release()

    def _run(self):
        streak = 0
        while True:
            with self.cv:
                self.cv.wait_for(
                    lambda: (
                        self.reader.closed
                        or (not self.sending and (self.reads or self.writes))
                    )
                )
                if self.reader.closed:
                    tasks = [*self.reads, *self.writes]
                    self.reads.clear()
                    self.writes.clear()
                    break
                write = self.writes and (not self.reads or streak >= 8)
                task = (self.writes if write else self.reads).popleft()
                streak = 0 if write or not self.writes else streak + 1
                self.sending = True
            try:
                self._send(task, False)
            finally:
                with self.cv:
                    self.sending = False
                    self.cv.notify()
        for _, _, future in tasks:
            if future.set_running_or_notify_cancel():
                future.set_result(None)

    @staticmethod
    def poll_nowait(pending):
        return pending.finished


class WorkerSsd(StagingReader):
    """One immutable mapping, connection and free list per ATTACH."""

    def __init__(self, config, staging, conn, desc, run, origin, stopped):
        self._pid = os.getpid()
        self._init_reader(config, staging)
        self.stopped = stopped
        self.conn, self.desc, self.run, self.origin = conn, desc, run, origin
        self.kept_limit = max(1, staging.count // 2)
        self.transport = SsdStageSource(self)
        self.unmapped = threading.Event()
        self.unknown_read = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="ssd-progress", daemon=True
        )

    def activate(self):
        with self.gate:
            self._advance()
        self.transport.thread.start()
        self._thread.start()

    def _reservation_deadline(self):
        # A reserved page has no STAGE yet.
        return math.inf

    def _acquire_gate(self, deadline=None, *, offthread=True):
        return acquire_gate(self.gate, deadline, wait=offthread)

    def _finish_gate(self, request):
        if request.offthread and math.isfinite(request.deadline):
            return self.gate.acquire(
                timeout=max(0, request.deadline - time.monotonic())
            )
        return self.gate.acquire(False)

    def _read_peer(self, outcome, generation, current):
        loc = outcome.location
        if (
            self.closed
            or self.conn.closed
            or self.stopped.is_set()
            or generation != self.generation
            or not current()
        ):
            return self.desc, "generation"
        if (
            not outcome.pin_id
            or not loc
            or loc.kind != PoolKind.SSD
            or loc.pool_id != self.desc.pool_id
            or loc.offset < 0
            or loc.offset % self.staging.slot_bytes
            or not 0 < loc.length <= self.staging.slot_bytes
        ):
            return self.desc, "bad_location"
        return self.desc, ""

    def _valid(self, flight):
        return (
            not self.closed
            and not self.conn.closed
            and not self.stopped.is_set()
            and self.generation == flight.generation
            and flight.current()
        )

    def _confirm_read(self, request):
        super()._confirm_read(request)
        if not request.reason:
            if not self._valid(request.flight):
                request.reason = "generation"
            elif time.monotonic() >= request.deadline:
                request.reason = "timeout"

    def _ended(self, flight):
        return flight.pending.finished

    def _drop_read_view(self, read):
        read.view = None

    def post_reads(self, batch):
        if not batch:
            return
        limit = self.desc.max_frame_items
        offthread = batch[0].waiters[0].offthread

        def post(frame):
            try:
                super(WorkerSsd, self).post_reads(frame, offthread=offthread)
            finally:
                if offthread:
                    # Outside the reader gate: skip the sender thread handoff.
                    self.transport.send_queued()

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
                if flight is None or self.conn.closed:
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

    def _submit_reads(self, flights):
        items = [
            StageItem(
                f.key,
                f.location,
                f.waiters[0].outcome.pin_id,
                f.slot * self.staging.slot_bytes,
            )
            for f in flights
        ]
        # Every read end tracks the answer before the STAGE can go out
        ends = {f: ReadEnd() for f in flights}
        future = Future()

        def answer(done):
            try:
                reply = done.result()
            except CancelledError:
                reply = None
            except Exception:
                self.unknown_read.set()
                self._wake.set()
                return
            for i, end in enumerate(ends.values()):
                end.completed = (
                    reply is not None and reply.items[i].end == StageEnd.DONE
                )
                end.finished = True
            self._wake.set()

        def cancel_unsent():
            if all(r.reason or r.decided for f in flights for r in f.waiters):
                self.transport.cancel_unsent(future)

        for flight, end in ends.items():
            end.answer = future
            end.cancel_unsent = cancel_unsent
            flight.pending = end  # the flight owns its page from here
        future.add_done_callback(answer)
        try:
            posted = self.transport.post(
                items,
                read=True,
                nowait=not flights[0].waiters[0].offthread,
                future=future,
                deadline=min(r.deadline for f in flights for r in f.waiters),
            )
            if posted is not None:
                for flight in flights:
                    for request in flight.waiters:
                        request.deadline = future.deadline
        except BaseException as exc:
            # The STAGE may be out: its pages stay with this staging
            exc.pending_transfer = ends
            raise
        if posted is None:
            for flight in flights:
                flight.pending = None
                for request in flight.waiters:
                    request.flight = None
                    request.reason = "transport_busy"
                    request.ready.set()
                flight.waiters.clear()
                self._reclaim(flight)
            return None
        return ends

    def _reclaim(self, flight):
        if flight.pending and not flight.pending.finished:
            flight.pending.cancel_unsent()
        super()._reclaim(flight)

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

    def _item_pending(self, pending, flight):
        # A STAGE posted before an exception keeps the end set on its flight
        return pending[flight] if pending else flight.pending

    def alloc_write(self, credit, run, *, offthread=False):
        if not self._acquire_gate(offthread=offthread):
            return None
        try:
            reserve = int(self.slot_count * self.config.rdma_load_reserve)
            if (
                self.closed
                or self.conn.closed
                or self.stopped.is_set()
                or not self._free
                or len(self._writing) >= self.slot_count - reserve
                or credit.pool_id != self.desc.pool_id
                or run != self.run
            ):
                return None
            slot = self._free.popleft()
            page = WritePage(self, slot, self.staging.view(slot))
            self._writing.add(page)
            return page
        finally:
            self.gate.release()

    def store(self, handles):
        items = []
        for key, handle in handles:
            page = handle.ssd_page
            size = handle.size
            tail = -size % self.desc.offset_align
            if tail:
                page.view[size : size + tail] = bytes(tail)
            items.append(
                SsdWriteItem(
                    key, handle.location, page.slot * self.staging.slot_bytes, size
                )
            )
        return self.transport.post(items)

    def release_write(self, page, *, unknown=False):
        self._release_or_defer(self._release_write, page, unknown)
        self._wake.set()

    def _release_write(self, page, unknown):
        if page not in self._writing or self.stopped.is_set():
            return
        self._writing.remove(page)
        page.view = None
        if not unknown and not self.closed:
            self._free.append(page.slot)

    def release(self, read):
        if self._pid != os.getpid():
            raise StorageUnavailableError("create a fresh client after fork")
        super().release(read)

    def has_owners(self):
        with self.gate:
            return bool(self._writing or self._flights or self.unknown_read.is_set())

    def check_reattach(self):
        with self.gate:
            if self._writing or any(f.consumers for f in self._flights):
                raise StorageUnavailableError("SSD staging has active copies")
            if self.closed and not self.staging.has_exports():
                raise StorageUnavailableError("SSD staging is unmapping")

    def retire(self):
        with self.gate:
            if self.closed:
                return
            self.closed = True
            self._advance()
        with self.transport.cv:
            self.transport.cv.notify()
        self._wake.set()

    def _run(self):
        unmapping = False
        while not self.stopped.is_set():
            active = self.progress()
            addr = None
            if self.closed and not unmapping:
                with self.gate:
                    if (
                        not self.stopped.is_set()
                        and not self._writing
                        and not any(f.consumers for f in self._flights)
                    ):
                        addr = self.staging.take_address()
                if addr:
                    unmapping = True
                    threading.Thread(
                        target=self._close_mapping,
                        args=(addr,),
                        name="ssd-closer",
                        daemon=True,
                    ).start()
            if unmapping and not self._reads_settling() and self._end_pins():
                return
            self._wake.wait(
                UNMAP_RECHECK_S if self.closed else 0.001 if active else None
            )
            self._wake.clear()

    def _reads_settling(self):
        """Whether a read can still end and need a deferred UNPIN; a read
        whose send failed keeps its pin."""
        if not self.gate.acquire(False):
            return True
        try:
            ends = [f.pending for f in self._flights]
            for request in list(self._pin_waiters):
                flight = request.flight  # another thread may clear it: load once
                end = flight.pending if flight is not None else None
                if end is None or end.finished:
                    return True  # the next progress() unpins it
                ends.append(end)
        finally:
            self.gate.release()
        for end in ends:
            if end is None or end.finished:
                continue
            answer = end.answer
            if not answer.done() or answer.cancelled() or not answer.exception():
                return True  # its answer is still to come or being taken
        return False

    def _end_pins(self):
        """Hand later deferred UNPINs to finish(): every read has its answer."""
        with self._pin_lock:
            for request in list(self._pin_waiters):
                flight = request.flight  # another thread may clear it: load once
                end = flight.pending if flight is not None else None
                if end is None or end.finished:
                    return False  # the next progress() unpins it
            self._pins_ended = True
            return True

    def _close_mapping(self, addr):
        if self.stopped.is_set():
            return
        try:
            self.staging.unmap(addr)
        except Exception:
            logger.exception("closing SSD staging %s failed", self.desc.staging_id)
            return
        self.unmapped.set()
