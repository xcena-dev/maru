# SPDX-License-Identifier: Apache-2.0
"""Remote SSD read decisions and lease returns across GPU service runs."""

import collections
import threading
import time
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass

from maru_common import remote_protocol as peer
from maru_common.node_protocol import (
    NodeMessageType,
    RemoteStageRequest,
    UnstageRequest,
)
from maru_common.storage_types import MAX_BATCH, Status

from .storage_conn import SSD_BUSY

UNSTAGE_QUEUE_MAX = 4096
# Pause before returns refused (BUSY) or unanswered go again
UNSTAGE_RETRY_S = 0.01
UNSTAGE_RETRY_MAX_S = 1.0


@dataclass(eq=False)
class StageRead:
    batch: "StageBatch"
    flight: object
    lease: int = 0
    offset: int = 0
    finished: bool = False
    completed: bool = False
    safe: bool = False


class StageBatch:
    """Issue one frame at a time under the reader gate."""

    def __init__(self, source, flights):
        self.source = source
        self.reader = source.reader
        self.conn = self.reader._connection
        self.load = source.current_load
        self.deadline = min(r.deadline for f in flights for r in f.waiters)
        self.remaining = collections.deque(StageRead(self, f) for f in flights)
        self.returns = self.load.take() if self.load else []
        self.sent_returns = []
        self.ends = []
        self.sent_seq = 0
        self.answer = None
        self.transfer = None
        self.post_unknown = False

    def submit(self):
        pending = {end.flight: end for end in self.remaining}
        self._post()
        return pending

    def _post(self):
        width = self.conn.attach_response.ssd_frame_items
        self.ends = [
            self.remaining.popleft() for _ in range(min(width, len(self.remaining)))
        ]
        self.decided = False
        self.sent_returns, self.returns = (
            self.returns[:MAX_BATCH],
            self.returns[MAX_BATCH:],
        )
        self._send()

    def _send(self):
        """Send the current frame. A busy send lock or socket leaves it
        unsent for the next poll() instead of failing its reads."""
        reader = self.reader

        def make():
            budget = int((self.deadline - time.monotonic()) * 1000)
            if (
                budget < 1
                or not self.ends
                or not all(
                    reader._valid(end.flight)
                    and any(not r.decided and not r.reason for r in end.flight.waiters)
                    for end in self.ends
                )
            ):
                return None
            self.sent_returns.extend(
                self.source.take(MAX_BATCH - len(self.sent_returns))
            )
            self.source.sequence += 1
            self.sent_seq = self.source.sequence
            return RemoteStageRequest(
                self.sent_seq,
                [peer.StageItem(e.flight.key, e.flight.location) for e in self.ends],
                self.ends[0].flight.registration,
                budget,
                self.sent_returns,
            )

        answer = None
        try:
            answer = self.conn.submit_ssd(
                NodeMessageType.REMOTE_STAGE, make, nowait=True, inline=True
            )
        except Exception:
            self.conn.break_ssd_link("remote STAGE submission failed")
        if answer is SSD_BUSY and time.monotonic() < self.deadline:
            self.answer = None
            return
        if answer is None or answer is SSD_BUSY:
            self.sent_seq = 0
            answer = Future()
            answer.set_result(None)
        self.answer = answer
        answer.add_done_callback(lambda _: reader._wake.set())

    def _notice(self, end, evidence):
        self.returns.append(
            peer.Unstaged(end.flight.peer.node_epoch, end.lease, end.offset, evidence)
        )

    def _miss(self, end, reason):
        end.safe = end.finished = True
        for request in end.flight.waiters:
            request.flight = None
            request.reason = reason
            request.ready.set()
        end.flight.waiters.clear()
        self.reader._reclaim(end.flight)

    def _decide(self, can_post):
        self.decided = True
        try:
            reply = self.answer.result()
        except Exception:
            reply = None
        if self.sent_seq and not (reply and reply.known):
            # Leases it may have made have no other name here
            epoch = self.ends[0].flight.peer.node_epoch
            self.returns.append(
                peer.Unstaged(epoch, 0, 0, peer.UnstageEnd.NO_ANSWER, self.sent_seq)
            )
        if not reply or reply.status != Status.OK:
            self.source.release_all(self.sent_returns)
        self.sent_returns = []
        reader = self.reader
        candidates = []
        for i, end in enumerate(self.ends):
            f = end.flight
            for request in f.waiters:
                reader.release_pin(request)
            item = reply.items[i] if reply and reply.known else None
            if item is None or item.end != peer.StageEnd.READY:
                self._miss(end, item.reason if item and item.reason else "stage_miss")
                continue
            end.lease, end.offset = item.lease, item.offset
            if (
                not can_post
                or not reader._valid(f)
                or self.conn.closed
                or not any(
                    not r.decided and not r.reason and time.monotonic() < r.deadline
                    for r in f.waiters
                )
            ):
                self._notice(end, peer.UnstageEnd.NOT_POSTED)
                self._miss(end, "generation")
                continue
            candidates.append(end)
        if not candidates or reader.stopped.is_set():
            return
        try:
            self.transfer = reader.transport.post_locked(
                "READ",
                candidates[0].flight.peer.agent_name,
                [
                    (
                        reader.staging.addr(end.flight.slot),
                        end.flight.peer.base + end.offset,
                        end.flight.location.length,
                    )
                    for end in candidates
                ],
            )
        except Exception as exc:
            self.transfer = getattr(exc, "pending_transfer", None)
            self.post_unknown = self.transfer is not None
        for end in candidates:
            if self.transfer is None:
                self._notice(end, peer.UnstageEnd.NOT_POSTED)
                self._miss(end, "not_posted")
            elif self.post_unknown:
                end.flight.state = "kept"
                reader._remove_join(end.flight)
                for request in end.flight.waiters:
                    request.reason = "io_error"
                    request.ready.set()

    def poll(self):
        reader = self.reader
        if reader.stopped.is_set():
            return
        if self.answer is None:
            with reader.gate:
                if self.answer is None and not reader.stopped.is_set():
                    self._send()
            return
        if not self.decided and self.answer.done():
            with reader._post_gate(self.deadline) as busy:
                if (
                    not busy
                    and not self.decided
                    and self.answer.done()
                    and not reader.stopped.is_set()
                ):
                    self._decide(True)
            if busy:
                with reader.gate:
                    if (
                        not self.decided
                        and self.answer.done()
                        and not reader.stopped.is_set()
                    ):
                        self._decide(False)
        transfer = self.transfer
        if transfer is not None and not transfer.finished:
            reader.transport.poll_nowait(transfer)
        with reader.gate:
            if reader.stopped.is_set():
                return
            if time.monotonic() >= self.deadline:
                self._cancel_remaining("timeout")
            if not self.decided or self.transfer is not transfer:
                return
            if transfer is None:
                self._advance()
                return
            if not transfer.finished:
                return
            for end in self.ends:
                if end.finished:
                    continue
                end.finished = True
                end.safe = self.transfer.completed
                end.completed = end.safe and not self.post_unknown
                if end.safe:
                    self._notice(end, peer.UnstageEnd.DONE)
                else:
                    self.reader.stats["stage_read_failed"] += 1
            self.transfer = None
            self._advance()

    def _cancel_remaining(self, reason):
        while self.remaining:
            end = self.remaining.popleft()
            for request in end.flight.waiters:
                self.reader.release_pin(request)
            self._miss(end, reason)

    def _advance(self):
        if self.ends and all(end.completed for end in self.ends):
            if (
                self.remaining
                and self.conn is self.reader._connection
                and self.reader._valid(self.remaining[0].flight)
                and self.conn.attach_response.ssd_frame_items
                and time.monotonic() < self.deadline
            ):
                self._post()
                return
            if self.load and not self.remaining:
                self.load.keep(self.returns)
                self.returns = []
        self._cancel_remaining("stage_miss")
        self.source.release_all(self.returns)
        self.returns = []


class RemoteLoad:
    """One loader request's deadline and completed leases across retrieves."""

    def __init__(self, source, deadline):
        self.source = source
        self.deadline = deadline
        self.returns = []
        self.closed = False
        self.lock = threading.Lock()

    def take(self):
        with self.lock:
            items, self.returns = self.returns, []
            return items

    def keep(self, items):
        with self.lock:
            if not self.closed:
                self.returns.extend(items)
                return
        self.source.release_all(items)

    def close(self):
        with self.lock:
            self.closed = True
        self.source.release_all(self.take())


class RemoteStages:
    def __init__(self, reader):
        self.reader = reader
        self.sequence = 0
        self._local = threading.local()
        self._cv = threading.Condition()
        self._notices = collections.deque()
        # Returns of the UNSTAGE in flight keep their queue slots
        self._inflight = 0
        self._connection = None
        self._thread = None
        self._closed = False

    @property
    def connected(self):
        return self._connection is not None

    @property
    def current_load(self):
        return getattr(self._local, "load", None)

    def load(self):
        return self._request(time.monotonic() + self.reader.config.rdma_timeout_s)

    @contextmanager
    def _request(self, deadline):
        load = self._local.load = RemoteLoad(self, deadline)
        try:
            yield load
        finally:
            self._local.load = None
            load.close()

    def release_all(self, items):
        with self._cv:
            room = max(0, UNSTAGE_QUEUE_MAX - len(self._notices) - self._inflight)
            if self._closed or self.reader.stopped.is_set():
                room = 0
            self._notices.extend(items[:room])
            self.reader.stats["unstage_dropped"] += max(0, len(items) - room)
            self._cv.notify()

    def take(self, limit):
        with self._cv:
            return [
                self._notices.popleft() for _ in range(min(limit, len(self._notices)))
            ]

    def connection(self, conn):
        with self._cv:
            self._connection = conn
            if conn is not None and self._thread is None:
                self._thread = threading.Thread(
                    target=self._send, name="maru-worker-unstage", daemon=True
                )
                self._thread.start()
            self._cv.notify()

    def _send(self):
        pause = UNSTAGE_RETRY_S
        while True:
            with self._cv:
                self._cv.wait_for(
                    lambda: (
                        self._closed
                        or (
                            self._connection is not None
                            and not self.reader.stopped.is_set()
                            and self._notices
                        )
                    )
                )
                conn = self._connection
                if self._closed and (
                    not self._notices or conn is None or self.reader.stopped.is_set()
                ):
                    self.reader.stats["unstage_dropped"] += len(self._notices)
                    self._notices.clear()
                    return
            timeout = self.reader.config.rdma_timeout_s
            deadline = time.monotonic() + timeout
            items = []

            def make(items=items):
                with self._cv:
                    items.extend(self.take(MAX_BATCH))
                    self._inflight = len(items)
                return UnstageRequest(items) if items else None

            try:
                future = conn.submit_ssd(
                    NodeMessageType.UNSTAGE, make, nowait=False, deadline=deadline
                )
                accepted = (
                    future is not None
                    and future.result(max(0, deadline - time.monotonic())).status
                    == Status.OK
                )
            except Exception:
                accepted = False
            with self._cv:
                self._inflight = 0
                if accepted or not items:
                    pause = UNSTAGE_RETRY_S
                    continue
                # Back into their slots: on the next connection, or after a pause
                self._notices.extendleft(reversed(items))
                if conn.closed:
                    if self._connection is conn:
                        self._connection = None
                else:
                    self._cv.wait_for(
                        lambda conn=conn: self._connection is not conn, pause
                    )
                    pause = min(pause * 2, UNSTAGE_RETRY_MAX_S)

    def close(self):
        with self._cv:
            self._closed = True
            self._cv.notify()
        if self._thread is not None:
            self._thread.join(timeout=min(1.0, self.reader.config.rdma_timeout_s))
