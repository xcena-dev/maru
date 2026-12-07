# SPDX-License-Identifier: Apache-2.0
"""Remote SSD read decisions and lease returns across GPU service runs."""

import collections
import itertools
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass

from maru_common import remote_protocol as peer
from maru_common.node_protocol import (
    NodeMessageType,
    RemoteStageRequest,
    UnstageRequest,
)
from maru_common.storage_types import MAX_BATCH, Status

UNSTAGE_QUEUE_MAX = 4096


@dataclass(eq=False)
class StageRead:
    frame: "StageFrame"
    flight: object
    lease: int = 0
    offset: int = 0
    finished: bool = False
    completed: bool = False
    safe: bool = False

    @property
    def answer(self):
        return self.frame.answer


class StageFrame:
    def __init__(self, source, flights):
        self.source = source
        self.reader = source.reader
        self.conn = self.reader._connection
        self.ends = [StageRead(self, f) for f in flights]
        self.answer = None
        self.decided = False
        self.transfer = None
        self.post_unknown = False

    def submit(self):
        reader = self.reader
        access = self.ends[0].flight.peer
        items = []
        deadline = time.monotonic() + reader.config.rdma_timeout_s
        for end in self.ends:
            f = end.flight
            f.pending = end
            items.append(peer.StageItem(f.key, f.location))
            for request in f.waiters:
                request.deadline = deadline

        def make():
            budget = int((deadline - time.monotonic()) * 1000)
            if budget < 1 or not all(reader._valid(end.flight) for end in self.ends):
                return None
            self.source.sequence += 1
            return RemoteStageRequest(
                self.source.sequence, items, access.pool_registration, budget
            )

        try:
            self.answer = self.conn.submit_ssd(
                NodeMessageType.REMOTE_STAGE, make, nowait=True
            )
        except Exception:
            self.conn.break_ssd_link("remote STAGE submission failed")

        if self.answer is None:
            self.answer = Future()
            self.answer.set_result(None)
        self.answer.deadline = deadline
        self.answer.add_done_callback(lambda _: reader._wake.set())
        return {end.flight: end for end in self.ends}

    def _notice(self, end, evidence):
        self.source.release(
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

    def _decide(self):
        self.decided = True
        try:
            reply = self.answer.result()
        except Exception:
            reply = None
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
                not reader._valid(f)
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
            self.transfer = reader.transport.post_nowait(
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
                for request in end.flight.waiters:
                    request.reason = "io_error"
                    request.ready.set()

    def poll(self):
        if not self.decided:
            if not self.answer.done():
                return
            self._decide()
        if self.transfer is None or self.reader.stopped.is_set():
            return
        if not self.transfer.finished:
            self.reader.transport.poll_nowait(self.transfer)
        if self.transfer.finished:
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


class RemoteStages:
    def __init__(self, reader):
        self.reader = reader
        self.sequence = 0
        self._cv = threading.Condition()
        self._notices = collections.deque()
        self._connection = None
        self._thread = None
        self._closed = False

    def connection(self, conn):
        with self._cv:
            self._connection = conn
            if conn is not None and self._thread is None:
                self._thread = threading.Thread(
                    target=self._send, name="maru-worker-unstage", daemon=True
                )
                self._thread.start()
            self._cv.notify()

    def release(self, item):
        with self._cv:
            if (
                self._closed
                or self.reader.stopped.is_set()
                or len(self._notices) >= UNSTAGE_QUEUE_MAX
            ):
                self.reader.stats["unstage_dropped"] += 1
                return
            self._notices.append(item)
            self._cv.notify()

    def _send(self):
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
                items = list(itertools.islice(self._notices, MAX_BATCH))
            timeout = self.reader.config.rdma_timeout_s
            try:
                reply = conn.submit(
                    NodeMessageType.UNSTAGE,
                    UnstageRequest(items),
                    deadline=time.monotonic() + timeout,
                ).result(timeout)
                accepted = reply.status == Status.OK
            except Exception:
                if conn.closed:
                    with self._cv:
                        if self._connection is conn:
                            self._connection = None
                    continue
                accepted = False
            with self._cv:
                if not accepted:
                    self.reader.stats["unstage_dropped"] += len(items)
                for _ in items:
                    self._notices.popleft()

    def close(self):
        with self._cv:
            self._closed = True
            self._cv.notify()
        if self._thread is not None:
            self._thread.join()
