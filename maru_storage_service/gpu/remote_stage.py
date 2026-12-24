# SPDX-License-Identifier: Apache-2.0
"""Relay a worker's STAGE on its originating UDS connection."""

import collections
import threading
import time

from maru_common import remote_protocol as peer
from maru_common.node_protocol import RemoteStageResponse
from maru_common.storage_types import MAX_BATCH, SSD_REMOTE_CAPABILITY, PoolKind, Status

RELAY_MAX_INFLIGHT = 64
RELAY_MAX_FRAMES = 64


class StageRelay:
    def __init__(self, connection, read_peer, page):
        self.connection, self.peer, self.page = connection, read_peer, page
        self.seq = 0
        self.inflight = threading.BoundedSemaphore(RELAY_MAX_INFLIGHT)
        self.metrics = collections.Counter()
        self._notices = collections.deque()
        self._cv = threading.Condition()
        self._closed = False
        self._thread = threading.Thread(
            target=self._send_notices, name="maru-stage-release", daemon=True
        )
        self._thread.start()

    @staticmethod
    def refuse(conn, header, req, status, reason, known=True):
        conn.post_response(
            header,
            RemoteStageResponse(
                status,
                op=req.seq,
                known=known,
                items=[peer.StageAnswer(peer.StageEnd.CANCELLED, reason=reason)]
                * len(req.items),
            ),
        )

    def stage(self, conn, header, req):
        start = time.monotonic()
        stage = self.peer.stage
        rec = conn.worker
        if (
            req.seq <= conn.stage_seq
            or not 0 < len(req.items) <= MAX_BATCH
            or len(req.unstage) > MAX_BATCH
            or req.budget_ms < 1
            or any(
                i.location.offset < 0
                or i.location.offset % self.page
                or not 0 < i.location.length <= self.page
                for i in req.items
            )
        ):
            conn.close()
            return
        conn.stage_seq = req.seq
        if (
            SSD_REMOTE_CAPABILITY not in rec.capabilities
            or req.registration != stage.ssd_registration
            or len(req.items) > stage.max_frame_items
            or any(
                i.key.namespace != rec.ident.namespace
                or i.location.pool_id != stage.ssd_pool_id
                or i.location.kind != PoolKind.SSD
                for i in req.items
            )
        ):
            self.refuse(conn, header, req, Status.REJECTED, "bad_location")
            return
        if not self.inflight.acquire(False):
            self.metrics["busy_inflight"] += 1
            self.refuse(conn, header, req, Status.BUSY, "inflight")
            return

        carried = []

        def make():
            budget = req.budget_ms - int((time.monotonic() - start) * 1000)
            if budget < 1:
                return None
            moved, copied = self._take_returns(
                rec.incarnation, MAX_BATCH - len(req.unstage)
            )
            carried.extend(moved)
            self.seq += 1
            return peer.StageRequest(
                self.seq,
                rec.incarnation,
                req.registration,
                req.items,
                budget,
                req.unstage + moved + copied,
                conn.ssd_frame_items,
            )

        def answer(reply):
            self.inflight.release()
            if isinstance(reply, ConnectionError):
                self.refuse(conn, header, req, Status.REJECTED, "lost", False)
            elif not peer.valid_stage_answer(
                reply.status, True, reply.items, len(req.items)
            ):
                self.connection.close()
                self.refuse(conn, header, req, Status.REJECTED, "lost", False)
            elif conn.closed:
                releases = [
                    peer.Unstaged(
                        self.peer.node_epoch,
                        i.lease,
                        i.offset,
                        peer.UnstageEnd.NOT_POSTED,
                    )
                    for i in reply.items
                    if i.end == peer.StageEnd.READY
                ]
                if releases:
                    self.metrics["proxy_not_posted"] += len(releases)
                    self.unstage(rec.incarnation, releases)
            else:
                conn.post_response(
                    header,
                    RemoteStageResponse(
                        reply.status, reply.error, req.seq, True, reply.items
                    ),
                )

        status = self.connection.try_submit(peer.RemoteMessageType.STAGE, make, answer)
        if status is not None:
            if carried:
                self.unstage(rec.incarnation, carried)
            if status == Status.BUSY:
                self.metrics["busy_send"] += 1
            self.inflight.release()
            self.refuse(conn, header, req, status, "unsent")

    def _take_returns(self, worker, limit):
        """Queued returns of ``worker`` for its next STAGE: moved out of the
        relay's own notices, copied from worker UNSTAGEs, which stay queued
        until the memory node answers them."""
        moved, copied = [], []
        with self._cv:
            for notice in tuple(self._notices):
                left = limit - len(moved) - len(copied)
                if left <= 0:
                    break
                code, req, reply = notice
                if req.worker != worker or code != peer.RemoteMessageType.UNSTAGE:
                    continue
                if reply:
                    copied.extend(req.items[:left])
                    continue
                moved.extend(req.items[:left])
                del req.items[:left]
                if not req.items:
                    self._notices.remove(notice)
        return moved, copied

    def unstage(self, worker, items, reply=None):
        """Queue returns for the memory node; ``reply(status)``, if given, gets
        OK once the memory node took them, else BUSY."""
        if self._enqueue(
            peer.RemoteMessageType.UNSTAGE, peer.UnstageRequest(worker, items), reply
        ):
            return True
        if reply:
            reply(Status.BUSY)
        return False

    def _enqueue(self, code, req, reply=None):
        with self._cv:
            if self._closed or len(self._notices) >= RELAY_MAX_FRAMES:
                self.metrics["notice_dropped"] += 1
                return False
            self._notices.append((code, req, reply))
            self._cv.notify()
            return True

    def _notice_result(self, answer, reply=None):
        taken = not isinstance(answer, ConnectionError) and answer.status == Status.OK
        if not taken:
            self.metrics["notice_failed"] += 1
        if reply:
            reply(Status.OK if taken else Status.BUSY)

    def _send_notices(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._closed or self._notices)
                if self._closed:
                    return
                code, req, reply = self._notices[0]
            taken = []

            def make(req=req, taken=taken):
                with self._cv:
                    if self._notices and self._notices[0][1] is req:
                        taken.append(self._notices.popleft())
                        return req
                    return None

            status = self.connection.try_submit(
                code,
                make,
                lambda answer, reply=reply: self._notice_result(answer, reply),
                nowait=False,
            )
            if status == Status.REJECTED:
                with self._cv:
                    if not taken and self._notices and self._notices[0][1] is req:
                        taken.append(self._notices.popleft())
                if taken:
                    self._notice_result(ConnectionError("not sent"), reply)

    def close(self):
        with self._cv:
            self._closed = True
            dropped = list(self._notices)
            self.metrics["notice_dropped"] += len(dropped)
            self._notices.clear()
            self._cv.notify()
        for _, _, reply in dropped:
            if reply:
                reply(Status.BUSY)
        self._thread.join()
