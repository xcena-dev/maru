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

        def make():
            budget = req.budget_ms - int((time.monotonic() - start) * 1000)
            if budget < 1:
                return None
            self.seq += 1
            return peer.StageRequest(
                self.seq, rec.incarnation, req.registration, req.items, budget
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
            if status == Status.BUSY:
                self.metrics["busy_send"] += 1
            self.inflight.release()
            self.refuse(conn, header, req, status, "unsent")

    def unstage(self, worker, items):
        return self._enqueue(
            peer.RemoteMessageType.UNSTAGE, peer.UnstageRequest(worker, items)
        )

    def reader_exit(self, worker):
        self._enqueue(
            peer.RemoteMessageType.READER_EXIT, peer.ReaderExitRequest(worker)
        )

    def _enqueue(self, code, req):
        with self._cv:
            if self._closed or len(self._notices) >= RELAY_MAX_FRAMES:
                self.metrics["notice_dropped"] += 1
                return False
            self._notices.append((code, req))
            self._cv.notify()
            return True

    def _notice_result(self, reply):
        if isinstance(reply, ConnectionError) or reply.status != Status.OK:
            self.metrics["notice_failed"] += 1

    def _send_notices(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._closed or self._notices)
                if self._closed:
                    return
                code, req = self._notices.popleft()
            self.connection.submit(code, req, self._notice_result)

    def close(self):
        with self._cv:
            self._closed = True
            self.metrics["notice_dropped"] += len(self._notices)
            self._notices.clear()
            self._cv.notify()
        self._thread.join()
