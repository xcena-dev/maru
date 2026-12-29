# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""GPU worker staging admission and SSD replies."""

import collections
import time
from collections.abc import Callable, Sequence
from functools import partial

from maru_common.node_protocol import (
    SsdWriteResponse,
    StageAnswer,
    StageEnd,
    StageResponse,
)
from maru_common.storage_types import (
    MAX_BATCH,
    ItemOutcome,
    ItemResult,
    Status,
)

from ..drivers.ssd_extents import Extent, ExtentBatch, SsdExtents
from .ssd_staging import Staging


class InvalidBatchError(ValueError):
    """A protocol violation closes the originating connection."""


class Batch(ExtentBatch):
    """The caller releases the charge when the final outcome is known."""

    def __init__(self, items, staging, write, release: Callable[[], None]):
        super().__init__(items, staging, write=write)
        self.remaining = len(items)
        self.release = release


class SsdOps:
    def __init__(self, extents: SsdExtents, instance_max_bytes: int):
        self.extents = extents
        self.pools = extents.pools
        self.instance_max_bytes = instance_max_bytes
        self._worker_bytes = collections.Counter()
        self._instance_bytes = collections.Counter()

    def submit(
        self,
        staging: Staging,
        instance: str,
        namespace: str,
        items: Sequence[Extent],
        *,
        write: bool,
        deadline: float | None,
        done: Callable[[Batch], None],
        op=None,
        run=None,
    ) -> str:
        """Accepted batches complete off the reader. Exceptions require closing the connection."""
        items = tuple(items)
        ps = self.extents.file.info.page_size
        offsets = {item.staging_offset for item in items}
        if (not write and deadline is None) or (
            not 0 < len(items) <= MAX_BATCH
            or len(offsets) != len(items)
            or any(off < 0 or off % ps or off + ps > staging.size for off in offsets)
            or (
                write
                and len({(i.location.pool_id, i.location.offset) for i in items})
                != len(items)
            )
        ):
            raise InvalidBatchError("invalid SSD batch ranges")
        holder = staging.owner.incarnation
        charge = len(items) * ps
        charged = False

        def release():
            nonlocal charged
            with self.pools.io_lock:
                if charged:
                    self._worker_bytes[holder] -= charge
                    self._instance_bytes[instance] -= charge
                    if not self._worker_bytes[holder]:
                        del self._worker_bytes[holder]
                    if not self._instance_bytes[instance]:
                        del self._instance_bytes[instance]
                    charged = False

        batch = Batch(items, staging, write, release)
        with self.pools.io_lock:
            if staging.pools is not self.pools or staging.retired:
                raise InvalidBatchError("stale SSD staging")
            if op is not None:
                if (
                    op.run != run
                    or op.origin != holder
                    or op.staging_id != staging.id
                    or op.seq <= staging.last_op
                ):
                    raise InvalidBatchError("invalid SSD operation")
                staging.last_op = op.seq
            if staging.pages & offsets:
                raise InvalidBatchError("overlapping SSD staging page")
            if any(item.key.namespace != namespace for item in items):
                return "CANCELLED" if self.extents.closed else "REJECTED"
            has_budget = write or (
                self._worker_bytes[holder] + charge <= staging.size
                and self._instance_bytes[instance] + charge <= self.instance_max_bytes
            )
            with self.extents.check_and_acquire(
                batch, holder, has_budget=has_budget
            ) as status:
                if status != "OK":
                    return status
                try:
                    staging.pages.update(offsets)
                    self._worker_bytes[holder] += charge
                    self._instance_bytes[instance] += charge
                    charged = True
                    self.extents.post(
                        batch,
                        deadline=deadline,
                        done=partial(self._finish, batch, staging, done),
                    )
                except BaseException:
                    if not batch.published:
                        staging.pages.difference_update(offsets)
                        release()
                    raise
        return "OK"

    def dispatch(self, store, conn, header, request, *, write, timeout):
        staging = conn.staging
        rec = conn.worker
        if not staging or not rec or rec.exited or rec.detached or rec.conn is not conn:
            raise InvalidBatchError("no attached SSD worker")
        deadline = None
        if not write:
            if request.budget_ms < 1:
                raise InvalidBatchError("invalid SSD read budget")
            deadline = time.monotonic() + min(request.budget_ms / 1000, timeout)
        op = request.op
        items = [
            Extent(i.key, i.credit, i.offset, i.logical_bytes)
            if write
            else Extent(i.key, i.location, i.offset, i.location.length)
            for i in request.items
        ]

        def complete(batch):
            def committed(outcomes):
                try:
                    batch.release()
                    if outcomes is None:
                        conn.close()
                    else:
                        conn.post_response(
                            header, SsdWriteResponse(Status.OK, op, items=outcomes)
                        )
                except Exception:
                    conn.close()
                    raise

            try:
                if write:
                    batch.commit(store, committed)
                else:
                    ends = [StageAnswer(StageEnd(r.value)) for r in batch.results]
                    batch.release()
                    conn.post_response(header, StageResponse(Status.OK, op, items=ends))
            except Exception:
                conn.close()
                batch.release()
                raise

        status = self.submit(
            staging,
            rec.ident.instance,
            rec.ident.namespace,
            items,
            write=write,
            deadline=deadline,
            done=complete,
            op=op,
            run=store.node_epoch,
        )
        if status != "OK":
            reason = {
                "BUSY": "busy",
                "REJECTED": "bad_location",
                "CANCELLED": "drained",
            }[status]
            status = Status.BUSY if status == "BUSY" else Status.REJECTED
            response = (
                SsdWriteResponse(
                    status, op, items=[ItemOutcome(ItemResult.REJECTED) for _ in items]
                )
                if write
                else StageResponse(
                    status,
                    op,
                    items=[StageAnswer(StageEnd.CANCELLED, reason) for _ in items],
                )
            )
            conn.post_response(header, response)

    def _finish(self, batch, staging, done, _index, _result):
        with self.pools.io_lock:
            batch.remaining -= 1
            last = batch.remaining == 0
            if last:
                staging.pages.difference_update(i.staging_offset for i in batch.items)
        staging.release_if_idle()
        if last:
            if batch.abandoned:
                batch.release()
            else:
                done(batch)
