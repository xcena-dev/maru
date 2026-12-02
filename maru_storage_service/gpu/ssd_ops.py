# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Atomic service-side admission of SSD extents."""

import collections
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from functools import partial

from maru_common.node_protocol import (
    SsdWriteResponse,
    StageAnswer,
    StageEnd,
    StageResponse,
)
from maru_common.protocol import CommitItem
from maru_common.storage_types import (
    MAX_BATCH,
    ItemOutcome,
    ItemResult,
    Key,
    Location,
    Status,
)

from ..drivers.ssd import SsdDrain, SsdRunFile
from ..drivers.ssd_alignment import round_up
from ..drivers.ssd_io import Job, ReadExpiredError, Result, transfer
from ..page_table import PageRef
from .ssd_staging import Staging

logger = logging.getLogger(__name__)


class InvalidBatchError(ValueError):
    """A protocol violation closes the originating connection."""


@dataclass(frozen=True)
class Extent:
    key: Key
    location: Location
    staging_offset: int
    logical_bytes: int


class Batch:
    """The caller releases the charge when the final outcome is known."""

    def __init__(self, items: tuple[Extent, ...], release: Callable[[], None]):
        self.items = items
        self.refs: list[PageRef] = []
        self.results: list[Result | None] = [None] * len(items)
        self.remaining = len(items)
        self.release = release
        self.published = False
        self.abandoned = False

    def publishing(self) -> None:
        self.published = True


class SsdOps:
    def __init__(self, file: SsdRunFile, drain: SsdDrain, instance_max_bytes: int):
        self.file, self.pools, self.executor = file, drain.pools, drain.executor
        self.instance_max_bytes = instance_max_bytes
        self._worker_bytes = collections.Counter()
        self._instance_bytes = collections.Counter()
        self._closed = False
        self.unpublished_refs = 0

    def stop(self) -> None:
        with self.pools.io_lock:
            self._closed = True
        self.executor.stop()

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
        ps = self.file.info.page_size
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

        batch = Batch(items, release)
        jobs = collections.deque(
            Job(
                partial(self._io, staging, item, write, deadline),
                partial(self._finish, batch, i, staging, write, done),
            )
            for i, item in enumerate(items)
        )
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
            if self._closed:
                return "CANCELLED"
            for item in items:
                if (
                    item.key.namespace != namespace
                    or item.location.pool_id != self.file.info.pool_id
                    or not 0 < item.logical_bytes <= item.location.length <= ps
                    or (not write and item.logical_bytes != item.location.length)
                ):
                    return "REJECTED"
                ref = self.pools.check_ssd_slot(holder, item.location, item.key, write)
                if ref is None:
                    return "REJECTED"
                batch.refs.append(ref)
            if (
                self._worker_bytes[holder] + charge > staging.size
                or self._instance_bytes[instance] + charge > self.instance_max_bytes
                or not self.executor.has_room(len(items))
            ):
                return "BUSY"
            acquired = 0
            try:
                staging.pages.update(offsets)
                for ref, item in zip(batch.refs, items, strict=True):
                    loc = (
                        replace(item.location, length=item.logical_bytes)
                        if write
                        else None
                    )
                    self.pools.acquire_io(ref, loc, item.key)
                    acquired += 1
                    staging.jobs += 1
                self._worker_bytes[holder] += charge
                self._instance_bytes[instance] += charge
                charged = True
                if not self.executor.submit_batch(
                    jobs, write=write, publishing=batch.publishing
                ):
                    raise RuntimeError("SSD executor closed during admission")
            except BaseException:
                if not batch.published:
                    for ref in batch.refs[:acquired]:
                        self.pools.finish_io(ref, write=write, success=False)
                    staging.jobs -= acquired
                    staging.pages.difference_update(offsets)
                    release()
                else:
                    batch.abandoned = True
                    self.unpublished_refs += acquired
                    logger.exception("SSD batch publication uncertain, retaining refs")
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
                    pages = {}
                    outcomes = []
                    for index, (item, result) in enumerate(
                        zip(items, batch.results, strict=True)
                    ):
                        if result != Result.DONE:
                            outcomes.append(ItemOutcome(ItemResult.REJECTED))
                            continue
                        outcomes.append(None)
                        loc = replace(item.location, length=item.logical_bytes)
                        pages[index] = (
                            batch.refs[index],
                            CommitItem(item.key, loc, item.logical_bytes),
                        )
                    store.commit_written(
                        outcomes, pages, committed, report_unknown=True
                    )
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

    def _io(
        self, staging: Staging, item: Extent, write: bool, deadline: float | None
    ) -> None:
        if not write and deadline is not None and time.monotonic() >= deadline:
            raise ReadExpiredError("SSD read expired")
        n = round_up(item.logical_bytes, self.file.alignment.offset)
        with (
            memoryview(staging.mapping) as mapping,
            mapping[item.staging_offset : item.staging_offset + n] as view,
        ):
            transfer(
                self.file.fd,
                self.file.header_size + item.location.offset,
                view,
                self.file.alignment,
                write=write,
                deadline=None,
            )

    def _finish(self, batch, i, staging, write, done, result):
        with self.pools.io_lock:
            self.pools.finish_io(
                batch.refs[i], write=write, success=result == Result.DONE
            )
            staging.jobs -= 1
            batch.results[i] = result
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
