# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""SSD slot admission, direct I/O and handoff of completed writes."""

import collections
import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import partial
from typing import TYPE_CHECKING, Protocol

from maru_common.protocol import CommitItem
from maru_common.storage_types import ItemOutcome, ItemResult, Key, Location

from ..page_table import PageRef
from .ssd_alignment import round_up
from .ssd_io import Job, ReadExpiredError, Result, transfer

if TYPE_CHECKING:
    from .ssd import SsdDrain, SsdRunFile


class ExtentBuffer(Protocol):
    """view returns exactly n aligned bytes. Job holds change under io_lock."""

    def view(self, offset: int, n: int) -> memoryview: ...
    def job_started(self) -> None: ...
    def job_ended(self) -> None: ...


@dataclass(frozen=True)
class Extent:
    key: Key
    location: Location
    staging_offset: int
    logical_bytes: int

    def written_location(self) -> Location:
        return replace(self.location, length=self.logical_bytes)


class ExtentBatch:
    """One submission and its item results in request order."""

    def __init__(
        self,
        items: tuple[Extent, ...],
        buffer: ExtentBuffer,
        *,
        write: bool,
        zero_tail: bool = False,
    ):
        self.items = items
        self.buffer = buffer
        self.zero_tail = zero_tail
        self.write = write
        self.refs: list[PageRef] = []
        self.results: list[Result | None] = [None] * len(items)
        self.published = False
        self.abandoned = False

    def publishing(self) -> None:
        self.published = True

    def commit(self, store, done: Callable) -> None:
        """Hand successful PENDING slots to COMMIT in request order."""
        pages = {}
        outcomes = []
        for index, (item, ref, result) in enumerate(
            zip(self.items, self.refs, self.results, strict=True)
        ):
            if result == Result.DONE:
                outcomes.append(None)
                pages[index] = (
                    ref,
                    CommitItem(item.key, item.written_location(), item.logical_bytes),
                )
            else:
                outcomes.append(ItemOutcome(ItemResult.REJECTED))
        store.commit_written(outcomes, pages, done, on_unknown=lambda: done(None))


class SsdExtents:
    def __init__(self, file: "SsdRunFile", drain: "SsdDrain"):
        self.file, self.pools, self.executor = file, drain.pools, drain.executor
        self.pools.ssd_persist_slots = self.executor.max_writes
        self.closed = False
        self.unpublished_refs = 0

    def stop(self) -> None:
        with self.pools.io_lock:
            self.closed = True
        self.executor.stop()

    def _checked_refs(self, batch: ExtentBatch, holder: str) -> list[PageRef]:
        info = self.file.info
        refs = []
        for item in batch.items:
            loc = item.location
            if (
                loc.pool_id != info.pool_id
                or not 0 < item.logical_bytes <= loc.length <= info.page_size
                or (not batch.write and item.logical_bytes != loc.length)
            ):
                return []
            ref = self.pools.check_ssd_slot(holder, loc, item.key, batch.write)
            if ref is None:
                return []
            refs.append(ref)
        return refs

    @contextmanager
    def check_and_acquire(
        self, batch: ExtentBatch, holder: str, *, has_budget: bool = True
    ) -> Iterator[str]:
        """Hold io_lock across this scope. On OK, reserve role resources and post once."""
        if self.closed:
            yield "CANCELLED"
            return
        refs = self._checked_refs(batch, holder)
        if not refs or (batch.write and len(set(refs)) != len(refs)):
            yield "REJECTED"
            return
        if not has_budget or (
            not batch.write and not self.executor.has_room(len(refs))
        ):
            yield "BUSY"
            return
        holds = 0
        try:
            for item, ref in zip(batch.items, refs, strict=True):
                loc = item.written_location() if batch.write else None
                self.pools.acquire_io(ref, loc, item.key)
                batch.refs.append(ref)
                batch.buffer.job_started()
                holds += 1
            yield "OK"
        except BaseException:
            if batch.published:
                batch.abandoned = True
                self.unpublished_refs += len(batch.refs)
                logging.getLogger(__name__).exception(
                    "SSD batch publication uncertain, retaining refs"
                )
            raise
        finally:
            if not batch.published:
                for ref in batch.refs:
                    self.pools.finish_io(ref, write=batch.write, success=False)
                for _ in range(holds):
                    batch.buffer.job_ended()

    def post(
        self,
        batch: ExtentBatch,
        *,
        deadline: float | None,
        done: Callable[[int, Result], None],
    ) -> None:
        """Publish the acquired batch. Each job calls done outside io_lock."""
        jobs = collections.deque(
            Job(
                partial(self._io, batch, item, deadline),
                partial(self.finish, batch, i, done),
            )
            for i, item in enumerate(batch.items)
        )
        if not self.executor.submit_batch(
            jobs, write=batch.write, publishing=batch.publishing
        ):
            raise RuntimeError("SSD executor closed during admission")

    def _io(self, batch, item, deadline):
        buffer, write = batch.buffer, batch.write
        if not write and deadline is not None and time.monotonic() >= deadline:
            raise ReadExpiredError("SSD read expired")
        n = round_up(item.logical_bytes, self.file.alignment.offset)
        with buffer.view(item.staging_offset, n) as view:
            if batch.zero_tail and n > item.logical_bytes:
                view[item.logical_bytes :] = bytes(n - item.logical_bytes)
            transfer(
                self.file.fd,
                self.file.header_size + item.location.offset,
                view,
                self.file.alignment,
                write=write,
                deadline=None,
            )

    def finish(self, batch, index, done, result):
        with self.pools.io_lock:
            self.pools.finish_io(
                batch.refs[index], write=batch.write, success=result == Result.DONE
            )
            batch.buffer.job_ended()
            batch.results[index] = result
        done(index, result)
