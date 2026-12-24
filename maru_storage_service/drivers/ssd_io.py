# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Synchronous direct I/O and its bounded service queue."""

import collections
import errno
import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from .ssd_alignment import DioAlignment, buffer_address

logger = logging.getLogger(__name__)
MAX_RUNNING_WRITES = 2


class ReadExpiredError(TimeoutError):
    pass


def transfer(
    fd: int,
    offset: int,
    view: memoryview,
    alignment: DioAlignment,
    *,
    write: bool,
    deadline: float | None = None,
) -> None:
    if (
        not view.c_contiguous
        or view.itemsize != 1
        or not len(view)
        or buffer_address(view) % alignment.memory
        or offset < 0
        or offset % alignment.offset
        or len(view) % alignment.offset
    ):
        raise ValueError("unaligned SSD extent")
    cursor = high_water = rewinds = stalls = 0
    syscall = os.pwritev if write else os.preadv
    while cursor < len(view):
        if deadline is not None and time.monotonic() >= deadline:
            raise ReadExpiredError("SSD I/O deadline expired")
        try:
            with view[cursor:] as tail:
                count = syscall(fd, [tail], offset + cursor)
        except OSError as e:
            if e.errno == errno.EINTR:
                continue
            raise
        if not 0 < count <= len(view) - cursor:
            raise OSError(errno.EIO, "short SSD extent or EOF")
        end = cursor + count
        if end == len(view):
            return
        stalls = stalls + 1 if end <= high_water else 0
        high_water = max(high_water, end)
        cursor = end // alignment.step * alignment.step
        rewinds += cursor != end
        if stalls >= 2 or rewinds > 3:
            raise OSError(errno.EIO, "short SSD I/O lost alignment")


class Result(StrEnum):
    DONE = "DONE"
    ERR = "ERR"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True)
class Job:
    run: Callable[[], None]
    finish: Callable[[Result], None]


class SsdExecutor:
    def __init__(
        self,
        threads: int,
        max_items: int | None = None,
        *,
        max_writes: int | None = None,
    ):
        if max_items is None:
            max_items = 4 * threads
        if max_writes is None:
            max_writes = max_items
        if min(threads, max_items, max_writes) < 1:
            raise ValueError("invalid SSD executor size")
        self._threads = min(threads, max_items)
        self._read_lanes = max(1, self._threads - MAX_RUNNING_WRITES)
        self.max_items = max_items
        self.max_writes = max_writes
        self._live_writes = 0
        self._cv = threading.Condition()
        self._reads: collections.deque[collections.deque[Job]] = collections.deque()
        self._writes: collections.deque[collections.deque[Job]] = collections.deque()
        self._running_reads = self._running_writes = self._read_streak = self._live = 0
        self._finishing = 0
        self._closed = False
        self._started = False
        self.on_drained: Callable[[], None] | None = None

    def start(self) -> None:
        with self._cv:
            if self._started or self._closed:
                raise RuntimeError("SSD executor already started or closed")
            self._started = True
        try:
            for i in range(self._threads):
                threading.Thread(
                    target=self._worker, name=f"ssd-io-{i}", daemon=True
                ).start()
        except BaseException:
            self.stop()
            raise

    @property
    def live(self) -> int:
        with self._cv:
            return self._live

    @property
    def drained(self) -> bool:
        with self._cv:
            return self._closed and self._live == 0 and self._finishing == 0

    def _notify_drained(self):
        if self.on_drained is not None and self.drained:
            self.on_drained()

    def room(self, *, write: bool = False) -> int:
        with self._cv:
            if not self._started or self._closed:
                return 0
            if write:
                return self.max_writes - self._live_writes
            return self.max_items - (self._live - self._live_writes)

    def has_room(self, count: int, *, write: bool = False) -> bool:
        return 0 < count <= self.room(write=write)

    def submit_batch(
        self,
        jobs: collections.deque[Job],
        *,
        write: bool,
        publishing: Callable[[], None],
    ) -> bool:
        """Transfer the entire deque to the executor in one append."""
        with self._cv:
            if not jobs or not self.has_room(len(jobs), write=write):
                return False
            queue = self._writes if write else self._reads
            self._live += len(jobs)
            if write:
                self._live_writes += len(jobs)
            publishing()
            queue.append(jobs)
            self._cv.notify_all()
            return True

    def stop(self) -> None:
        with self._cv:
            self._closed = True
            reads, writes = self._reads, self._writes
            self._reads, self._writes = collections.deque(), collections.deque()
            self._cv.notify_all()
        for queue, write in ((reads, False), (writes, True)):
            for batch in queue:
                for job in batch:
                    self._finish(job, Result.CANCELLED, write, running=False)
        self._notify_drained()

    def _worker(self) -> None:
        while True:
            with self._cv:
                while not self._closed:
                    can_write = (
                        bool(self._writes) and self._running_writes < MAX_RUNNING_WRITES
                    )
                    write = can_write and (
                        not self._reads
                        or self._read_streak >= 8
                        or self._running_reads >= self._read_lanes
                    )
                    queue = self._writes if write else self._reads
                    if queue:
                        job = queue[0].popleft()
                        if not queue[0]:
                            queue.popleft()
                        if write:
                            self._running_writes += 1
                            self._read_streak = 0
                        else:
                            self._running_reads += 1
                            self._read_streak = (
                                self._read_streak + 1 if self._writes else 0
                            )
                        break
                    self._cv.wait()
                else:
                    return
            try:
                job.run()
                result = Result.DONE
            except ReadExpiredError:
                result = Result.CANCELLED
            except Exception:
                logger.warning("SSD extent failed", exc_info=True)
                result = Result.ERR
            self._finish(job, result, write)

    def _finish(self, job: Job, result: Result, write: bool, *, running=True) -> None:
        with self._cv:
            self._live -= 1
            self._live_writes -= write
            self._finishing += 1
            self._running_reads -= running and not write
            self._running_writes -= running and write
            self._cv.notify_all()
        try:
            job.finish(result)
        except Exception:
            logger.exception("SSD completion failed")
        finally:
            with self._cv:
                self._finishing -= 1
                self._cv.notify_all()
            if self._closed:
                self._notify_drained()
