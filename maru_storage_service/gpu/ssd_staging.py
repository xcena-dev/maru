# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Connection-private staging and its node-wide admission budget."""

import fcntl
import logging
import mmap
import os
import threading
import uuid
from collections import Counter
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from maru_common.memfd import F_ADD_SEALS, SIZE_SEALS
from maru_common.node_protocol import process_start_time
from maru_common.storage_types import Status

from ..drivers.dram import _meminfo
from ..drivers.ssd_alignment import buffer_address
from ..pool_manager import PoolManager
from .peer_watcher import PeerWatcher
from .worker_registry import AttachRefusal


@cache
def _warn_missing_cgroup() -> None:
    logging.getLogger(__name__).warning("memory cgroup is hidden, using MemAvailable")


class StagingBusyError(RuntimeError):
    pass


@dataclass(frozen=True)
class Owner:
    incarnation: str
    pid: int
    start: int
    identity: object = None


@dataclass
class Entry:
    owner: Owner
    seq: int
    size: int
    service: bool
    worker: bool
    staging: "Staging | None" = None
    prior: bool = False


def available_memory() -> int:
    available = _meminfo().get("MemAvailable", 0)
    try:
        groups = Path("/proc/self/cgroup").read_text().splitlines()
    except FileNotFoundError:
        _warn_missing_cgroup()
        return available
    group = next((s[3:] for s in groups if s.startswith("0::")), None)
    if group is not None:
        root = Path("/sys/fs/cgroup")
        path = root / group.lstrip("/")
        if ".." in path.parts or not path.is_dir():
            _warn_missing_cgroup()
            return available
        while path.is_relative_to(root):
            limit = path / "memory.max"
            if limit.exists() and (value := limit.read_text().strip()) != "max":
                available = min(
                    available, int(value) - int((path / "memory.current").read_text())
                )
            path = path.parent
    return available


class Staging:
    def __init__(
        self,
        ledger: "StagingLedger",
        pools: PoolManager,
        owner: Owner,
        ident: str,
        seq: int,
        size: int,
        fd: int,
        mapping: mmap.mmap,
    ):
        self.ledger, self.pools, self.owner = ledger, pools, owner
        self.id, self.seq, self.size = ident, seq, size
        self.fd, self.mapping = fd, mapping
        self.pages: set[int] = set()
        self.jobs = 0
        self.last_op = 0
        self.retired = False
        self._releasing = False

    def view(self, offset: int, n: int) -> memoryview:
        with memoryview(self.mapping) as mapping:
            return mapping[offset : offset + n]

    def job_started(self) -> None:
        self.jobs += 1

    def job_ended(self) -> None:
        self.jobs -= 1

    def sent(self) -> None:
        """Drop the delivery fd after sendmsg returns, including a failed send."""
        with self.pools.io_lock:
            if self.fd >= 0:
                os.close(self.fd)
                self.fd = -1
        self.release_if_idle()

    def retire(self) -> None:
        with self.pools.io_lock:
            self.retired = True
        self.release_if_idle()

    def release_if_idle(self) -> None:
        with self.pools.io_lock:
            if self._releasing or not self.retired or self.jobs or self.fd >= 0:
                return
            self._releasing = True
        self.mapping.close()
        self.ledger.released(self.id)


class StagingLedger:
    def __init__(self):
        self._lock = threading.Lock()
        self._reports = threading.Lock()
        self._allocate = threading.Lock()
        self._busy = Counter()
        self._entries: dict[str, Entry] = {}
        self._owners: dict[str, tuple[Owner, int]] = {}
        self._watcher: PeerWatcher | None = None

    @property
    def used(self) -> int:
        with self._lock:
            return sum(entry.size for entry in self._entries.values())

    def refused(self, reason):
        with self._lock:
            self._busy[reason] += 1

    def stats(self):
        with self._lock:
            entries = self._entries.values()
            live = sum(
                e.size
                for e in entries
                if e.service and (not e.staging or not e.staging.retired)
            )
            prior = sum(e.size for e in entries if e.prior)
            return {
                "ssd_staging_live_bytes": live,
                "ssd_staging_retired_bytes": sum(e.size for e in entries)
                - live
                - prior,
                "ssd_staging_prior_process_bytes": prior,
                "ssd_attach_busy": dict(self._busy),
            }

    def released(self, ident: str) -> None:
        with self._lock:
            entry = self._entries[ident]
            entry.service = False
            entry.staging = None
            if not entry.worker:
                del self._entries[ident]

    def worker_unmapped(self, incarnation: str, idents: list[str]) -> None:
        """The worker unmapped these stagings for good: each charge goes once
        the service has released its side too."""
        with self._lock:
            for ident in idents:
                entry = self._entries.get(ident)
                if entry is not None and entry.owner.incarnation == incarnation:
                    entry.worker = False
                    if not entry.service:
                        del self._entries[ident]

    def _exited(self, incarnation: str) -> None:
        retired = []
        with self._reports, self._lock:
            self._owners.pop(incarnation, None)
            for ident, entry in list(self._entries.items()):
                if entry.owner.incarnation == incarnation:
                    entry.worker = False
                    if entry.staging is not None:
                        retired.append(entry.staging)
                    if not entry.service:
                        del self._entries[ident]

        for staging in retired:
            staging.retire()

    def _report(self, owner: Owner, seq: int, mapped: dict[str, int]) -> list[Staging]:
        # A pidfd exit cannot overtake its first report.
        with self._reports:
            previous = self._owners.get(owner.incarnation)
            if seq <= 0 or (previous and (previous[0] != owner or previous[1] >= seq)):
                raise ValueError("invalid SSD owner or stale ATTACH")
            with self._lock:
                for ident, size in mapped.items():
                    entry = self._entries.get(ident)
                    if (
                        not ident
                        or size <= 0
                        or (entry and (entry.owner != owner or entry.size != size))
                    ):
                        raise ValueError("invalid SSD mapping report")
            if self._watcher is None:
                self._watcher = PeerWatcher("ssd-staging-pidfds")
                self._watcher.start(self._exited)
            if (
                not previous
                and self._watcher.watch(owner.incarnation, owner.pid, owner.start)
                is not True
            ):
                raise StagingBusyError("cannot watch SSD staging owner")
            with self._lock:
                self._owners[owner.incarnation] = (owner, seq)
                old = []
                for ident, entry in list(self._entries.items()):
                    if entry.owner == owner and entry.seq < seq:
                        if entry.staging:
                            old.append(entry.staging)
                        entry.worker = ident in mapped
                        if not entry.worker and not entry.service:
                            del self._entries[ident]
                for ident, size in mapped.items():
                    self._entries.setdefault(
                        ident, Entry(owner, seq - 1, size, False, True, prior=True)
                    )
                return old

    def attach(
        self,
        pools: PoolManager,
        owner: Owner,
        peer_pid: int,
        seq: int,
        mapped: dict[str, int],
        *,
        size: int,
        limit: int | None,
        alignment: int,
        hugepage: bool = False,
    ) -> Staging:
        if owner.pid != peer_pid or process_start_time(peer_pid) != owner.start:
            raise ValueError("SSD peer identity mismatch")
        if (
            size <= 0
            or size % pools.page_size
            or alignment <= 0
            or pools.page_size % alignment
        ):
            raise ValueError("invalid staging geometry")
        old = self._report(owner, seq, mapped)
        for staging in old:
            staging.retire()
        ident = uuid.uuid4().hex
        with self._lock:
            if self._owners.get(owner.incarnation) != (owner, seq):
                raise ValueError("stale SSD ATTACH")
            if (
                limit is not None
                and sum(e.size for e in self._entries.values()) + size > limit
            ):
                if mapped:
                    raise StagingBusyError("SSD staging byte limit (retired_export)")
                raise StagingBusyError("SSD staging byte limit")
            self._entries[ident] = Entry(owner, seq, size, True, True)
        try:
            staging = self._create(pools, owner, ident, seq, size, alignment, hugepage)
            with self._lock:
                if self._owners.get(owner.incarnation) == (owner, seq):
                    self._entries[ident].staging = staging
                    return staging
            staging.sent()
            staging.retire()
            raise ValueError("stale SSD ATTACH")
        except BaseException:
            with self._lock:
                self._entries.pop(ident, None)
            raise

    def install(self, staging, attach):
        with self._reports:
            if self._owners.get(staging.owner.incarnation) != (
                staging.owner,
                staging.seq,
            ):
                return AttachRefusal(Status.BUSY, "stale SSD ATTACH")
            return attach()

    def undelivered(self, staging):
        with self._lock:
            entry = self._entries.get(staging.id)
            if entry:
                entry.worker = False
        staging.retire()

    def _create(self, pools, owner, ident, seq, size, alignment, hugepage) -> Staging:
        try:
            flags = os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING
            if hugepage:
                flags |= os.MFD_HUGETLB
            fd = os.memfd_create("maru-staging-" + ident, flags)
            try:
                with self._allocate:
                    if available_memory() < size:
                        raise StagingBusyError("insufficient staging memory")
                    os.posix_fallocate(fd, 0, size)
                fcntl.fcntl(fd, F_ADD_SEALS, SIZE_SEALS)
                mapping = mmap.mmap(fd, size, flags=mmap.MAP_SHARED | mmap.MAP_POPULATE)
                try:
                    with memoryview(mapping) as view:
                        if buffer_address(view) % alignment:
                            raise ValueError("unaligned staging mapping")
                    return Staging(self, pools, owner, ident, seq, size, fd, mapping)
                except BaseException:
                    mapping.close()
                    raise
            except BaseException:
                os.close(fd)
                raise
        except (OSError, MemoryError) as exc:
            raise StagingBusyError("SSD staging allocation failed") from exc

    def close(self) -> None:
        if self._watcher is not None:
            self._watcher.stop()
