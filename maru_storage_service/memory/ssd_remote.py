# SPDX-License-Identifier: Apache-2.0
"""Node-owned staging pages and run-scoped SSD operations."""

import collections
import itertools
import mmap
import threading
import time
from dataclasses import dataclass, replace
from functools import partial

from maru_common.remote_protocol import (
    RemoteWriteDoneResponse,
    RoomLimit,
    StageAnswer,
    StageEnd,
    StageResponse,
    TransferEnd,
    UnstageEnd,
)
from maru_common.storage_types import (
    MAX_BATCH,
    ItemOutcome,
    ItemResult,
    PoolKind,
    StagePeer,
    Status,
)

from ..drivers.ssd_alignment import buffer_address
from ..drivers.ssd_extents import Extent, ExtentBatch
from ..drivers.ssd_io import Result
from ..peer_ops import peer_node


class Region:
    def __init__(self, size, page, hugepage):
        flags = mmap.MAP_SHARED | mmap.MAP_ANONYMOUS
        if hugepage:
            flags |= getattr(mmap, "MAP_HUGETLB", 0x40000)
        self.mapping = mmap.mmap(-1, size, flags=flags)
        self.free = collections.deque(range(0, size, page))
        self.jobs = 0

    def view(self, offset, n):
        return memoryview(self.mapping)[offset : offset + n]

    def job_started(self):
        self.jobs += 1

    def job_ended(self):
        self.jobs -= 1


@dataclass
class Lease:
    offset: int
    worker_seq: int
    reading: bool = True


class StagingRegions:
    """Mappings and reuse evidence survive memory node run replacement."""

    def __init__(self, config):
        self.page = config.page_size
        opts = config.top.options
        self.read = Region(opts["read_staging_size"], self.page, config.top.hugepage)
        self.write = Region(opts["write_staging_size"], self.page, config.top.hugepage)
        self.lock = threading.Lock()
        self.leases = {}
        self.exited = set()
        self.read_held = collections.Counter()
        self.write_kept = collections.Counter()
        self.metrics = collections.Counter()

    def stats(self):
        with self.lock:
            return {
                "read_held_bytes": {
                    node: n * self.page for node, n in self.read_held.items()
                },
                "write_kept_bytes": dict(self.write_kept),
                "stage_results": dict(self.metrics),
            }

    def close(self):
        self.read.mapping.close()
        self.write.mapping.close()

    def _release(self, owner, ident):
        leases = self.leases[owner]
        self.read.free.append(leases.pop(ident).offset)
        self.read_held[owner[0]] -= 1
        if not leases:
            del self.leases[owner]

    def unstage(self, node, request):
        owner = node, request.worker
        with self.lock:
            self.return_leases(owner, request.items)

    def return_leases(self, owner, items):
        """Apply completion evidence under the staging lock."""
        leases = self.leases.get(owner, {})
        for item in items:
            if item.end == UnstageEnd.NO_ANSWER:
                # A lease still reading has its answer discarded: that link closed
                self._release_unread(
                    owner,
                    [i for i, x in leases.items() if x.worker_seq == item.worker_seq],
                )
                continue
            ident = item.epoch, item.lease
            lease = leases.get(ident)
            if lease and not lease.reading and lease.offset == item.offset:
                self._release(owner, ident)
            else:
                self.metrics["unstage_ignored"] += 1

    def not_posted(self, owner, idents):
        """Release READY leases whose STAGE answer never went out: no READ
        can name them."""
        with self.lock:
            self._release_unread(owner, idents)

    def _release_unread(self, owner, idents):
        leases = self.leases.get(owner, {})
        for ident in idents:
            if ident in leases and not leases[ident].reading:
                self._release(owner, ident)
                self.metrics["not_posted"] += 1

    def reader_exit(self, node, worker):
        owner = node, worker
        with self.lock:
            self.exited.add(owner)
            for ident, lease in list(self.leases.get(owner, {}).items()):
                if not lease.reading:
                    self._release(owner, ident)


class ReadLeases:
    def __init__(self, regions, extents, epoch, registration, staging, opts):
        self.regions, self.extents, self.epoch = regions, extents, epoch
        self.timeout = opts["timeout_s"]
        self.limit = opts["peer_read_max_bytes"] // regions.page
        self.peer = StagePeer(
            staging,
            extents.file.info.pool_id,
            registration,
            MAX_BATCH,
            self.limit,
            extents.executor.max_items,
        )
        self.last_seq = {}
        self.number = 0

    def stage(self, origin, req, done):
        node = peer_node(origin)
        count = len(req.items)
        deadline = time.monotonic() + min(self.timeout, req.budget_ms / 1000)

        def refuse(status, reason):
            self.regions.metrics[reason] += 1
            return StageResponse(
                status, items=[StageAnswer(StageEnd.CANCELLED, reason=reason)] * count
            )

        if req.unstage:
            if not req.worker or len(req.unstage) > self.peer.max_frame_items:
                done(refuse(Status.REJECTED, "invalid_frame"))
                return
            with self.regions.lock:
                self.regions.return_leases((node, req.worker), req.unstage)
        with self.extents.pools.io_lock:
            if req.seq <= self.last_seq.get(origin, 0):
                raise ValueError("invalid STAGE sequence")
            self.last_seq[origin] = req.seq
            if (
                req.registration != self.peer.ssd_registration
                or req.budget_ms < 1
                or not req.worker
                or not 0 < count <= self.peer.max_frame_items
            ):
                reply = refuse(Status.REJECTED, "invalid_frame")
            else:
                reply = self._admit(node, req, deadline, done, refuse)
        if reply is not None:
            done(reply)

    def _admit(self, node, req, deadline, done, refuse):
        r = self.regions
        count = len(req.items)
        owner = node, req.worker
        with r.lock:
            if owner in r.exited:
                return refuse(Status.REJECTED, "reader_exited")
            admitted = min(
                count,
                self.limit - r.read_held[node],
                req.worker_pages - len(r.leases.get(owner, ())),
                len(r.read.free),
                self.extents.executor.room(),
                (1 << 64) - 1 - self.number,
            )
            if admitted <= 0:
                return refuse(Status.BUSY, "read_budget")
            offsets = list(itertools.islice(r.read.free, admitted))
        batch = ExtentBatch(
            tuple(
                Extent(i.key, i.location, off, i.location.length)
                for i, off in zip(req.items[:admitted], offsets, strict=True)
            ),
            r.read,
            write=False,
        )
        with self.extents.check_and_acquire(batch, "") as status:
            if status != "OK":
                return refuse(
                    Status.BUSY if status == "BUSY" else Status.REJECTED, status
                )
            with r.lock:
                if owner in r.exited:
                    return refuse(Status.REJECTED, "reader_exited")
                ids = []
                leases = r.leases.setdefault(owner, {})
                for expected in offsets:
                    self.number += 1
                    ident = self.epoch, self.number
                    ids.append(ident)
                    offset = r.read.free.popleft()
                    assert offset == expected
                    leases[ident] = Lease(offset, req.worker_seq)
                r.read_held[node] += admitted
            answers = [None] * admitted + [
                StageAnswer(StageEnd.CANCELLED, reason="read_budget")
            ] * (count - admitted)
            remaining = admitted

            def finished(index, result):
                nonlocal remaining
                with r.lock:
                    ident = ids[index]
                    lease = leases[ident]
                    lease.reading = False
                    if result == Result.DONE and owner not in r.exited:
                        answers[index] = StageAnswer(
                            StageEnd.READY, ident[1], lease.offset
                        )
                    else:
                        answers[index] = StageAnswer(
                            StageEnd.ERR if result == Result.ERR else StageEnd.CANCELLED
                        )
                        r._release(owner, ident)
                    remaining -= 1
                    last = remaining == 0
                if last:
                    ready = [
                        ident
                        for ident, a in zip(ids, answers, strict=False)
                        if a.end == StageEnd.READY
                    ]
                    release = partial(r.not_posted, owner, ready) if ready else None
                    done(StageResponse(Status.OK, items=answers), discarded=release)

            self.extents.post(batch, deadline=deadline, done=finished)


class WriteStaging:
    def __init__(self, regions, extents, pool_id, config, *, enabled):
        self.regions, self.extents, self.pool_id = regions, extents, pool_id
        self.pools = extents.pools
        self.page_size = regions.page
        self.enabled = enabled
        self.peer_limit = config.remote_server.peer_quarantine_max
        self.total_limit = config.remote_server.quarantine_max
        self.pairs = {}
        self.sequence = itertools.count(1)
        self.persisting_pages = 0

    def room(self, origin):
        r = self.regions
        with r.lock:
            if (
                r.write_kept[peer_node(origin)] >= self.peer_limit
                or r.write_kept.total() >= self.total_limit
            ):
                return 0, RoomLimit.QUARANTINE
            if not self.enabled:
                return 0, None
            available = len(r.write.free) * self.page_size
        return min(available, self.pools.credit_room(origin)), None

    def grant(self, origin, nbytes, *, unmapped_pools, remote=False, probe=False):
        if not self.enabled or self.pool_id in unmapped_pools:
            return [], "ineligible"
        with self.pools.io_lock, self.regions.lock:
            available = len(self.regions.write.free) * self.page_size
            if not available:
                return [], "stalled" if self.pools.ssd_stalled() else "staging"
            slots, cause = self.pools.grant(
                origin, min(available, nbytes), "ssd", remote=remote, probe=probe
            )
            if not probe and available < nbytes and cause is None:
                cause = "staging"
            credits = []
            for slot in slots:
                seq = next(self.sequence)
                credit = replace(
                    slot,
                    pool_id=self.pool_id,
                    kind=PoolKind.DRAM,
                    offset=self.regions.write.free.popleft(),
                    allocation_id=f"{self.pool_id}:{seq}",
                    generation=seq,
                )
                self.pairs[credit] = origin, slot
                credits.append(credit)
            return credits, cause

    def _return(self, origin, credit, keep):
        with self.pools.io_lock:
            pair = self.pairs.get(credit)
            if pair is None or pair[0] != origin:
                return False
            if not self.pools.abort(origin, pair[1])[0]:
                return False
            del self.pairs[credit]
            with self.regions.lock:
                if keep:
                    self.regions.write_kept[peer_node(origin)] += self.page_size
                else:
                    self.regions.write.free.append(credit.offset)
            return True

    def abort(self, origin, credit):
        return self._return(origin, credit, False), ""

    def quarantine_credit(self, origin, credit, tag):
        return credit if self._return(origin, credit, True) else None

    def release_quarantine(self, tag):
        return 0

    def forget_holder(self, origin):
        self.pools.forget_holder(origin)

    def persist(self, store, origin, entry, items, outcomes, owns, done):
        """Admit DONE once while PeerOps owns the domain lock."""
        seen = collections.Counter(i.location for i in items)
        indexes = []
        extents = []
        with self.pools.io_lock:
            for index, i in enumerate(items):
                if not owns(entry, i.location):
                    continue
                if i.end == TransferEnd.UNKNOWN:
                    outcomes[index] = ItemOutcome(ItemResult.OK)
                elif (
                    i.end == TransferEnd.DONE
                    and seen[i.location] == 1
                    and 0 < i.logical_bytes <= self.page_size
                ):
                    indexes.append(index)
                    extents.append(
                        Extent(
                            i.key,
                            self.pairs[i.location][1],
                            i.location.offset,
                            i.logical_bytes,
                        )
                    )
            batch = ExtentBatch(
                tuple(extents), self.regions.write, write=True, zero_tail=True
            )
            with self.extents.check_and_acquire(batch, origin) as status:
                if status != "OK":
                    consumed = []
                    for index in indexes if status != "REJECTED" else ():
                        credit = items[index].location
                        if not self._return(origin, credit, False):
                            continue
                        consumed.append(index)
                        del entry.credits[
                            (credit.pool_id, credit.offset, credit.generation)
                        ]
                    return RemoteWriteDoneResponse(
                        Status.OK,
                        items=outcomes,
                        consumed=consumed,
                    )
                for index in indexes:
                    credit = items[index].location
                    del entry.credits[
                        (credit.pool_id, credit.offset, credit.generation)
                    ]
                    del self.pairs[credit]
                remaining = len(indexes)
                self.persisting_pages += remaining

                def committed(results):
                    if results is None:
                        done(None)
                    else:
                        for index, result in zip(indexes, results, strict=True):
                            outcomes[index] = result
                        done(
                            RemoteWriteDoneResponse(
                                Status.OK, items=outcomes, consumed=indexes
                            )
                        )

                def finished(index, result):
                    nonlocal remaining
                    with self.pools.io_lock:
                        if batch.abandoned:
                            return
                        with self.regions.lock:
                            self.regions.write.free.append(
                                extents[index].staging_offset
                            )
                        self.pools.grant_changes.changed(("space", self.page_size))
                        self.persisting_pages -= 1
                        remaining -= 1
                        last = remaining == 0
                    if last:
                        batch.commit(store, committed)

                try:
                    self.extents.post(batch, deadline=None, done=finished)
                except Exception:
                    batch.published = batch.abandoned = True
                    self.persisting_pages -= remaining
                    with self.regions.lock:
                        self.regions.write_kept[peer_node(origin)] += (
                            remaining * self.page_size
                        )
                    return "uncertain"


def check_alignment(regions, alignment):
    for region in (regions.read, regions.write):
        with memoryview(region.mapping) as view:
            if buffer_address(view) % alignment:
                raise ValueError("unaligned SSD staging region")
