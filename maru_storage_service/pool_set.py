# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Prepare backing extents and assign them to requested page sizes."""

import logging
import threading
import time
from collections import deque

from maru_common.storage_types import MAX_POOLS_PER_NODE

logger = logging.getLogger(__name__)

ALLOCATION_RETRY_S = 1.0
MAX_ALLOCATION_RETRY_S = 30.0


class _Backoff:
    def __init__(self):
        self.reset()

    def reset(self):
        self.until = 0.0
        self.delay = ALLOCATION_RETRY_S

    def fail(self, reason):
        logger.warning("pool growth failed (%s), retry in %g s", reason, self.delay)
        self.until = time.monotonic() + self.delay
        self.delay = min(2 * self.delay, MAX_ALLOCATION_RETRY_S)


class PoolSet:
    def __init__(self, run, tier):
        self.run = run
        self.tier = tier
        self._cv = threading.Condition()
        self._ready = deque()
        self._preparing = False
        self._requests = {}
        # Requested strides that may take back an idle pool of another stride
        self._reclaims = set()
        # Pools taken back that a worker may still map, or MaruServer still lists
        self._parked = []
        # When writers waiting on a failed attempt ask again (its backoff ends)
        self._retry_at = None
        # A drained pool to register again for another stride: (pool_id,
        # registration, stride), from the evictor
        self._handover = None
        # Peer rows held for publications under way (a memory node)
        self._rows_held = 0
        self._rows_warned = False
        self._busy = None
        self._stopped = False
        self._prepare_backoff = _Backoff()
        self._assign_backoff = _Backoff()
        self._mappings = []
        self._threads = (
            threading.Thread(
                target=self._prepare_extents, name="maru-pool-prepare", daemon=True
            ),
            threading.Thread(target=self._work, name="maru-pool-add", daemon=True),
        )

    def start(self):
        for thread in self._threads:
            thread.start()

    def _has_capacity(self):
        return (
            self.tier.owned_count < MAX_POOLS_PER_NODE
            and self.tier.owned_bytes + self.tier.extent <= self.tier.tier.size
        )

    def capacity_changed(self):
        with self._cv:
            self._cv.notify_all()

    def _fresh(self, now):
        """Caller holds _cv: an extent is ready or on its way."""
        return (
            bool(self._ready)
            or self._preparing
            or (self._has_capacity() and now >= self._prepare_backoff.until)
        )

    def _row_free(self):
        """Caller holds _cv. A memory node publishes each registration of a
        pool as one more peer row, at most MAX_POOLS_PER_NODE in a run."""
        if self.run.config.role != "memory":
            return True
        if self.run.role.peer_rows() + self._rows_held < MAX_POOLS_PER_NODE:
            return True
        if not self._rows_warned:
            self._rows_warned = True
            logger.warning("no peer row left in this run: no pool is added again")
        return False

    def reserve_row(self):
        """Hold a peer row for a hand-over; False if none is left."""
        with self._cv:
            if not self._row_free():
                return False
            self._rows_held += 1
            return True

    def release_row(self):
        with self._cv:
            self._rows_held -= 1

    def _reclaimable(self, stride):
        """Never under _cv: grant() takes the PoolManager lock, then _cv."""
        return self.run.pool_reclaim and (
            bool(self._parked) or self.run.pools.reclaimable(self.tier.name, stride)
        )

    def can_grow(self, stride, reclaim=None):
        """``reclaim``: _reclaimable(stride), when the caller holds _cv."""
        if reclaim is None:
            reclaim = self._reclaimable(stride)
        with self._cv:
            now = time.monotonic()
            return (
                not self._stopped
                and stride <= self.tier.extent
                and now >= self._assign_backoff.until
                and (
                    self._busy == stride
                    or ((self._fresh(now) or reclaim) and self._row_free())
                )
            )

    def short_of_space(self, stride):
        """No extent can come for ``stride`` though one could be assigned:
        none ready, on its way or idle to take back, while pools can be
        registered again and nothing else stops it (a stop, a backoff, a
        stride larger than an extent, no peer row)."""
        reclaim = self._reclaimable(stride)
        with self._cv:
            return (
                self.run.pool_reclaim
                and not reclaim
                and not self._stopped
                and stride <= self.tier.extent
                and time.monotonic() >= self._assign_backoff.until
                and self._busy != stride
                and self._handover is None
                and not self._ready
                and not self._preparing
                and not self._has_capacity()
                and self._row_free()
            )

    def hand_over(self, pool_id, registration, stride):
        """Register the drained pool ``pool_id`` (closed, every page FREE,
        at ``registration``) again for ``stride`` on the pool thread; the
        peer row held for it goes with it."""
        with self._cv:
            self._handover = (pool_id, registration, stride)
            self._cv.notify_all()

    def handing_over(self, stride):
        """A drained pool waits for the pool thread to register it for
        ``stride``."""
        with self._cv:
            return self._handover is not None and self._handover[2] == stride

    def request(self, stride, pages):
        reclaim = self._reclaimable(stride)
        with self._cv:
            if not self.can_grow(stride, reclaim):
                return False
            if self._busy != stride or self.run.config.role == "gpu":
                self._requests[stride] = max(pages, self._requests.get(stride, 0))
                if reclaim and not self._fresh(time.monotonic()):
                    self._reclaims.add(stride)
                self._cv.notify_all()
            return True

    def assign_ready(self, stride, pages):
        """Register up to the startup target from already prepared extents."""
        with self._cv:
            ready = len(self._ready)
        for _ in range(ready):
            if self.run.pools.grade_room(self.tier.name, stride) >= pages:
                break
            with self._cv:
                if self._busy or not self._ready or not self.can_grow(stride, False):
                    break
                self._busy = stride
                pool = self._ready.popleft()
            try:
                self._assign(pool, stride)
            except Exception as exc:
                with self._cv:
                    self._assign_backoff.fail(exc)
                break
            finally:
                with self._cv:
                    self._busy = None
                    self._cv.notify_all()

    def _prepare_extents(self):
        while True:
            with self._cv:
                self._cv.wait_for(
                    lambda: (
                        self._stopped
                        or (
                            self._has_capacity()
                            and self._busy is None
                            and not (self._requests and self._ready)
                        )
                    )
                )
                if self._stopped:
                    return
                delay = self._prepare_backoff.until - time.monotonic()
                if delay > 0:
                    self._cv.wait(delay)
                    continue
                self._preparing = True
            try:
                pool = self.tier.allocate()
                if pool is None:
                    raise RuntimeError("no extent available")
                self.prepare(pool)
            except Exception as exc:
                with self._cv:
                    self._prepare_backoff.fail(exc)
                self.run.store.wake_eviction()
            else:
                with self._cv:
                    self._ready.append(pool)
                    self._prepare_backoff.reset()
                if self.run.config.role == "gpu":
                    self.run.pools.notify_room()
            finally:
                with self._cv:
                    self._preparing = False
                    waiting = list(self._requests)
                    self._cv.notify_all()
                if self.run.config.role == "memory":
                    self.run.pools.grant_changes.changed(
                        *(("growth", s) for s in waiting)
                    )

    def _next(self):
        """Caller holds _cv: the requested stride to serve now, if any."""
        if self._busy:
            return None
        if self._handover is not None:
            return self._handover[2]
        for stride in self._requests:
            if self._ready or stride in self._reclaims:
                return stride
        return None

    def _work(self):
        while True:
            with self._cv:
                timeout = None
                if self._retry_at is not None:
                    timeout = max(0.0, self._retry_at - time.monotonic())
                served = self._cv.wait_for(
                    lambda: self._stopped or self._next() is not None, timeout
                )
                if self._stopped:
                    return
                if served:
                    stride = self._next()
                    handover, self._handover = self._handover, None
                    rowed = handover is not None or self._row_free()
                    if handover is None:
                        need = self._requests.pop(stride)
                        reclaim = stride in self._reclaims and not self._ready
                        self._reclaims.discard(stride)
                        self._rows_held += rowed
                    self._busy = stride
                self._retry_at = None
            if not served:
                # Their next CREDIT tries again; a parked pool's unmap is checked first
                self.run.pools.notify_room()
                continue
            try:
                if handover is not None:
                    self._hand_over_now(*handover)
                elif rowed and self.run.pools.grade_room(self.tier.name, stride) < need:
                    if reclaim:
                        self._take_back(stride)
                    with self._cv:
                        pool = self._ready.popleft() if self._ready else None
                    if pool is not None:
                        self._assign(pool, stride)
                        with self._cv:
                            self._assign_backoff.reset()
            except Exception as exc:
                with self._cv:
                    self._assign_backoff.fail(exc)
                    waiting = list(self._requests)
                    self._requests.clear()
                    self._reclaims.clear()
                    self._retry_at = self._assign_backoff.until
                self.run.pools.grant_changes.changed(*(("growth", s) for s in waiting))
                self.run.store.wake_eviction()
            finally:
                with self._cv:
                    self._busy = None
                    self._rows_held -= rowed
                    self._cv.notify_all()

                if self.run.config.role == "memory":
                    with self._cv:
                        waiting = [stride, *self._requests]
                    self.run.pools.grant_changes.changed(
                        *(("growth", s) for s in waiting)
                    )

    def _assign(self, pool, stride):
        self.tier.assign(pool, stride)
        info = pool.info()
        reg = self.run.server.add_pool(info, getattr(pool, "released_pool", ""))
        if self.run.wait(0):
            return
        self.run.pool_registrations[pool.pool_id] = reg
        self.run.role.publish_pool(pool, reg)
        self.run.pools.add_pool(info, tier=self.tier.name, registration=reg)

    def _take_back(self, stride):
        """Return an idle pool of another stride to _ready (see _release)."""
        if self._parked:
            pool = self._parked.pop(0)
        else:
            pool_id = self.run.pools.take_back(
                self.tier.name, stride, self.run.role.retire_pool
            )
            if pool_id is None:
                return
            pool = next(p for p in self.tier.pools if p.pool_id == pool_id)
        old = self._release(pool)
        with self._cv:
            self._ready.append(pool)
        logger.info(
            "pool %s of %d-byte pages taken back for %d", pool.pool_id, old, stride
        )

    def _hand_over_now(self, pool_id, registration, stride):
        """Register the drained pool again for ``stride``: REMOVE at its old
        registration, then ADD and publish. Once REMOVE is confirmed, a
        failure keeps the extent and its mapping, opens no credit and ends
        the run."""
        pool = next((p for p in self.tier.pools if p.pool_id == pool_id), None)
        if pool is None or self.run.pool_registrations.get(pool_id) != registration:
            raise RuntimeError(f"pool {pool_id} left registration {registration}")
        self._unlist(pool)
        try:
            old = self._forget(pool)
            self._assign(pool, stride)
        except BaseException as exc:
            self.run.store.end_run(
                f"pool {pool_id} not registered again for {stride}-byte pages: {exc}"
            )
            raise
        logger.info("pool %s of %d-byte pages handed over to %d", pool_id, old, stride)

    def _release(self, pool):
        """Make a disabled pool whose pages are all FREE an extent again,
        once no worker maps it and MaruServer no longer lists it; its old
        page size. Not done yet (a worker did not unmap in time, MaruServer
        did not answer): parked and tried again."""
        self._unlist(pool)
        return self._forget(pool)

    def _unlist(self, pool):
        """Unmap ``pool`` from the workers and REMOVE it from MaruServer;
        parked when either is not confirmed."""
        try:
            done = self.run.store.unmap_pools(
                [(pool.pool_id, pool.pool_generation)],
                self.run.unmap_timeout_s,
                lambda: self._stopped,
            )
            if pool.pool_id not in done:
                raise RuntimeError(f"a worker still maps {pool.pool_id}")
            self.run.server.remove_pool(
                pool.pool_id, self.run.pool_registrations[pool.pool_id]
            )
        except BaseException:
            self._parked.append(pool)
            raise

    def _forget(self, pool):
        """Drop a REMOVEd pool from this run; its old page size."""
        del self.run.pool_registrations[pool.pool_id]
        self.run.pools.remove_pool(pool.pool_id)
        old = pool.page_size
        self.tier.unassign(pool)
        return old

    def prepare(self, pool):
        if self.run.config.role == "memory":
            self.run.role.prepare_pool(self.tier, pool)
            return
        mapping = self.tier.map_for_transfers(pool)
        if mapping is None:
            raise RuntimeError(f"cannot map {pool.pool_id}")
        self._mappings.append(mapping)

    def stop(self):
        with self._cv:
            self._stopped = True
            self._cv.notify_all()
        for thread in self._threads:
            if thread.ident is not None:
                thread.join()
        with self._cv:
            self._cv.wait_for(lambda: self._busy is None)

    def close(self):
        for mapping in self._mappings:
            mapping.close()
        self._mappings.clear()
