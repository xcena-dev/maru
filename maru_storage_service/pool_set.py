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

    def can_grow(self, stride):
        with self._cv:
            now = time.monotonic()
            return (
                not self._stopped
                and stride <= self.tier.extent
                and now >= self._assign_backoff.until
                and (
                    self._busy == stride
                    or bool(self._ready)
                    or self._preparing
                    or (self._has_capacity() and now >= self._prepare_backoff.until)
                )
            )

    def request(self, stride, pages):
        with self._cv:
            if not self.can_grow(stride):
                return False
            if self._busy != stride or self.run.config.role == "gpu":
                self._requests[stride] = max(pages, self._requests.get(stride, 0))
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
                if self._busy or not self._ready or not self.can_grow(stride):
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

    def _work(self):
        while True:
            with self._cv:
                self._cv.wait_for(
                    lambda: (
                        self._stopped
                        or (self._requests and self._ready and not self._busy)
                    )
                )
                if self._stopped:
                    return
                stride = next(iter(self._requests))
                need = self._requests.pop(stride)
                self._busy = stride
            try:
                if self.run.pools.grade_room(self.tier.name, stride) < need:
                    with self._cv:
                        pool = self._ready.popleft()
                    self._assign(pool, stride)
                    with self._cv:
                        self._assign_backoff.reset()
            except Exception as exc:
                with self._cv:
                    self._assign_backoff.fail(exc)
                    waiting = list(self._requests)
                    self._requests.clear()
                self.run.pools.grant_changes.changed(*(("growth", s) for s in waiting))
                self.run.store.wake_eviction()
            finally:
                with self._cv:
                    self._busy = None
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
        self.run.pools.add_pool(info, tier=self.tier.name)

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
