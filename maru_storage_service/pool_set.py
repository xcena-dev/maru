# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""One allocator and registrar for the node's backing extents."""

import logging
import threading
import time

from maru_common.storage_types import MAX_POOLS_PER_NODE

logger = logging.getLogger(__name__)

ALLOCATION_RETRY_S = 1.0
MAX_ALLOCATION_RETRY_S = 30.0


class PoolSet:
    def __init__(self, run, tier):
        self.run = run
        self.tier = tier
        self._cv = threading.Condition()
        self._requests = {}
        self._busy = None
        self._stopped = False
        self._retry_delay = ALLOCATION_RETRY_S
        self._retry_at = 0.0
        self._mappings = []
        self._thread = threading.Thread(
            target=self._work, name="maru-pool-add", daemon=True
        )

    def start(self):
        self._thread.start()

    def can_grow(self, stride):
        return (
            time.monotonic() >= self._retry_at
            and not self._stopped
            and stride <= self.tier.extent
            and self.tier.owned_count < MAX_POOLS_PER_NODE
            and self.tier.owned_bytes + self.tier.extent <= self.tier.tier.size
        )

    def request(self, stride, pages):
        with self._cv:
            if self._busy == stride:
                return True
            if not self.can_grow(stride):
                return False
            self._requests[stride] = max(pages, self._requests.get(stride, 0))
            self._cv.notify()
            return True

    def _work(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._requests or self._stopped)
                if self._stopped:
                    return
                stride = next(iter(self._requests))
                need = self._requests.pop(stride)
                self._busy = stride
            try:
                if (
                    self.can_grow(stride)
                    and self.run.pools.grade_room(self.tier.name, stride) < need
                ):
                    self._grow(stride)
            except Exception as exc:
                self._back_off(exc)
            finally:
                with self._cv:
                    self._busy = None

    def _back_off(self, reason):
        delay = self._retry_delay
        self._retry_at = time.monotonic() + delay
        self._retry_delay = min(2 * delay, MAX_ALLOCATION_RETRY_S)
        logger.warning("pool growth failed (%s), retry in %g s", reason, delay)
        self.run.store.wake_eviction()

    def _grow(self, stride):
        pool = self.tier.allocate(stride)
        if pool is None:
            self._back_off("no extent available")
            return
        self.prepare(pool)
        info = pool.info()
        reg = self.run.server.add_pool(info, getattr(pool, "released_pool", ""))
        if self.run.wait(0):
            return
        self.run.pool_registrations[pool.pool_id] = reg
        self.run.role.publish_pool(pool, reg)
        self.run.pools.add_pool(info, tier=self.tier.name)
        self._retry_delay = ALLOCATION_RETRY_S

    def prepare(self, pool):
        if self.run.config.role == "memory" and self.run.role.parts is not None:
            self.run.role.prepare_pool(self.tier, pool)
            return
        mapping = self.tier.map_for_transfers(pool)
        if mapping is None:
            raise RuntimeError(f"cannot map {pool.pool_id}")
        self._mappings.append(mapping)

    def stop(self):
        with self._cv:
            self._stopped = True
            self._cv.notify()
        if self._thread.ident is not None:
            self._thread.join()

    def close(self):
        for mapping in self._mappings:
            mapping.close()
        self._mappings.clear()
