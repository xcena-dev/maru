# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Per-origin credits and instance write-registration fences."""

from __future__ import annotations

import collections
import itertools
import logging
import math
import threading
import time
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import AbstractContextManager
from dataclasses import dataclass, field, replace
from typing import Protocol

from maru_common.protocol import CommitItem
from maru_common.remote_protocol import (
    DEFAULT_WRITER_SETUP_TIMEOUT_S,
    WRITE_DOMAIN_CLOSED,
    AgentsRequest,
    AgentsResponse,
    CancelRequest,
    CancelResponse,
    FenceDomainRequest,
    FenceDomainResponse,
    FenceResult,
    RemoteHintRequest,
    RemoteHintResponse,
    RemoteWriteDoneRequest,
    RemoteWriteDoneResponse,
    ReserveRequest,
    ReserveResponse,
    RoomLimit,
    TransferEnd,
    peer_origin,
)
from maru_common.storage_types import (
    MAX_BATCH,
    ItemOutcome,
    ItemResult,
    Location,
    RemotePool,
    Status,
    WriteAgent,
    WriteDomain,
)

from .grant_turns import GrantTurns
from .node_store import NodeStore
from .pool_manager import PageRef

logger = logging.getLogger(__name__)
SWEEP_S = 1.0


def peer_node(origin: str) -> str:
    return origin.removeprefix("peer:").rpartition("@")[0]


class WriterLimitError(ValueError):
    """No writer slot is available to start registration."""


class RegistrationBusyError(ValueError):
    """A pool registration is in progress."""


class WriterClosedError(ValueError):
    """The domain closed before the private writer could be published."""


class WriteRegistrations(Protocol):
    def start_writers(self, setup: ThreadPoolExecutor) -> None: ...
    def writer(
        self, domain: WriteDomain, deadline: float | None = None
    ) -> WriteAgent: ...
    def hold_writer(self, agent: WriteAgent) -> AbstractContextManager[None]: ...
    def writer_pool(self, domain: WriteDomain, pool_id: str) -> RemotePool: ...
    def fence(self, domain: WriteDomain) -> bool: ...
    def agents(self, origin: str, request: AgentsRequest) -> None: ...
    def forget_agents(self, origin: str) -> None: ...


@dataclass
class _Installation:
    stride: int
    # The registration of each pool the worker installed (acknowledged)
    pools: dict[str, int] = field(default_factory=dict)
    offered: RemotePool | None = None


@dataclass
class _Domain:
    tag: str
    state: str = "open"
    quarantined_bytes: int = 0
    workers: dict[str, _Installation] = field(default_factory=dict)
    fence_waiters: list[Callable[[FenceDomainResponse], None]] = field(
        default_factory=list
    )
    credits: dict[tuple[str, int, int], Location] = field(default_factory=dict)


def _page_key(location: Location) -> tuple[str, int, int]:
    return location.pool_id, location.offset, location.generation


class PeerOps:
    """Serialize WRITE_DONE admission with closure of its write domain."""

    def __init__(
        self,
        manager: NodeStore,
        registrations: WriteRegistrations,
        *,
        reserve_ttl_s: float,
        peer_quarantine_max: int,
        quarantine_max: int,
        clock: Callable[[], float] = time.monotonic,
        check_memory: Callable[[], bool] = lambda: True,
    ):
        self.manager, self.registrations = manager, registrations
        self.write_staging = None
        self.pools = manager.pools
        self.pools.grant_changes.enabled = True
        self.page_size = self.pools.page_size
        self.reserve_ttl_s = reserve_ttl_s
        self.peer_quarantine_max, self.quarantine_max = (
            peer_quarantine_max,
            quarantine_max,
        )
        self._clock = clock
        self.check_memory = check_memory
        self._lock = threading.Condition(threading.Lock())
        self.quarantined: collections.Counter[str] = collections.Counter()
        self._tags = itertools.count()
        self._sending = {}
        self._turns = GrantTurns.for_budget(
            self.page_size, self.pools.budgets.credit_total_max_bytes, clock=clock
        )
        self.grant_bytes = collections.defaultdict(collections.Counter)
        self._setup = ThreadPoolExecutor(thread_name_prefix="maru-writer-setup")
        self._setup_jobs: dict[Future, float] = {}
        self._wait_pool = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="maru-write-wait"
        )
        self._pending_wait: Future[None] | None = None
        self._domains: dict[WriteDomain, _Domain] = {}
        self._last_received: dict[str, float] = {}
        self._reserves: dict[tuple[str, int], tuple[WriteDomain, list[Location]]] = {}
        self._tombstones: dict[tuple[str, int], WriteDomain] = {}
        self._retired: set[str] = set()
        self._stop = threading.Event()
        self._sweeper: threading.Thread | None = None

    @property
    def grants(self):
        return self.write_staging or self.pools

    def start(self) -> None:
        if self.write_staging is None or self.write_staging.enabled:
            self.registrations.start_writers(self._setup)
        self._sweeper = threading.Thread(
            target=self._sweep_loop, name="maru-peer-ttl", daemon=True
        )
        self._sweeper.start()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._lock.notify_all()
            self._turns.clear()
            for domain, entry in list(self._domains.items()):
                if entry.state == "preparing" or (
                    self.write_staging and entry.state == "open"
                ):
                    self._fence(domain, entry)
            jobs = self._setup_jobs.copy()
        logger.info("remote grant bytes by GPU run: %s", dict(self.grant_bytes))
        self._setup.shutdown(wait=False)
        self._wait_pool.shutdown(wait=True)
        while jobs:
            timeout = max(0, min(jobs.values()) - time.monotonic())
            finished, _ = wait(jobs, timeout=timeout, return_when=FIRST_COMPLETED)
            if not finished:
                raise TimeoutError("writer setup did not stop by its deadline")
            for job in finished:
                del jobs[job]
        if (
            self._sweeper is not None
            and self._sweeper is not threading.current_thread()
        ):
            self._sweeper.join(timeout=5.0)

    def _valid(self, origin: str, domain: WriteDomain | None) -> bool:
        return (
            domain is not None
            and bool(domain.instance)
            and domain.number > 0
            and peer_origin(domain.node_id, domain.node_epoch) == origin
            and origin not in self._retired
            and not self._stop.is_set()
        )

    def _capped(self, node_id: str) -> bool:
        return (
            self.quarantined[node_id] >= self.peer_quarantine_max
            or sum(self.quarantined.values()) >= self.quarantine_max
        )

    def room(self, origin: str) -> tuple[int, RoomLimit | None]:
        with self._lock:
            return self._room(origin)

    def _room(self, origin: str) -> tuple[int, RoomLimit | None]:
        if self.write_staging is None and self._capped(peer_node(origin)):
            return 0, RoomLimit.QUARANTINE
        if origin in self._retired or self._stop.is_set():
            return 0, None
        if self.write_staging is not None:
            return self.write_staging.room(origin)
        return self.pools.credit_room(origin), None

    def reserve(
        self,
        origin: str,
        request: ReserveRequest,
        done: Callable[[ReserveResponse], None],
        *,
        write_wait: Callable[[list[Location]], None] | None = None,
        progress=None,
        is_closed=None,
    ) -> None:
        if not self.check_memory():
            done(
                ReserveResponse(
                    Status.BUSY, error="memory generation changed or unknown"
                )
            )
            return
        stride = request.stride or self.page_size
        turn = None
        with self._lock:
            if is_closed and is_closed():
                done(ReserveResponse(Status.REJECTED, error="connection closed"))
                return
            entry = self._domains.get(request.domain)
            if (
                progress
                and request.worker
                and stride > 0
                and 0 < request.pages <= MAX_BATCH
                and self._valid(origin, request.domain)
                and (entry is None or entry.state in ("open", "preparing"))
            ):
                turn, pages = self._turns.request(
                    origin,
                    request.worker,
                    stride,
                    request.pages,
                    request.progress_seq,
                    progress,
                    domain=request.domain,
                )
                if not pages:
                    self.grant_bytes[origin]["requested"] += request.pages * stride
                    done(ReserveResponse(Status.OK, short_reason="turn", waiting=True))
                    return
            version = self.pools.grant_changes.version
            try:
                ask = replace(request, pages=pages) if turn else request
                answer = self._reserve(origin, ask, write_wait, done)
                if turn:
                    self._settle_turn(
                        turn, ask.pages, origin, request, answer, version, progress
                    )
            except BaseException:
                if turn:
                    self._turns.finish(turn, 0)
                raise
            if self._start_write_wait(origin, request, write_wait, done, answer):
                return
        if answer is not None:
            done(answer)

    def _settle_turn(self, demand, pages, origin, request, answer, version, progress):
        issued = len(answer.credits)
        counts = self.grant_bytes[origin]
        counts["requested"] += request.pages * demand.stride
        counts["granted"] += issued * demand.stride
        if issued or (
            answer.short_reason == "space"
            and self.pools.budget_fits(origin, demand.stride)
        ):
            self.manager.note_write_demand(demand.stride, request.unmapped_pools)
        if issued == pages < request.pages:
            answer.short_reason = "turn"
            answer.waiting = True
            self._turns.finish(demand, issued, more=True, ready=progress)
            return
        key = self._wait_key(origin, request, answer, version)
        if key is None:
            self._turns.finish(demand, issued)
            if issued < request.pages and answer.short_reason != "mapping":
                counts["refused"] += (request.pages - issued) * demand.stride
            return

        answer.waiting = True
        self._turns.finish(demand, issued, more=True)

        def resume(error=None):
            if error:
                self._turns.cancel(origin, request.worker, seq=request.progress_seq)
                progress(error)
            else:
                self._turns.resume(demand, request.progress_seq, progress)

        self.pools.grant_changes.watch(
            (origin, request.worker, request.progress_seq, request.domain),
            key,
            version,
            resume,
        )

    def _wait_key(self, origin, request, answer, version):
        if answer.status != Status.OK or len(answer.credits) >= request.pages:
            return None
        reason = answer.short_reason
        stride = request.stride or self.page_size
        if reason == "writer":
            return ("writer", request.domain)
        if reason == "preparing":
            return ("growth", stride)
        fencing = [
            (domain, entry)
            for domain, entry in self._domains.items()
            if entry.state in ("closing", "fencing", "closing_private")
            and entry.credits
        ]
        if self.write_staging:
            if reason in ("quarantine", "ineligible"):
                return None
            if reason == "staging":
                key = ("space", stride)
                if (
                    self._sending
                    or self.write_staging.persisting_pages
                    or self.pools.grant_changes.advanced(key, version)
                ):
                    return key
                return None
        if reason == "quarantine":
            node = peer_node(origin)
            releasing = collections.Counter()
            for domain, entry in fencing:
                releasing[domain.node_id] += entry.quarantined_bytes
            if (
                self.quarantined[node] - releasing[node] < self.peer_quarantine_max
                and sum(self.quarantined.values()) - sum(releasing.values())
                < self.quarantine_max
            ):
                return "quarantine"
            return None
        if reason not in ("pending", "worker_cap", "node_cap", "space", "ineligible"):
            return None
        excluded = set(request.unmapped_pools)
        space_key = ("space", stride)
        if reason in ("space", "ineligible") or not self.pools.available_pool(
            self.manager.credit_tiers, stride, excluded
        ):
            # Evict only strides that cannot grow, as the background evictor does.
            growth = self.pools.growth
            made = not (
                growth and growth.can_grow(stride)
            ) and self.manager.request_remote_retire(stride, excluded)
            sending = [
                c
                for c in self._sending
                if c.length == stride and c.pool_id not in excluded
            ]
            granted = set(answer.credits)
            # Space of the stride already on its way, besides this grant
            coming = (
                bool(self.write_staging and self.write_staging.persisting_pages)
                or any(
                    c.length == stride
                    and c.pool_id not in excluded
                    and self.pools.creditable(c.pool_id)
                    for _, entry in fencing
                    for c in entry.credits.values()
                )
                or any(c not in granted for c in sending)
                or self.pools.grant_changes.advanced(space_key, version)
            )
            if made == "region" and not coming:
                # The shortfall ends: the region comes for the next stores
                return None
            if made or self.pools.settling_for(stride, excluded) or coming or sending:
                return space_key
            if (
                self.pools.growth
                and not self.pools.grade_room(self.manager.credit_tiers, stride)
                and self.pools.growth.request(stride, 1)
            ):
                return ("growth", stride)
            if reason in ("space", "ineligible") or not self.pools.available_pool(
                self.manager.credit_tiers, stride, excluded
            ):
                if (
                    growth
                    and self.pools.budget_fits(origin, stride)
                    and growth.short_of_space(stride)
                ):
                    # Refused now; a region of another stride is drained in
                    # the background for the next stores
                    self.manager.want_region(stride, excluded)
                return None
        if reason == "pending":
            key, working = "pending", self.pools.write_pending_bytes() > 0
        elif reason == "worker_cap":
            key, working = ("credit", origin), origin in self._sending.values()
        else:
            key, working = "credit", bool(self._sending)
        return (
            key if working or self.pools.grant_changes.advanced(key, version) else None
        )

    def _start_write_wait(self, origin, request, write_wait, done, answer) -> bool:
        if (
            write_wait is None
            or answer is None
            or not answer.credits
            or (self._pending_wait is not None and not self._pending_wait.done())
            or not self._wait_fits(origin, request.wait_ms)
        ):
            return False
        self._pending_wait = self._wait_pool.submit(
            self._write_wait_reply, origin, request, write_wait, done, answer
        )
        return True

    def _wait_fits(self, origin: str, wait_ms: int) -> bool:
        received = self._last_received.get(origin)
        return (
            received is not None
            and self._clock() + wait_ms / 1000 < received + self.reserve_ttl_s
        )

    def _write_wait_reply(self, origin, request, write_wait, done, answer):
        try:
            with self._lock:
                entry = self._domains[request.domain]
                should_wait = entry.state == "open" and self._wait_fits(
                    origin, request.wait_ms
                )
            if should_wait:
                try:
                    write_wait(answer.credits)
                except Exception:
                    logger.exception("write wait failed")
            with self._lock:
                if entry.state != "open":
                    if answer.waiting:
                        self._cancel_wait(
                            origin, request.worker, request.progress_seq or None
                        )
                    answer = self._closed_reply(entry)
                else:
                    answer.credits = [c for c in answer.credits if self._owns(entry, c)]
                    if not answer.credits:
                        answer.write_agent = None
        except Exception:
            logger.exception("validating write wait grant failed")
            with self._lock:
                if answer.waiting:
                    self._cancel_wait(
                        origin, request.worker, request.progress_seq or None
                    )
                entry = self._domains.get(request.domain)
                answer = (
                    self._registration_failed(request.domain, entry)
                    if entry
                    else ReserveResponse(Status.REJECTED, error="unknown write domain")
                )
        try:
            done(answer)
        except Exception:
            logger.exception("completing write wait failed")

    @staticmethod
    def _closed_reply(entry: _Domain) -> ReserveResponse:
        return ReserveResponse(
            Status.REJECTED,
            error=WRITE_DOMAIN_CLOSED,
            domain_fenced=entry.state == "fenced",
        )

    def _reserve(
        self, origin: str, request: ReserveRequest, write_wait, done
    ) -> ReserveResponse | None:
        domain = request.domain
        if not self._valid(origin, domain) or not 0 < request.pages <= MAX_BATCH:
            return ReserveResponse(Status.REJECTED, error="invalid reserve/domain")
        budget = request.writer_setup_timeout_s
        if budget is not None and (not math.isfinite(budget) or budget <= 0):
            return ReserveResponse(
                Status.REJECTED, error="invalid writer setup timeout"
            )
        assert domain is not None
        self._last_received[origin] = self._clock()
        self._acked(origin, request.op.ack)
        if (origin, request.op.seq) in self._tombstones:
            return ReserveResponse(Status.OK)
        dynamic = self.manager.pools.growth is not None
        if dynamic and (request.stride <= 0 or not request.worker):
            return ReserveResponse(Status.REJECTED, error="worker and stride required")
        room, limit = self._room(origin)
        if limit is not None:
            return ReserveResponse(
                Status.OK, room=room, limit=limit, short_reason=limit.value
            )
        entry = self._domains.get(domain)
        if entry is not None and entry.state == "preparing":
            return ReserveResponse(
                Status.OK,
                space_limited=dynamic or self.write_staging is not None,
                short_reason="writer",
            )
        if entry is not None and entry.state != "open":
            return self._closed_reply(entry)
        if dynamic and entry is not None:
            return self._dynamic_grant(
                origin, request, entry, self.registrations.writer(domain)
            )
        credits = []
        probe = bool(request.progress_seq and entry is None)
        if not dynamic:
            credits, cause = self.grants.grant(
                origin,
                request.pages * self.page_size,
                unmapped_pools=set(request.unmapped_pools),
                remote=bool(request.progress_seq),
                probe=probe,
            )
            if cause == "space":
                self.manager.wake_eviction()
            if not credits and (not probe or cause is not None):
                return ReserveResponse(
                    Status.OK,
                    short_reason=cause,
                    space_limited=cause
                    in ("space", "worker_cap", "node_cap", "pending")
                    or (self.write_staging is not None and cause == "staging"),
                )
        if entry is None:
            entry = self._domains[domain] = _Domain(
                f"write:{next(self._tags)}", "preparing"
            )
        for credit in credits:
            entry.credits[_page_key(credit)] = credit
        if entry.state == "preparing":
            deadline = time.monotonic() + (budget or DEFAULT_WRITER_SETUP_TIMEOUT_S)
            job = self._setup.submit(
                self._prepare,
                origin,
                request,
                entry,
                credits,
                deadline,
                write_wait,
                None if dynamic or probe else done,
            )
            self._setup_jobs = {
                f: d for f, d in self._setup_jobs.items() if not f.done()
            }
            self._setup_jobs[job] = deadline
            return (
                ReserveResponse(Status.OK, space_limited=True, short_reason="writer")
                if dynamic or probe
                else None
            )
        try:
            agent = self.registrations.writer(domain)
            answer = self._grant(origin, request, entry, credits, agent)
            answer.short_reason = cause
            return answer
        except Exception:
            logger.exception("write registration failed")
            return self._registration_failed(domain, entry)

    def _dynamic_grant(self, origin, request, entry, agent):
        stride = request.stride
        install = entry.workers.setdefault(request.worker, _Installation(stride))
        if install.stride != stride:
            return ReserveResponse(Status.REJECTED, error="worker stride changed")
        offered = install.offered
        if offered and request.installed == offered.pool_registration:
            # A lower registration never replaces a higher one
            if offered.pool_registration > install.pools.get(offered.pool_id, 0):
                install.pools[offered.pool_id] = offered.pool_registration
            install.offered = None
        credits, cause = self.pools.grant(
            origin,
            request.pages * stride,
            self.manager.credit_tiers,
            page_size=stride,
            allowed=install.pools,
            demand=True,
            remote=bool(request.progress_seq),
            unmapped_pools=set(request.unmapped_pools),
        )
        if credits:
            for credit in credits:
                entry.credits[_page_key(credit)] = credit
            answer = self._grant(origin, request, entry, credits, agent)
            answer.short_reason = cause
            return answer
        if cause in (
            "mapping",
            "ineligible",
            "space",
            "preparing",
        ):
            pool_id = self.pools.available_pool(
                self.manager.credit_tiers,
                stride,
                set(request.unmapped_pools),
                installed=install.pools,
            )
            if pool_id is not None:
                pool = self.registrations.writer_pool(request.domain, pool_id)
                install.offered = pool
                return ReserveResponse(
                    Status.OK,
                    space_limited=True,
                    write_agent=replace(agent, pools=[pool]),
                    short_reason="mapping",
                )
        if cause == "space":
            self.manager.wake_eviction()
        return ReserveResponse(
            Status.OK,
            short_reason=cause,
            space_limited=cause
            in ("space", "worker_cap", "node_cap", "pending", "preparing", "mapping"),
        )

    def _prepare(self, origin, request, entry, credits, deadline, write_wait, done):
        try:
            try:
                agent = self.registrations.writer(request.domain, deadline)
            except WriterLimitError:
                agent = None
            current = self.check_memory()
        except WriterClosedError:
            agent, current = None, False
        except Exception:
            logger.exception("write registration failed")
            agent, current = None, False
        try:
            with self._lock:
                try:
                    answer = self._prepare_reply(
                        origin, request, entry, credits, agent, current
                    )
                except Exception:
                    logger.exception("write registration failed")
                    answer = self._registration_failed(request.domain, entry)
                if origin in self._last_received and not self._stop.is_set():
                    self._last_received[origin] = self._clock()
                self.pools.grant_changes.changed(
                    ("writer", request.domain),
                    error=(
                        None
                        if entry.state == "open"
                        else "fenced"
                        if entry.state == "fenced"
                        else answer.short_reason or "domain"
                    ),
                )
                if done is not None and self._start_write_wait(
                    origin, request, write_wait, done, answer
                ):
                    return
                fence_waiters = []
                if entry.state in ("fenced", "failed"):
                    fence_waiters, entry.fence_waiters = entry.fence_waiters, []
                fence_result = (
                    FenceResult.SUCCESS
                    if entry.state == "fenced"
                    else FenceResult.FAILURE
                )
            for notify in fence_waiters:
                try:
                    notify(FenceDomainResponse(Status.OK, result=fence_result))
                except Exception:
                    logger.exception("completing deferred write fence failed")
            if done is not None:
                done(answer)
        except Exception:
            logger.exception("completing writer setup failed")

    def _prepare_reply(self, origin, request, entry, credits, agent, memory_current):
        domain = request.domain
        if (
            entry.state != "preparing"
            or not self._valid(origin, domain)
            or not memory_current
        ):
            return self._registration_failed(domain, entry)
        if agent is None:
            for credit in credits:
                self.grants.abort(origin, credit)
            del self._domains[domain]
            return ReserveResponse(Status.OK, short_reason="domain_cap")
        if self.pools.growth is not None or request.progress_seq:
            entry.state = "open"
            return ReserveResponse(Status.OK, space_limited=True)
        return self._grant(origin, request, entry, credits, agent)

    def _registration_failed(self, domain, entry):
        result = self._fence(domain, entry)
        return ReserveResponse(
            Status.REJECTED,
            error="write registration failed",
            short_reason="domain",
            domain_fenced=result == FenceResult.SUCCESS,
        )

    def _grant(self, origin, request, entry, credits, agent):
        with self.registrations.hold_writer(agent):
            room, limit = self._room(origin)
            entry.state = "open"
            if limit is not None or (origin, request.op.seq) in self._tombstones:
                for credit in credits:
                    self.grants.abort(origin, credit)
                    del entry.credits[_page_key(credit)]
                return ReserveResponse(Status.OK, limit=limit)
            if request.progress_seq:
                self._sending.update((credit, origin) for credit in credits)
            self._reserves[origin, request.op.seq] = request.domain, list(credits)
            return ReserveResponse(
                Status.OK,
                credits=credits,
                room=room,
                limit=limit,
                write_agent=agent,
                space_limited=self.write_staging is not None
                and len(credits) < request.pages,
            )

    def _owns(self, entry: _Domain, location: Location) -> bool:
        return entry.credits.get(_page_key(location)) == location

    def write_done(
        self,
        origin: str,
        request: RemoteWriteDoneRequest,
        done: Callable[[RemoteWriteDoneResponse], None],
    ) -> None:
        if not self.check_memory():
            done(
                RemoteWriteDoneResponse(
                    Status.BUSY, error="memory generation changed or unknown"
                )
            )
            return
        outcomes: list[ItemOutcome | None] = [ItemOutcome(ItemResult.REJECTED)] * len(
            request.items
        )
        pages: dict[int, tuple[PageRef, CommitItem]] = {}
        with self._lock:
            domain = request.domain
            entry = self._domains.get(domain)
            if (
                not self._valid(origin, domain)
                or entry is None
                or entry.state != "open"
                or not 0 < len(request.items) <= MAX_BATCH
            ):
                answer = RemoteWriteDoneResponse(
                    Status.REJECTED, error="invalid write/domain"
                )
            else:
                self._acked(origin, request.op.ack)
                uncertain = {
                    _page_key(item.location)
                    for item in request.items
                    if item.end == TransferEnd.UNKNOWN
                    and self._owns(entry, item.location)
                }
                if self.write_staging is not None:
                    answer = self.write_staging.persist(
                        self.manager,
                        origin,
                        entry,
                        request.items,
                        outcomes,
                        self._owns,
                        done,
                    )
                    for item in request.items:
                        if not self._owns(entry, item.location):
                            self._sending.pop(item.location, None)
                else:
                    answer = None
                    # A credit named twice is neither consumed nor published.
                    seen = collections.Counter(i.location for i in request.items)
                    for i, item in enumerate(request.items):
                        if not self._owns(entry, item.location):
                            continue
                        if item.end == TransferEnd.UNKNOWN:
                            outcomes[i] = ItemOutcome(ItemResult.OK)
                        elif (
                            item.end == TransferEnd.DONE
                            and seen[item.location] == 1
                            and _page_key(item.location) not in uncertain
                        ):
                            ref, location, _ = self.pools.write_done(
                                origin, item.location, item.key, item.logical_bytes
                            )
                            if ref is not None and location is not None:
                                del entry.credits[_page_key(item.location)]
                                self._sending.pop(item.location, None)
                                outcomes[i] = None
                                pages[i] = (
                                    ref,
                                    CommitItem(item.key, location, item.logical_bytes),
                                )
                # Accepted PENDING pages belong to their COMMIT tickets.
                if uncertain:
                    self._fence(domain, entry)
        if answer == "uncertain":
            self.manager.end_run("SSD write submission uncertain")
            done(None)
        elif answer is not None:
            done(answer)
        elif self.write_staging is None:
            self.manager.commit_written(
                outcomes,
                pages,
                lambda items: done(
                    RemoteWriteDoneResponse(
                        Status.OK, items=items, consumed=list(pages)
                    )
                ),
                # The run ends; the connection closes without a reply.
                on_unknown=lambda: done(None),
            )

    def cancel(
        self,
        origin: str,
        request: CancelRequest,
        done: Callable[[CancelResponse], None],
    ) -> None:
        with self._lock:
            domain = request.domain
            if request.worker and not request.locations and request.reserve_seq is None:
                # One negotiation by its seq; seq 0 ends the whole worker.
                self._cancel_wait(origin, request.worker, request.progress_seq or None)
                answer = CancelResponse(Status.OK)
            elif not self._valid(origin, domain):
                answer = CancelResponse(Status.REJECTED, error="invalid cancel/domain")
            else:
                assert domain is not None
                self._acked(origin, request.op.ack)
                locations = list(request.locations)
                reserved = self._reserves.get((origin, request.reserve_seq))
                if request.reserve_seq is not None:
                    if reserved is None:
                        self._tombstones[origin, request.reserve_seq] = domain
                    elif reserved[0] == domain:
                        locations += reserved[1]
                        del self._reserves[origin, request.reserve_seq]
                entry = self._domains.get(domain)
                freed = 0
                if entry is not None and entry.state == "open":
                    for location in locations:
                        if (
                            self._owns(entry, location)
                            and self.grants.abort(origin, location)[0]
                        ):
                            del entry.credits[_page_key(location)]
                            self._sending.pop(location, None)
                            freed += 1
                answer = CancelResponse(Status.OK, freed=freed)
        done(answer)

    def _cancel_wait(self, origin, worker=None, seq=None):
        self._turns.cancel(origin, worker, seq=seq)
        self.pools.grant_changes.cancel(origin, worker, seq)

    def _acked(self, origin: str, ack: int) -> None:
        for table in (self._reserves, self._tombstones):
            for key in [key for key in table if key[0] == origin and key[1] <= ack]:
                del table[key]

    def _fence(self, domain: WriteDomain, entry: _Domain) -> FenceResult | None:
        if entry.state == "fencing":
            self._lock.wait_for(lambda: entry.state != "fencing")
            if entry.state == "failed":
                return FenceResult.FAILURE
        if entry.state == "fenced":
            return FenceResult.SUCCESS
        origin = peer_origin(domain.node_id, domain.node_epoch)
        private = entry.state in ("preparing", "closing_private")
        entry.state = "fencing"
        waiters = self._turns.cancel(origin, domain=domain)
        self.pools.grant_changes.forget_domain(domain)
        if not private:
            self._quarantine(domain, entry)
        self._lock.release()
        try:
            try:
                revoked = self.registrations.fence(domain)
            except Exception:
                logger.exception("write domain revocation failed")
                result = FenceResult.FAILURE
            else:
                result = None if revoked is False else FenceResult.SUCCESS
        finally:
            self._lock.acquire()
            self._lock.notify_all()
        space_keys = {("space", c.length) for c in entry.credits.values()}
        if self._domains.get(domain) is not entry:
            result = FenceResult.FAILURE
            entry.state = "failed"
        elif result is None:
            entry.state = "closing_private"
        elif result == FenceResult.FAILURE:
            if private:
                self._quarantine(domain, entry)
            entry.state = "failed"
        else:
            if private:
                for credit in entry.credits.values():
                    self.grants.abort(origin, credit)
            self.grants.release_quarantine(entry.tag)
            self.quarantined[domain.node_id] -= entry.quarantined_bytes
            entry.quarantined_bytes = 0
            entry.credits.clear()
            entry.state = "fenced"
        if result is not None and self.write_staging is None:
            self.pools.grant_changes.changed("quarantine", *space_keys)
        for notify in waiters:
            notify("fenced" if result == FenceResult.SUCCESS else "domain")
        return result

    def _quarantine(self, domain: WriteDomain, entry: _Domain) -> None:
        origin = peer_origin(domain.node_id, domain.node_epoch)
        for location in entry.credits.values():
            self._sending.pop(location, None)
            held = self.grants.quarantine_credit(origin, location, entry.tag)
            if held is not None and self.write_staging is None:
                self.quarantined[domain.node_id] += location.length
                entry.quarantined_bytes += location.length
        self.pools.grant_changes.changed("credit", ("credit", origin))

    def extension_finished(self, domain):
        with self._lock:
            entry = self._domains[domain]
            result = self._fence(domain, entry)
            waiters, entry.fence_waiters = entry.fence_waiters, []
        for done in waiters:
            done(FenceDomainResponse(Status.OK, result=result))

    def fence_domain(
        self,
        origin: str,
        request: FenceDomainRequest,
        done: Callable[[FenceDomainResponse], None],
    ) -> None:
        with self._lock:
            domain = request.domain
            if not self._valid(origin, domain):
                answer = FenceDomainResponse(
                    Status.REJECTED, error="invalid fence/domain"
                )
            else:
                entry = self._domains.setdefault(
                    domain, _Domain(f"write:{next(self._tags)}")
                )
                result = self._fence(domain, entry)
                if result is None:
                    entry.fence_waiters.append(done)
                    return
                answer = FenceDomainResponse(Status.OK, result=result)
        done(answer)

    def agents(
        self,
        origin: str,
        request: AgentsRequest,
        done: Callable[[AgentsResponse], None],
    ) -> None:
        with self._lock:
            try:
                if origin in self._retired or self._stop.is_set():
                    raise ValueError("the run ended")
                self.registrations.agents(origin, request)
                answer = AgentsResponse(Status.OK)
            except RegistrationBusyError as exc:
                answer = AgentsResponse(Status.BUSY, error=str(exc))
            except Exception:
                answer = AgentsResponse(Status.REJECTED, error="agent update refused")
        done(answer)

    def hint(
        self,
        origin: str,
        request: RemoteHintRequest,
        done: Callable[[RemoteHintResponse], None],
    ) -> None:
        done(RemoteHintResponse(Status.REJECTED, error="hint action unsupported"))

    def peer_received(self, origin: str) -> None:
        if origin not in self._retired and not self._stop.is_set():
            self._last_received[origin] = self._clock()

    def peer_lost(self, origin: str) -> None:
        self.end_peer(origin, retired=False)

    def peer_retired(self, origin: str) -> None:
        self.end_peer(origin, retired=True)

    def end_peer(self, origin, *, retired):
        with self._lock:
            if retired:
                self._retired.add(origin)
                self._acked(origin, float("inf"))
            self._last_received.pop(origin, None)
            self._cancel_wait(origin)
            closing = []
            for domain, entry in self._domains.items():
                if peer_origin(domain.node_id, domain.node_epoch) != origin:
                    continue
                if entry.state == "open":
                    entry.state = "closing"
                    self._quarantine(domain, entry)
                elif entry.state == "preparing":
                    entry.state = "closing_private"
                else:
                    continue
                closing.append((domain, entry))
        self._finish_peer(origin, closing, retired)

    def _finish_peer(self, origin, closing, retired):
        for domain, entry in closing:
            with self._lock:
                self._fence(domain, entry)
        if retired:
            self.registrations.forget_agents(origin)
            self.pools.forget_holder(origin)
        # Ends once revocations already running or deferred have a result
        with self._lock:
            self._lock.wait_for(
                lambda: (
                    self._stop.is_set()
                    or not any(
                        entry.state in ("closing", "fencing", "closing_private")
                        for domain, entry in self._domains.items()
                        if peer_origin(domain.node_id, domain.node_epoch) == origin
                    )
                )
            )

    def sweep(self) -> int:
        if not self.check_memory():
            return 0
        with self._lock:
            setup_expired = any(
                not f.done() and due <= time.monotonic()
                for f, due in self._setup_jobs.items()
            )
        self._turns.release_unclaimed(self.reserve_ttl_s)
        if setup_expired:
            self.manager.end_run("writer registration timed out")
            return 0
        with self._lock:
            now = self._clock()
            preparing = {
                (domain.node_id, domain.node_epoch)
                for domain, entry in self._domains.items()
                if entry.state == "preparing"
            }
            expired = [
                (domain, entry)
                for domain, entry in self._domains.items()
                if entry.state == "open"
                and entry.credits
                and (domain.node_id, domain.node_epoch) not in preparing
                and now
                - self._last_received[peer_origin(domain.node_id, domain.node_epoch)]
                >= self.reserve_ttl_s
            ]
            count = sum(len(entry.credits) for _, entry in expired)
            for domain, entry in expired:
                self._fence(domain, entry)
            return count

    def _sweep_loop(self) -> None:
        while not self._stop.wait(min(SWEEP_S, self.reserve_ttl_s / 4)):
            try:
                self.sweep()
            except Exception:
                logger.exception("credit TTL sweep failed")
