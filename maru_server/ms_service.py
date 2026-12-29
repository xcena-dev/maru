# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruServer side of the multi-storage structure.

One lock guards Catalog, pins, registry and op ledger. Expiry scans,
deferred removals and policy reloads run on a maintenance thread in bounded
steps.
"""

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any, TypeVar

from maru_common.protocol import (
    AdminDeleteRequest,
    AdminDeleteResponse,
    CommitRequest,
    CommitResponse,
    HandshakeResponse,
    LookupAndPinRequest,
    LookupAndPinResponse,
    LookupAnswer,
    NodeCloseRequest,
    NodeCloseResponse,
    NodeHeartbeatRequest,
    NodeHeartbeatResponse,
    NodeOpenPartResponse,
    NodeOpenRequest,
    NodeOpenResponse,
    NodeOrphansRequest,
    NodeOrphansResponse,
    NodePoolAddResponse,
    NodePoolListResponse,
    NodePoolRemoveResponse,
    NodeRecoverListRequest,
    NodeRecoverListResponse,
    PoolRegistration,
    ProbeRequest,
    ProbeResponse,
    RetireRequest,
    RetireResponse,
    UnpinRequest,
    UnpinResponse,
    WorkerCloseRequest,
    WorkerCloseResponse,
    WorkerExitRequest,
    WorkerExitResponse,
    WorkerHeartbeatRequest,
    WorkerHeartbeatResponse,
    WorkerOpenRequest,
    WorkerOpenResponse,
)
from maru_common.serializer import POOL_FRAME_BYTES, bounded_page, op_digest, wire_size
from maru_common.storage_types import (
    MAX_BATCH,
    MAX_POOLS_PER_NODE,
    NODE_OPEN_PROTOCOL,
    POOL_GROWTH_CAPABILITY,
    POOL_KINDS,
    POOL_RECLAIM_CAPABILITY,
    SSD_CAPABILITY,
    ItemOutcome,
    ItemResult,
    Key,
    OpRef,
    RmDomain,
    SessionRole,
    Status,
)

from .catalog import Catalog, PoolState
from .node_registry import (
    NodeRegistry,
    NodeSession,
    OpenError,
    WorkerSession,
    node_origin,
    worker_origin,
)
from .op_ledger import (
    DEFAULT_OP_BYTES_MAX,
    DEFAULT_OP_WINDOW,
    OpLedger,
    OriginKey,
    Verdict,
)
from .pin_manager import HolderKind, PinManager

logger = logging.getLogger(__name__)

DEFAULT_SESSION_TTL_S = 30.0
DEFAULT_NODE_GIVE_UP_S = 600.0
# maintenance steps per hold of the lock (about 1 ms), and the pause between
DEFAULT_MAINTENANCE_BUDGET = 512
DEFAULT_MAINTENANCE_INTERVAL_S = 1.0
MAINTENANCE_YIELD_S = 0.0005

R = TypeVar("R")


class PolicyError(ValueError):
    pass


def load_policy(path: str) -> frozenset[Key]:
    """Preserved keys from a policy file: {"preserve": [{"namespace", "key"}]}."""

    def no_duplicates(pairs):
        keys = [k for k, _ in pairs]
        if len(keys) != len(set(keys)):
            raise PolicyError(f"{path}: a key appears twice in one object")
        return dict(pairs)

    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f, object_pairs_hook=no_duplicates)
    except (OSError, ValueError) as e:
        raise PolicyError(f"{path}: {e}") from e
    if not isinstance(data, dict) or set(data) - {"preserve"}:
        raise PolicyError(f"{path}: expected an object with only 'preserve'")
    entries = data.get("preserve", [])
    if not isinstance(entries, list):
        raise PolicyError(f"{path}: 'preserve' must be a list")
    keys = []
    for entry in entries:
        if (
            not isinstance(entry, dict)
            or set(entry) != {"namespace", "key"}
            or not all(isinstance(v, str) for v in entry.values())
        ):
            raise PolicyError(f"{path}: bad preserve entry {entry!r}")
        keys.append(Key(namespace=entry["namespace"], key=entry["key"]))
    return frozenset(keys)


def result_bytes(result: Any) -> int:
    """Rough size of a stored op result, for op_bytes_max."""
    size = 64
    if isinstance(result, LookupAndPinResponse):
        size += sum(64 + len(pool.pool_id) for pool in result.pools)
        size += 48 * len(result.codes) + sum(map(len, result.pin_ids))
        return size + sum(map(len, result.allocation_ids))
    for item in getattr(result, "items", ()):
        size += 48 + len(item.pin_id or "")
        for loc in (item.location,):
            if loc is not None:
                size += 64 + len(loc.pool_id) + len(loc.allocation_id)
    return size


@dataclass
class _Batch:
    """Items applied so far; ``applying`` is set before the first change."""

    applying: bool = False
    outcomes: list[ItemOutcome] = field(default_factory=list)
    # LOOKUP_AND_PIN keeps them by column here instead
    answer: LookupAnswer | None = None


class MsService:
    def __init__(
        self,
        server_epoch: str,
        session_ttl_s: float = DEFAULT_SESSION_TTL_S,
        heartbeat_s: float | None = None,
        node_give_up_s: float = DEFAULT_NODE_GIVE_UP_S,
        op_window: int = DEFAULT_OP_WINDOW,
        op_bytes_max: int = DEFAULT_OP_BYTES_MAX,
        policy_file: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        maintenance_interval_s: float = DEFAULT_MAINTENANCE_INTERVAL_S,
        maintenance_budget: int = DEFAULT_MAINTENANCE_BUDGET,
    ):
        if heartbeat_s is None:
            heartbeat_s = session_ttl_s / 3
        if not session_ttl_s > 0:
            raise ValueError("session_ttl_s must be positive")
        if not 0 < heartbeat_s < session_ttl_s:
            raise ValueError("heartbeat_s must be positive and below session_ttl_s")
        if not node_give_up_s > 0:
            raise ValueError("node_give_up_s must be positive")
        if not maintenance_interval_s > 0 or maintenance_budget < 1:
            raise ValueError("maintenance interval and budget must be positive")
        self.server_epoch = server_epoch
        self.session_ttl_s = session_ttl_s
        self.heartbeat_s = heartbeat_s
        self.node_give_up_s = node_give_up_s
        self._clock = clock
        self.maintenance_interval_s = maintenance_interval_s
        self.maintenance_budget = maintenance_budget
        self.lock = threading.Lock()
        self._manifest_lock = threading.Lock()
        self._manifests = {}
        self.pins = PinManager()
        self.catalog = Catalog(self.pins)
        self.ledger = OpLedger(op_window, op_bytes_max)
        self.registry = NodeRegistry(
            self.catalog,
            self.pins,
            self.ledger,
            server_epoch=server_epoch,
            session_ttl_s=session_ttl_s,
            heartbeat_s=heartbeat_s,
            node_give_up_s=node_give_up_s,
            clock=clock,
        )
        self._policy_file = policy_file
        self._policy_mtime: int | None = None  # of the policy in force
        self._policy_failed: int | None = None  # mtime last logged as bad
        if policy_file is not None:
            self._policy_mtime = os.stat(policy_file).st_mtime_ns
            self.catalog.set_preserved(load_policy(policy_file))
        self._thread: threading.Thread | None = None
        self._thread_lock = threading.Lock()
        self._stop = threading.Event()

    # ============================================================ helpers

    def _node_session(
        self, req: Any, response_cls: Callable[..., R]
    ) -> NodeSession | R:
        """The session, or the EPOCH/REJECTED reply."""
        error = self._epoch_error(req)
        if error is None:
            session = self.registry.node_session(req.session, self._clock())
            if session is not None:
                return session
            if self.registry.known_worker(req.session) is not None:
                return response_cls(
                    status=Status.REJECTED, error="a worker session sent a node request"
                )
            error = "node session is unknown, closed or expired"
        return response_cls(status=Status.EPOCH, error=error)

    def _worker_session(
        self, req: Any, response_cls: Callable[..., R], probe_ok: bool = False
    ) -> WorkerSession | R:
        """The session, or the EPOCH/REJECTED reply; probes may only PROBE."""
        error = self._epoch_error(req)
        if error is None:
            session = self.registry.worker_session(req.session, self._clock())
            if session is not None:
                if session.role == SessionRole.PROBE and not probe_ok:
                    return response_cls(
                        status=Status.REJECTED, error="a probe session may only PROBE"
                    )
                return session
            if self.registry.node_session(req.session, self._clock()) is not None:
                return response_cls(
                    status=Status.REJECTED, error="a node session sent a worker request"
                )
            error = "worker session is unknown, closed or expired"
        return response_cls(status=Status.EPOCH, error=error)

    def _lookup_session(
        self, req: Any, response_cls: Callable[..., R], probe_ok: bool
    ) -> WorkerSession | R:
        """A worker attached to a replaced node run reopens before looking up."""
        session = self._worker_session(req, response_cls, probe_ok)
        if isinstance(session, WorkerSession) and self.registry.stale_run(session):
            return response_cls(
                status=Status.EPOCH,
                error="the node run this session attached to was replaced; "
                "attach again and reopen the session",
            )
        return session

    def _epoch_error(self, req: Any) -> str | None:
        if req.server_epoch != self.server_epoch:
            return "server_epoch is not this MaruServer run's; open the session again"
        return None

    @staticmethod
    def _too_many(items: list, response_cls: Callable[..., R], what: str) -> R | None:
        if len(items) > MAX_BATCH:
            return response_cls(
                status=Status.REJECTED,
                error=f"{len(items)} {what}; at most {MAX_BATCH} per request",
            )
        return None

    @staticmethod
    def _op_error(op: OpRef, origin: str, digest: bytes) -> str | None:
        if op.seq < 1 or op.ack < 0:
            return "op needs seq >= 1 and ack >= 0"
        if op.ack >= op.seq:
            return "op ack must be below its seq"
        if op.origin != origin:
            return f"op origin {op.origin!r} is not this session's run"
        if op.digest != digest:
            return "op digest does not match the request"
        return None

    def _run_op(
        self,
        op: OpRef,
        origin: OriginKey,
        owner: str,
        digest: bytes,
        response_cls: Callable[..., R],
        n_items: int,
        run: Callable[[_Batch], R],
    ) -> R:
        """Record the reply for replay once application has begun."""
        error = self._op_error(op, origin[1], digest)
        if error is not None:
            return response_cls(status=Status.REJECTED, error=error)
        verdict, record = self.ledger.begin(origin, op, owner)
        if verdict == Verdict.NEW:
            assert record is not None
            batch = _Batch()
            try:
                result = run(batch)
            except BaseException as exc:
                if not batch.applying:
                    self.ledger.abort(origin, record)
                    raise
                if response_cls is CommitResponse:
                    # A location can be published before its outcome is recorded.
                    result = response_cls(
                        status=Status.UNKNOWN, error="COMMIT outcome unknown"
                    )
                else:
                    rejected = ItemOutcome(ItemResult.REJECTED)
                    error = "internal error; items not applied are REJECTED"
                    if batch.answer is not None:
                        for _ in range(n_items - len(batch.answer)):
                            batch.answer.add(rejected)
                        result = batch.answer.response(error=error)
                    else:
                        rest = n_items - len(batch.outcomes)
                        result = response_cls(
                            status=Status.OK,
                            error=error,
                            items=batch.outcomes + [rejected] * rest,
                        )
                self.ledger.finish(origin, record, result, result_bytes(result))
                if not isinstance(exc, Exception):
                    raise
                logger.error(
                    "op %s/%d failed part way", op.origin, op.seq, exc_info=True
                )
                return result
            self.ledger.finish(origin, record, result, result_bytes(result))
            return result
        if verdict == Verdict.REPLAY:
            assert record is not None
            replay: R = record.result
            return replay
        if verdict == Verdict.STALE:
            stale = [ItemOutcome(ItemResult.STALE)] * n_items
            if response_cls is LookupAndPinResponse:
                return LookupAndPinResponse.of(stale)
            return response_cls(status=Status.OK, items=stale)
        if verdict == Verdict.REJECTED:
            return response_cls(
                status=Status.REJECTED,
                error=f"op seq {op.seq} was used for another request",
            )
        # BUSY; WAIT cannot happen: begin, run and finish share one lock hold
        return response_cls(
            status=Status.BUSY,
            error=f"too many unacknowledged ops of {op.origin}; resend later",
        )

    # ======================================================== node session

    def node_handshake(self, node_id: str | None) -> HandshakeResponse:
        with self.lock:
            node = self.registry.nodes.get(node_id)
            return HandshakeResponse(
                success=True,
                server_epoch=self.server_epoch,
                node_epoch=node.node_epoch if node else None,
                capabilities=[NODE_OPEN_PROTOCOL, POOL_GROWTH_CAPABILITY],
                pool_version=node.pool_version if node else 0,
            )

    def node_open_part(self, req, payload):
        h = req.header
        counts = (req.pool_count, req.domain_count, req.quarantine_count)
        page = [*req.pools, *req.domains, *req.quarantined]
        if (
            not h.manifest
            or h.pools
            or h.rm_domains
            or h.renew
            or POOL_GROWTH_CAPABILITY not in h.capabilities
            or h.expected_server_epoch != self.server_epoch
            or min(counts) < 0
            or counts[0] + counts[2] > MAX_POOLS_PER_NODE
            or counts[1] > MAX_POOLS_PER_NODE
            or len(page) > MAX_BATCH
            or wire_size(payload) > POOL_FRAME_BYTES
            or any(len(d.device_ids) > 1 for d in req.domains)
        ):
            return NodeOpenPartResponse(Status.REJECTED, "invalid manifest page")
        if req.offset == 0:
            with self.lock:
                node = self.registry.nodes.get(h.node_id)
                if (
                    h.expected_node_epoch != (node.node_epoch if node else "")
                    or h.prior_version != (node.pool_version if node else 0)
                    or node
                    and (
                        h.node_epoch == node.node_epoch
                        or h.node_epoch in node.retired_epochs
                    )
                ):
                    return NodeOpenPartResponse(Status.REJECTED, "stale manifest")
                with self._manifest_lock:
                    staged = self._manifests.get(h.node_id)
                    if staged is None or staged[0] != h:
                        self._manifests[h.node_id] = (h, counts, [])
        with self._manifest_lock:
            staged = self._manifests.get(h.node_id)
            if staged is None or staged[:2] != (h, counts):
                return NodeOpenPartResponse(Status.REJECTED, "manifest changed")
            rows = staged[2]
            end = req.offset + len(page)
            if not 0 <= req.offset <= len(rows) or end > sum(counts):
                return NodeOpenPartResponse(Status.REJECTED, "invalid manifest offset")
            if len(req.pools) != max(0, min(end, counts[0]) - req.offset) or len(
                req.quarantined
            ) != max(0, end - max(req.offset, sum(counts[:2]))):
                return NodeOpenPartResponse(
                    Status.REJECTED, "invalid manifest row type"
                )
            if req.offset == len(rows):
                rows.extend(page)
            elif rows[req.offset : end] != page:
                return NodeOpenPartResponse(
                    Status.REJECTED, "conflicting manifest page"
                )
        return NodeOpenPartResponse(Status.OK)

    def _assemble_manifest(self, req):
        with self._manifest_lock:
            staged = self._manifests.get(req.node_id)
            if not staged or staged[0] != req:
                return None
            _, counts, rows = staged
            if len(rows) != sum(counts):
                return None
            n, d, _ = counts
            pools, devices, quarantined = rows[:n], rows[n : n + d], rows[n + d :]
        if (
            op_digest(
                {"pools": pools, "domains": devices, "quarantined": quarantined}
            ).hex()
            != req.manifest
        ):
            raise OpenError(Status.REJECTED, "manifest digest mismatch")
        domains = {}
        for row in devices:
            domains.setdefault(row.rm_domain, []).extend(row.device_ids)
        if any(
            p.rm_domain
            and p.device_id
            and p.device_id not in domains.get(p.rm_domain, ())
            for p in pools
        ):
            raise OpenError(Status.REJECTED, "device missing from manifest")
        ids = {p.pool_id: p for p in pools}
        if len(ids.keys() | set(quarantined)) != n + len(quarantined):
            raise OpenError(Status.REJECTED, "duplicate owned pool")
        return pools, domains, set(quarantined), ids

    def _manifest(self, req, assembled):
        if (
            req.pools
            or req.rm_domains
            or POOL_GROWTH_CAPABILITY not in req.capabilities
        ):
            raise OpenError(Status.REJECTED, "invalid split OPEN")
        node = self.registry.nodes.get(req.node_id)
        if node and req.node_epoch == node.node_epoch and node.initial_open:
            original = node.initial_open
            if req.manifest != original.manifest:
                raise OpenError(Status.REJECTED, "manifest changed")
            return replace(
                req, pools=original.pools, rm_domains=original.rm_domains
            ), node.quarantined_pools
        if req.prior_version != (node.pool_version if node else 0):
            raise OpenError(Status.REJECTED, "pool version changed")
        if assembled is None:
            raise OpenError(Status.REJECTED, "incomplete manifest")
        pools, domains, quarantined, ids = assembled
        for pool in self.catalog.pools_of(req.node_id):
            if pool.state == PoolState.REMOVING:
                if pool.pool_id in ids:
                    raise OpenError(Status.REJECTED, "pool is being removed")
                continue
            if (
                pool.info.rm_domain
                and pool.pool_id in ids
                and node.host_boot_id == req.host_boot_id
                and pool.info != ids[pool.pool_id]
            ):
                raise OpenError(Status.REJECTED, "claimed pool geometry changed")
            if pool.info.rm_domain and (
                pool.info.rm_domain not in domains or pool.pool_id in quarantined
            ):
                raise OpenError(Status.REJECTED, "incomplete RM ownership")
        return replace(
            req,
            pools=pools,
            rm_domains=[RmDomain(k, tuple(v)) for k, v in domains.items()],
        ), quarantined

    def node_pool_list(self, req, payload):
        with self.lock:
            node = self.registry.nodes.get(req.node_id)
            if (
                req.server_epoch != self.server_epoch
                or req.node_epoch != (node.node_epoch if node else "")
                or req.version != (node.pool_version if node else 0)
            ):
                return NodePoolListResponse(Status.EPOCH, "pool version changed")
            rows = node.registrations if node else []
            total = len(rows)
            if not 0 <= req.offset <= total:
                return NodePoolListResponse(Status.REJECTED, "invalid pool cursor")
            rows = rows[req.offset : req.offset + MAX_BATCH]
        return bounded_page(
            lambda part: NodePoolListResponse(
                Status.OK,
                version=req.version,
                total=total,
                rows=part,
                complete=req.offset + len(part) == total,
            ),
            rows,
        )

    def node_pool_add(self, req, payload):
        with self.lock:
            session = self._node_session(req, NodePoolAddResponse)
            if not isinstance(session, NodeSession):
                return session
            node = self.registry.nodes[session.node_id]
            info = req.pool
            error = self._op_error(req.op, session.node_epoch, op_digest(payload))
            if (
                error
                or req.node_epoch != session.node_epoch
                or not node.initial_open.manifest
                or SSD_CAPABILITY in session.capabilities
                or POOL_KINDS[info.kind].service_io
            ):
                return NodePoolAddResponse(Status.REJECTED, error or "invalid pool run")
            error = self.registry._pool_error(
                node.initial_open, info, set(session.rm_domains)
            )
            if (
                error
                or info.capacity % info.page_size
                or wire_size(req) > POOL_FRAME_BYTES
            ):
                return NodePoolAddResponse(Status.REJECTED, error or "invalid geometry")
            previous = node.add_ops.get(req.op.seq)
            if previous is not None and previous[0] != req.op.digest:
                return NodePoolAddResponse(Status.REJECTED, "conflicting pool add op")
            existing = self.catalog.pool(info.pool_id)
            if existing:
                if existing.info == info and existing.state == PoolState.ACTIVE:
                    return NodePoolAddResponse(
                        Status.OK, registration=existing.registration
                    )
                return NodePoolAddResponse(
                    Status.REJECTED, "conflicting pool registration"
                )
            if req.released_pool and req.released_pool not in node.quarantined_pools:
                return NodePoolAddResponse(Status.REJECTED, "unknown quarantined pool")
            if (
                info.pool_id in node.quarantined_pools
                and info.pool_id != req.released_pool
            ):
                return NodePoolAddResponse(Status.REJECTED, "owned pool is quarantined")
            if (
                len(node.registrations)
                + len(node.quarantined_pools)
                - bool(req.released_pool)
                >= MAX_POOLS_PER_NODE
            ):
                return NodePoolAddResponse(Status.REJECTED, "node pool limit reached")
            pool = self.catalog.register_pool(info, session.epoch_seq)
            node.quarantined_pools.discard(req.released_pool)
            node.add_ops[req.op.seq] = req.op.digest, False
            if info.rm_domain and info.device_id:
                session.rm_domains[info.rm_domain] |= {info.device_id}
            node.registrations.append(PoolRegistration(info, pool.registration, False))
            node.pool_version += 1
            return NodePoolAddResponse(Status.OK, registration=pool.registration)

    def node_pool_remove(self, req, payload):
        with self.lock:
            session = self._node_session(req, NodePoolRemoveResponse)
            if not isinstance(session, NodeSession):
                return session
            node = self.registry.nodes[session.node_id]
            error = self._op_error(req.op, session.node_epoch, op_digest(payload))
            if (
                error
                or req.node_epoch != session.node_epoch
                or not node.initial_open.manifest
                or POOL_RECLAIM_CAPABILITY not in session.capabilities
            ):
                return NodePoolRemoveResponse(
                    Status.REJECTED, error or "invalid pool run"
                )
            previous = node.add_ops.get(req.op.seq)
            if previous is not None:
                digest, kept = previous
                if digest != req.op.digest:
                    return NodePoolRemoveResponse(
                        Status.REJECTED, "conflicting pool op"
                    )
                return NodePoolRemoveResponse(Status.OK, kept=kept)
            pool = self.catalog.pool(req.pool_id)
            row = next(
                (
                    r
                    for r in node.registrations
                    if r.pool.pool_id == req.pool_id
                    and r.registration == req.registration
                ),
                None,
            )
            if (
                row is None
                or pool is None
                or pool.state != PoolState.ACTIVE
                or pool.registration != req.registration
            ):
                return NodePoolRemoveResponse(
                    Status.REJECTED, "unknown pool registration"
                )
            if pool.entries and not req.with_keys:
                return NodePoolRemoveResponse(Status.REJECTED, "pool has entries")
            # No lookup pins a key between this check and the removal
            kept = req.with_keys and self.catalog.pool_held(pool)
            if not kept:
                self.catalog.detach_pool(pool)
                node.registrations.remove(row)
                node.removed_pools.add(req.pool_id)
                node.pool_version += 1
            # Ops at or below the ack are never sent again
            for seq in [s for s in node.add_ops if s <= req.op.ack]:
                del node.add_ops[seq]
            node.add_ops[req.op.seq] = req.op.digest, kept
            return NodePoolRemoveResponse(Status.OK, kept=kept)

    def _check_fixed_open(self, req):
        node = self.registry.nodes.get(req.node_id)
        if not node or node.gone or not node.initial_open.manifest:
            return
        if node.quarantined_pools or len(node.registrations) > MAX_BATCH:
            raise OpenError(Status.REJECTED, "split OPEN required")
        if node.host_boot_id == req.host_boot_id:
            listed = set(req.pools)
            if any(
                row.pool.rm_domain and row.pool not in listed
                for row in node.registrations
            ):
                raise OpenError(
                    Status.REJECTED, "fixed OPEN cannot verify existing regions"
                )

    def node_open(self, req: NodeOpenRequest, payload: dict) -> NodeOpenResponse:
        try:
            assembled = self._assemble_manifest(req) if req.manifest else None
            with self.lock:
                header = req
                if req.manifest:
                    req, quarantine = self._manifest(req, assembled)
                else:
                    self._check_fixed_open(req)
                result = self.registry.node_open(req, self._clock())
                if req.manifest:
                    self.registry.nodes[req.node_id].quarantined_pools = quarantine
                    with self._manifest_lock:
                        staged = self._manifests.get(req.node_id)
                        if staged and staged[0] == header:
                            del self._manifests[req.node_id]
                return result
        except OpenError as e:
            return NodeOpenResponse(
                status=e.status, error=str(e), server_epoch=self.server_epoch
            )

    def node_heartbeat(
        self, req: NodeHeartbeatRequest, payload: dict
    ) -> NodeHeartbeatResponse:
        with self.lock:
            session = self._node_session(req, NodeHeartbeatResponse)
            if not isinstance(session, NodeSession):
                return session
            rejected = self._too_many(req.usage, NodeHeartbeatResponse, "usage entries")
            if rejected:
                return rejected
            return self.registry.node_heartbeat(session, req, self._clock())

    def node_orphans(
        self, req: NodeOrphansRequest, payload: dict
    ) -> NodeOrphansResponse:
        with self.lock:
            session = self._node_session(req, NodeOrphansResponse)
            if not isinstance(session, NodeSession):
                return session
            return self.registry.node_orphans(session, req.cursor)

    def node_close(self, req: NodeCloseRequest, payload: dict) -> NodeCloseResponse:
        with self.lock:
            session = self._node_session(req, NodeCloseResponse)
            if not isinstance(session, NodeSession):
                return session
            self.registry.node_close(session, req.mode, self._clock())
            return NodeCloseResponse(status=Status.OK)

    def node_recover_list(
        self, req: NodeRecoverListRequest, payload: dict
    ) -> NodeRecoverListResponse:
        with self.lock:
            session = self._node_session(req, NodeRecoverListResponse)
            if not isinstance(session, NodeSession):
                return session
            return self.registry.recover_list(session, req.pool_id, req.cursor)

    def worker_exit(self, req: WorkerExitRequest, payload: dict) -> WorkerExitResponse:
        digest = op_digest(payload)
        with self.lock:
            session = self._node_session(req, WorkerExitResponse)
            if not isinstance(session, NodeSession):
                return session
            rejected = self._too_many(req.workers, WorkerExitResponse, "workers")
            if rejected:
                return rejected

            def run(batch: _Batch) -> WorkerExitResponse:
                logger.info(
                    "node %s reports %d workers ended (%s)",
                    session.node_id,
                    len(req.workers),
                    req.cause,
                )
                batch.applying = True
                batch.outcomes.extend(self.registry.worker_exit(session, req.workers))
                return WorkerExitResponse(status=Status.OK, items=batch.outcomes)

            return self._run_op(
                req.op,
                node_origin(session.node_epoch),
                session.node_id,
                digest,
                WorkerExitResponse,
                len(req.workers),
                run,
            )

    def admin_delete(
        self, req: AdminDeleteRequest, payload: dict
    ) -> AdminDeleteResponse:
        """Block requests to the owning nodes, which retire."""
        with self.lock:
            rejected = self._too_many(req.items, AdminDeleteResponse, "items")
            if rejected:
                return rejected
            items = self.registry.delete(req.items)
            return AdminDeleteResponse(status=Status.OK, items=items)

    # ====================================================== worker session

    def worker_open(self, req: WorkerOpenRequest, payload: dict) -> WorkerOpenResponse:
        with self.lock:
            now = self._clock()
            try:
                return self.registry.worker_open(req, now)
            except OpenError as e:
                # with the epoch: a worker tells a restarted MaruServer
                return WorkerOpenResponse(
                    status=e.status, error=str(e), server_epoch=self.server_epoch
                )

    def worker_heartbeat(
        self, req: WorkerHeartbeatRequest, payload: dict
    ) -> WorkerHeartbeatResponse:
        with self.lock:
            session = self._worker_session(req, WorkerHeartbeatResponse, probe_ok=True)
            if not isinstance(session, WorkerSession):
                return session
            self.registry.worker_heartbeat(session, self._clock())
            return WorkerHeartbeatResponse(status=Status.OK)

    def worker_close(
        self, req: WorkerCloseRequest, payload: dict
    ) -> WorkerCloseResponse:
        with self.lock:
            session = self._worker_session(req, WorkerCloseResponse, probe_ok=True)
            if not isinstance(session, WorkerSession):
                return session
            self.registry.worker_close(session)
            return WorkerCloseResponse(status=Status.OK)

    # ===================================================== lookup and pin

    def probe(self, req: ProbeRequest, payload: dict) -> ProbeResponse:
        with self.lock:
            session = self._lookup_session(req, ProbeResponse, probe_ok=True)
            if not isinstance(session, WorkerSession):
                return session
            rejected = self._too_many(req.items, ProbeResponse, "items")
            if rejected:
                return rejected
            requester = self.registry.requester(session, self._clock())
            items = []
            for key in req.items:
                selection = self.catalog.select(key, requester)
                location = None
                if req.with_locations and selection.entry is not None:
                    location = selection.entry.location
                items.append(
                    ItemOutcome(
                        selection.result,
                        location=location,
                        reason=selection.reason,
                        pool_registration=selection.entry.pool.registration
                        if location is not None
                        else 0,
                    )
                )
            return ProbeResponse(status=Status.OK, items=items)

    def lookup_and_pin(
        self, req: LookupAndPinRequest, payload: dict
    ) -> LookupAndPinResponse:
        digest = op_digest(payload)
        with self.lock:
            session = self._lookup_session(req, LookupAndPinResponse, probe_ok=False)
            if not isinstance(session, WorkerSession):
                return session
            rejected = self._too_many(req.keys, LookupAndPinResponse, "keys")
            if rejected:
                return rejected

            def run(batch: _Batch) -> LookupAndPinResponse:
                requester = self.registry.requester(session, self._clock())
                batch.applying = True
                batch.answer = answer = LookupAnswer()
                for key in req.keys:
                    self._lookup_one(
                        Key(req.namespace, key), requester, session, answer
                    )
                return answer.response()

            return self._run_op(
                req.op,
                worker_origin(session.incarnation),
                session.node_id,
                digest,
                LookupAndPinResponse,
                len(req.keys),
                run,
            )

    def _lookup_one(
        self, key: Key, requester, session: WorkerSession, answer: LookupAnswer
    ) -> None:
        selection = self.catalog.select(key, requester)
        entry = selection.entry
        if selection.result == ItemResult.HIT:
            assert entry is not None
            pin_id = self.pins.pin(
                key,
                entry.location,
                session.token,
                HolderKind.WORKER,
                keep_on_departure=self.registry.keep_pin_on_departure(
                    session, entry.pool
                ),
            )
            try:
                self.registry.record_access(entry.pool, entry.location)
            except BaseException:
                self.pins.unpin(pin_id)  # a failed item leaves no pin
                raise
            answer.add_hit(entry.location, entry.pool.registration, pin_id)
        else:
            answer.add_result(selection.result, selection.reason)

    def unpin(self, req: UnpinRequest, payload: dict) -> UnpinResponse:
        """Release only pins owned by the requesting session."""
        with self.lock:
            now = self._clock()
            error = self._epoch_error(req)
            worker = node = None
            if error is None:
                worker = self.registry.worker_session(req.session, now)
                node = None if worker else self.registry.node_session(req.session, now)
                if worker is None and node is None:
                    error = "session is unknown, closed or expired"
            if error is not None:
                return UnpinResponse(status=Status.EPOCH, error=error)
            if worker is not None and worker.role == SessionRole.PROBE:
                return UnpinResponse(
                    status=Status.REJECTED, error="a probe session may only PROBE"
                )
            rejected = self._too_many(req.pin_ids, UnpinResponse, "pin_ids")
            if rejected:
                return rejected
            items = []
            for pin_id in req.pin_ids:
                pin = self.pins.get(pin_id)
                if pin is None:
                    items.append(ItemOutcome(ItemResult.OK))
                    continue
                mine = pin.holder == req.session
                if mine:
                    self.pins.unpin(pin_id)
                    items.append(ItemOutcome(ItemResult.OK))
                else:
                    items.append(ItemOutcome(ItemResult.REJECTED))
            return UnpinResponse(status=Status.OK, items=items)

    # =================================================== publish and remove

    def commit(self, req: CommitRequest, payload: dict) -> CommitResponse:
        digest = op_digest(payload)
        with self.lock:
            session = self._node_session(req, CommitResponse)
            if not isinstance(session, NodeSession):
                return session
            rejected = self._too_many(req.items, CommitResponse, "items")
            if rejected:
                return rejected
            if SSD_CAPABILITY not in session.capabilities and any(
                POOL_KINDS[item.location.kind].service_io for item in req.items
            ):
                return CommitResponse(
                    status=Status.REJECTED, error="service I/O pools are not served"
                )

            def run(batch: _Batch) -> CommitResponse:
                errors = [
                    self.catalog.check_commit(session.node_id, session.epoch_seq, item)
                    for item in req.items
                ]
                # No finalizer is kept here: such an item is no plain commit
                for i, raw in enumerate(payload["items"]):
                    if raw.get("finalizer"):
                        errors[i] = "a finalizer is not served"
                batch.applying = True
                for item, error in zip(req.items, errors, strict=True):
                    if error is not None:
                        logger.debug("COMMIT %s rejected: %s", item.key, error)
                        batch.outcomes.append(ItemOutcome(ItemResult.REJECTED))
                    else:
                        batch.outcomes.append(self.catalog.commit(item))
                return CommitResponse(status=Status.OK, items=batch.outcomes)

            return self._run_op(
                req.op,
                node_origin(session.node_epoch),
                session.node_id,
                digest,
                CommitResponse,
                len(req.items),
                run,
            )

    def retire(self, req: RetireRequest, payload: dict) -> RetireResponse:
        digest = op_digest(payload)
        with self.lock:
            session = self._node_session(req, RetireResponse)
            if not isinstance(session, NodeSession):
                return session
            rejected = self._too_many(req.items, RetireResponse, "items")
            if rejected:
                return rejected
            if SSD_CAPABILITY not in session.capabilities and any(
                POOL_KINDS[item.location.kind].service_io for item in req.items
            ):
                return RetireResponse(
                    status=Status.REJECTED, error="service I/O pools are not served"
                )

            def run(batch: _Batch) -> RetireResponse:
                batch.applying = True
                for item in req.items:
                    batch.outcomes.append(
                        self.catalog.retire(session.node_id, item.key, item.location)
                    )
                return RetireResponse(status=Status.OK, items=batch.outcomes)

            return self._run_op(
                req.op,
                node_origin(session.node_epoch),
                session.node_id,
                digest,
                RetireResponse,
                len(req.items),
                run,
            )

    # =========================================================== admin

    def check_policy(self) -> None:
        """Reload the policy file when its mtime changes; a bad file keeps
        the policy in force."""
        if self._policy_file is None:
            return
        try:
            mtime = os.stat(self._policy_file).st_mtime_ns
        except OSError as e:
            # Keep the loaded policy, but retry a restored file even if its
            # mtime equals the one seen before it disappeared.
            self._policy_mtime = None
            if self._policy_failed != -1:
                logger.error("policy file unreadable, keeping the policy: %s", e)
                self._policy_failed = -1
            return
        if mtime == self._policy_mtime:
            return
        try:
            preserved = load_policy(self._policy_file)
        except PolicyError as e:
            # retried on the next pass: it may have been read mid-write
            if self._policy_failed != mtime:
                logger.error("policy file invalid, keeping the policy: %s", e)
                self._policy_failed = mtime
            return
        self._policy_mtime = mtime
        self._policy_failed = None
        with self.lock:
            if self.catalog.set_preserved(preserved):
                self.registry.policy_version += 1
                logger.info("policy reloaded: %d preserved keys", len(preserved))

    def stats(self) -> dict:
        with self.lock:
            catalog = self.catalog.stats()
            return {
                "keys": catalog.keys,
                "locations": catalog.locations,
                "pools": catalog.pools,
                "pins": len(self.pins),
                "nodes": len(self.registry.nodes),
                "worker_sessions": len(self.registry.worker_sessions()),
                **self.registry.orphan_stats(self._clock()),
                "blocks_waiting": self.registry.blocks_waiting(),
            }

    # ========================================================= maintenance

    def maintain(self, give_up: bool = True) -> int:
        """One step of at most maintenance_budget work (plus, when
        ``give_up``, the scan for nodes to give up, O(nodes)); returns the
        work done, the budget when more may be left."""
        with self.lock:
            now = self._clock()
            budget = self.maintenance_budget
            work = self.registry.give_up(now, budget) if give_up else 0
            work += self.registry.maintain(now, budget - work)
            work += self.catalog.sweep(budget - work)
            return work

    def ensure_started(self) -> None:
        """Start the maintenance thread (on the first multi-storage request)."""
        if self._thread is not None:
            return
        with self._thread_lock:
            if self._thread is None and not self._stop.is_set():
                self._thread = threading.Thread(
                    target=self._maintenance_loop, name="ms-maintenance", daemon=True
                )
                self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._thread_lock:
            thread = self._thread
        if thread is not None:
            thread.join(timeout=5.0)

    def _maintenance_loop(self) -> None:
        while not self._stop.wait(self.maintenance_interval_s):
            try:
                self.check_policy()
                work = self.maintain()
                # Python locks are unfair: pause between steps so waiting
                # requests get the lock
                while work >= self.maintenance_budget:
                    if self._stop.wait(MAINTENANCE_YIELD_S):
                        return
                    work = self.maintain(give_up=False)
            except Exception:
                logger.error("multi-storage maintenance failed", exc_info=True)
