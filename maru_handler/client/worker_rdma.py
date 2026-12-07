# SPDX-License-Identifier: Apache-2.0
"""Worker-owned RDMA staging and explicit GPU consumer ownership."""

from __future__ import annotations

import copy
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass

from maru_common.remote_protocol import TransferEnd
from maru_common.storage_types import (
    Location,
    PoolKind,
    ReadPeer,
    StagePeer,
    WriteAgent,
)
from maru_handler.storage.lease import RELEASED_VIEW
from maru_handler.storage.staging import StagingBuffer
from maru_remote.transport import NixlTransport

from .remote_stage import RemoteStages, StageFrame, StageRead
from .staging_reader import _GATE_WAIT_S as _GATE_WAIT_S
from .staging_reader import StagingReader
from .storage_conn import RECONNECT_S

logger = logging.getLogger(__name__)
_KEPT_UNTIL_EXIT: list[object] = []

_STANDALONE = object()


@dataclass(frozen=True)
class PeerAccess:
    node_id: str
    node_epoch: str
    agent_name: str
    boot: str
    conn_gen: int
    generation_known: bool
    pool_registration: int
    pool_generation: int
    base: int
    capacity: int
    kind: PoolKind
    metadata: bytes
    stage: StagePeer | None = None


@dataclass(eq=False)
class WriteBuffer:
    view: memoryview
    slot: int
    location: Location
    agent: WriteAgent
    size: int
    released: bool = False


def _transport(config, name):
    from maru_remote.checked import require_checked_transport

    require_checked_transport(os.environ)
    from maru_remote.native_agent import NativeNixlAgent

    agent = NativeNixlAgent(name, progress_thread=True, event_timeout_us=1000)
    params = {"ucx_devices": config.rdma_device} if config.rdma_device else {}
    agent.create_backend("UCX", params)
    return NixlTransport(name, agent=agent)


class WorkerRdma(StagingReader):
    def __init__(
        self,
        config,
        page_size,
        *,
        transport_factory=None,
        progress=True,
        quarantine_max=None,
    ):
        self.name = f"maru-direct-{uuid.uuid4().hex}"
        self._init_reader(
            config,
            StagingBuffer(
                config.rdma_staging_size or max(1 << 30, 64 * page_size), page_size
            ),
        )
        self.kept_limit = max(
            1,
            min(
                self.staging.count // 2,
                (quarantine_max if quarantine_max is not None else self.staging.nbytes)
                // page_size,
            ),
        )
        self.stages = RemoteStages(self)
        self._peers: dict[str, PeerAccess] = {}
        self._ready_peers: dict[str, PeerAccess] = {}
        self._connection = _STANDALONE
        self._peer_lock = threading.Lock()
        self._loaded: dict[str, bytes] = {}
        self._read_retry_at: dict[str, float] = {}
        self._credit_agents: dict[Location, WriteAgent] = {}
        self._retired_domains = set()
        self._domain_agents = {}
        self._agent_domains = {}
        self._thread = None
        self.transport = None
        try:
            self.staging.cuda_register()
            self.transport = (
                transport_factory or (lambda name: _transport(config, name))
            )(self.name)
            self.transport.register(
                self.staging.address, self.staging.nbytes, "worker-staging"
            )
        except BaseException:
            try:
                if self.transport is not None:
                    self.transport.close()
                self.staging.close()
            except Exception:
                _KEPT_UNTIL_EXIT.append(self)
            raise
        if progress:
            self._thread = threading.Thread(
                target=self._run, name="maru-rdma-progress", daemon=True
            )
            self._thread.start()

    def attach_connection(self, conn, *, drop_credits):
        with self.gate:
            self._set_connection(None if conn.closed else conn)
            if drop_credits:
                self._credit_agents.clear()

    def connection_lost(self, conn):
        with self.gate:
            if self._connection is conn:
                self._set_connection(None)

    def _set_connection(self, conn):
        self._connection = conn
        self.stages.connection(None)
        self._peers = {}
        self._ready_peers = {}
        self._advance()

    def snapshot(self):
        return {
            **super().snapshot(),
            "unstage_dropped": self.stats["unstage_dropped"],
            "stage_read_failed": self.stats["stage_read_failed"],
        }

    def has_owners(self):
        if not self.gate.acquire(False):
            return True
        try:
            return bool(
                self._flights
                or self._writing
                or self._write_pending
                or self.stopped.is_set()
            )
        finally:
            self.gate.release()

    def reading_source(self):
        with self.gate:
            return any(
                not f.peer.stage and f.pending is not None and not f.pending.completed
                for f in self._flights
            )

    def _load(self, name, metadata, *, read=False):
        if self.closed or self.stopped.is_set():
            return False
        if name in self._loaded:
            if self._loaded[name] == metadata and (
                not read or self.transport.peer_ready_hint(name)
            ):
                return True
            if not self.transport.disconnect(name):
                return False
            del self._loaded[name]
        try:
            loaded = self.transport.add_peer(metadata, peer=name)
            if loaded != name:
                return False
        except Exception:
            logger.exception("cannot load RDMA peer %s", name)
            return False
        self._loaded[name] = metadata
        return True

    def notify_peers(self, peers: list[ReadPeer], conn=_STANDALONE):
        """Order peer changes with read posting and handoff."""
        with self.gate:
            if self.closed or self.stopped.is_set() or self._connection is not conn:
                return
            entries = {}
            for peer in peers:
                pools = [peer.stage.staging] if peer.stage else peer.pools
                for pool in pools:
                    pool_id = peer.stage.ssd_pool_id if peer.stage else pool.pool_id
                    access = PeerAccess(
                        peer.node_id,
                        peer.node_epoch,
                        peer.agent_name,
                        peer.boot,
                        peer.conn_gen,
                        peer.generation_known,
                        peer.stage.ssd_registration
                        if peer.stage
                        else pool.pool_registration,
                        pool.pool_generation,
                        pool.base,
                        pool.capacity,
                        PoolKind.SSD if peer.stage else pool.kind,
                        peer.agent_metadata,
                        peer.stage,
                    )
                    old = self._peers.get(pool_id)
                    if (
                        old is not None
                        and old.node_id == access.node_id
                        and old.node_epoch == access.node_epoch
                        and access.conn_gen < old.conn_gen
                    ):
                        entries[pool_id] = old
                    else:
                        entries[pool_id] = old if old == access else access
            self._peers = entries
            self.stages.connection(
                conn if any(p.stage for p in entries.values()) else None
            )
            for flight in self._flights:
                if entries.get(flight.location.pool_id) is flight.peer:
                    continue
                for request in flight.waiters:
                    if not request.decided:
                        request.reason = request._decision.setdefault(
                            "reason", "generation"
                        )
                        request.ready.set()
        self._wake.set()
        self.refresh_peers()

    def refresh_peers(self):
        """Reconnect failed read peers outside the request path."""
        ready = {}
        with self._peer_lock:
            if self.closed or self.stopped.is_set():
                return
            entries = self._peers
            for pool_id, access in entries.items():
                name = access.agent_name
                if (
                    not access.generation_known
                    or access.pool_registration <= 0
                    or not access.metadata
                    or time.monotonic() < self._read_retry_at.get(name, 0)
                ):
                    continue
                if self._load(name, access.metadata, read=True):
                    ready[pool_id] = access
                    self._read_retry_at.pop(name, None)
                else:
                    self._read_retry_at[name] = time.monotonic() + RECONNECT_S
            if self._peers is entries:
                self._ready_peers = ready

    def _valid(self, flight):
        return (
            not self.stopped.is_set()
            and not self.closed
            and self._connection is not None
            and (not flight.peer.stage or not self._connection.closed)
            and flight.generation == self.generation
            and flight.current()
            and self._peers.get(flight.location.pool_id) is flight.peer
            and self._ready_peers.get(flight.location.pool_id) is flight.peer
        )

    def start(self, outcome, generation, unpin, **kwargs):
        if outcome.location and outcome.location.kind == PoolKind.SSD:
            kwargs.setdefault("deadline", float("inf"))
        return super().start(outcome, generation, unpin, **kwargs)

    def _read_peer(self, outcome, generation, current):
        loc = outcome.location
        peer = self._ready_peers.get(loc.pool_id) if loc else None
        reason = ""
        if (
            self.closed
            or self.stopped.is_set()
            or self._connection is None
            or (peer and peer.stage and self._connection.closed)
            or generation != self.generation
            or not current()
        ):
            reason = "generation"
        elif not outcome.pin_id or not peer or self._peers.get(loc.pool_id) is not peer:
            reason = "no_peer"
        elif outcome.pool_registration != peer.pool_registration:
            reason = "stale_reg"
        elif (
            loc.kind != peer.kind
            or loc.offset < 0
            or loc.length <= 0
            or (not peer.stage and loc.offset + loc.length > peer.capacity)
            or (peer.stage and loc.offset % self.staging.slot_bytes)
            or loc.length > self.staging.slot_bytes
        ):
            reason = "bad_location"
        return peer, reason

    def _post_group(self, flight):
        return flight.peer.agent_name

    def post_reads(self, batch, *, offthread=True):
        if batch and batch[0].peer.stage:

            def post(frame):
                super(WorkerRdma, self).post_reads(frame, offthread=offthread)

            self.post_frames(
                batch,
                batch[0].peer.stage.max_frame_items,
                post,
                offthread,
                self._connection,
            )
        else:
            super().post_reads(batch, offthread=offthread)

    def _joined(self, flight, request):
        if isinstance(flight.pending, StageRead) and flight.pending.frame.decided:
            self.release_pin(request)

    def _defer_unpin(self, request):
        if request.flight and isinstance(request.flight.pending, StageRead):
            return
        super()._defer_unpin(request)

    def _item_pending(self, pending, flight):
        return pending[flight] if isinstance(pending, dict) else pending

    def _poll_read(self, pending):
        if isinstance(pending, StageRead):
            pending.frame.poll()
        else:
            super()._poll_read(pending)

    def _ended(self, flight):
        if isinstance(flight.pending, StageRead):
            return flight.pending.safe
        return super()._ended(flight)

    def _confirm_read(self, request):
        super()._confirm_read(request)
        flight = request.flight
        if not request.reason and flight and flight.peer.stage:
            if not self._valid(flight):
                request.reason = "generation"
            elif time.monotonic() >= request.deadline:
                request.reason = "timeout"

    def _submit_reads(self, valid):
        if valid[0].peer.stage:
            return StageFrame(self.stages, valid).submit()
        return self.transport.post_nowait(
            "READ",
            valid[0].peer.agent_name,
            [
                (
                    self.staging.addr(f.slot),
                    f.peer.base + f.location.offset,
                    f.location.length,
                )
                for f in valid
            ],
        )

    def bind_credits(self, credits, agent, node_id, node_epoch, conn=_STANDALONE):
        agent = copy.deepcopy(agent)
        domain = agent.domain
        old = self._domain_agents.get(domain)
        if old is not None and old != agent:
            return False
        if self._agent_domains.get(agent.agent_name, domain) != domain:
            return False
        if (
            domain in self._retired_domains
            or domain.node_id != node_id
            or domain.node_epoch != node_epoch
            or domain.instance != self.config.instance_id
            or domain.number <= 0
        ):
            return False
        with self._peer_lock:
            if not self._load(agent.agent_name, agent.agent_metadata):
                return False
        pools = {p.pool_id: p for p in agent.pools}
        with self.gate:
            if self.stopped.is_set() or self.closed or self._connection is not conn:
                return False
            for credit in credits:
                pool = pools.get(credit.pool_id)
                if (
                    pool is None
                    or pool.pool_registration <= 0
                    or credit.offset < 0
                    or credit.length <= 0
                    or credit.offset + credit.length > pool.capacity
                    or credit.length > self.staging.slot_bytes
                    or pool.kind != credit.kind
                ):
                    return False
            if any(
                c in self._credit_agents and self._credit_agents[c].domain != domain
                for c in credits
            ):
                return False
            self._domain_agents[domain] = agent
            self._agent_domains[agent.agent_name] = domain
            self._credit_agents.update((credit, agent) for credit in credits)
        return True

    def owns_credit(self, credit):
        return credit in self._credit_agents

    def forget_credits(self, credits, conn=_STANDALONE):
        with self.gate:
            if self._connection is not conn:
                return
            for credit in credits:
                self._credit_agents.pop(credit, None)

    def discard_retired_credit(self, credit):
        """Called by the exclusive owner of an unused credit."""
        agent = self._credit_agents.get(credit)
        if agent is None or agent.domain not in self._retired_domains:
            return False
        self._credit_agents.pop(credit, None)
        return True

    def alloc_write(self, credit, size):
        if not self._acquire_gate():
            return None
        try:
            agent = self._credit_agents.get(credit)
            reserve = int(self.slot_count * self.config.rdma_load_reserve)
            if (
                self.stopped.is_set()
                or self.closed
                or agent is None
                or agent.domain in self._retired_domains
                or not self._free
                or len(self._writing) >= self.slot_count - reserve
            ):
                return None
            slot = self._free.popleft()
            buffer = WriteBuffer(
                self.staging.view(slot)[:size], slot, credit, agent, size
            )
            self._writing.add(buffer)
            return buffer
        finally:
            self.gate.release()

    def release_write(self, buffer):
        with self.gate:
            if buffer not in self._write_pending:
                self.release_write_unlocked(buffer)

    def write(self, buffer):
        """Called after D2H completion; UNKNOWN pages require domain fencing."""
        pending = None
        with self.gate:
            if self.stopped.is_set() or buffer.released:
                return TransferEnd.NOT_POSTED
            binding = self._credit_agents.pop(buffer.location, None)
            if (
                self.closed
                or self._connection is None
                or binding is not buffer.agent
                or buffer.agent.domain in self._retired_domains
            ):
                return TransferEnd.NOT_POSTED
            pool = next(
                p for p in buffer.agent.pools if p.pool_id == buffer.location.pool_id
            )
            try:
                pending = self.transport.post_nowait(
                    "WRITE",
                    buffer.agent.agent_name,
                    [
                        (
                            self.staging.addr(buffer.slot),
                            pool.base + buffer.location.offset,
                            buffer.size,
                        )
                    ],
                )
            except Exception as exc:
                pending = getattr(exc, "pending_transfer", None)
                if pending is None:
                    self.release_write_unlocked(buffer)
                    return TransferEnd.NOT_POSTED
            if pending is None:
                self.release_write_unlocked(buffer)
                return TransferEnd.NOT_POSTED
        deadline = time.monotonic() + self.config.rdma_timeout_s
        while (
            not self.stopped.is_set()
            and not pending.finished
            and time.monotonic() < deadline
        ):
            self.transport.poll_nowait(pending)
            if not pending.finished:
                time.sleep(0.0002)
        with self.gate:
            if self.stopped.is_set():
                self._write_pending[buffer] = pending
                return TransferEnd.UNKNOWN
            if not pending.finished:
                self._write_pending[buffer] = pending
                self._wake.set()
            end = TransferEnd.DONE if pending.completed else TransferEnd.UNKNOWN
            if end == TransferEnd.UNKNOWN:
                self._retired_domains.add(buffer.agent.domain)
            if pending.finished:
                self.release_write_unlocked(buffer)
            return end

    def release_write_unlocked(self, buffer):
        if not buffer.released and not self.stopped.is_set():
            buffer.released = True
            buffer.view = RELEASED_VIEW
            self._writing.discard(buffer)
            self._free.append(buffer.slot)

    def close(self):
        with self.gate:
            self._advance()
            if not self.stopped.is_set():
                self._credit_agents.clear()
            self.closed = True
            keep = bool(
                self.stopped.is_set()
                or self._flights
                or self._writing
                or self._write_pending
            )
        self.stages.close()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=1)
        with self._peer_lock:
            if not keep and not self.stopped.is_set():
                try:
                    self.transport.close()
                    return self.staging.close()
                except Exception:
                    logger.exception("RDMA staging cleanup failed")
        _KEPT_UNTIL_EXIT.append(self)
        return False

    def _run(self):
        while not self.closed:
            active = self.progress()
            self._wake.wait(0.0002 if active else None)
            self._wake.clear()
