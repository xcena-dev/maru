# SPDX-License-Identifier: Apache-2.0
"""Worker-owned RDMA staging and explicit GPU consumer ownership."""

from __future__ import annotations

import copy
import logging
import os
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial

from maru_common.remote_protocol import TransferEnd
from maru_common.storage_types import (
    Location,
    PoolKind,
    ReadPeer,
    StagePeer,
    StorageUnavailableError,
    WriteAgent,
)
from maru_handler.storage.lease import RELEASED_VIEW
from maru_handler.storage.staging import StagingBuffer
from maru_remote.transport import NixlTransport

from .remote_stage import RemoteStages, StageBatch, StageRead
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
    incremental: bool = False
    page_size: int = 0
    stage: StagePeer | None = None


@dataclass(eq=False)
class WriteBuffer:
    view: memoryview
    slot: int
    location: Location | None
    agent: WriteAgent | None
    size: int
    released: bool = False
    sending: bool = False


def _transport(config, name):
    from maru_remote.checked import require_checked_transport

    require_checked_transport(os.environ)
    from maru_remote.native_agent import NativeNixlAgent

    agent = NativeNixlAgent(name, progress_thread=True, event_timeout_us=1000)
    params = {"ucx_devices": config.rdma_device} if config.rdma_device else {}
    agent.create_backend("UCX", params)
    return NixlTransport(name, agent=agent)


class StagingAllocationError(RuntimeError):
    """Staging allocation or registration failed with confirmed cleanup."""


def _same_range(old, new) -> bool:
    """Two descriptors of one registered memory range (a newer registration
    of a pool keeps its range and changes only the geometry)."""
    return (old.kind, old.base, old.metadata) == (new.kind, new.base, new.metadata)


class WorkerRdma(StagingReader):
    def __init__(
        self,
        config,
        page_size,
        *,
        transport_factory=None,
        progress=True,
        quarantine_max=None,
        on_lost=None,
    ):
        # The owner's handler for a lost StorageService connection
        self._on_lost = on_lost
        self._slot_mode = "wait"
        self._write_pending = {}
        self._submitted_writes = set()
        self.name = f"maru-direct-{uuid.uuid4().hex}"
        try:
            staging = StagingBuffer(
                config.rdma_staging_size or max(1 << 30, 64 * page_size), page_size
            )
        except (MemoryError, OSError) as exc:
            raise StagingAllocationError("cannot allocate worker staging") from exc
        self._init_reader(config, staging)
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
        self._write_range_lock = threading.Lock()
        self._loaded: dict[str, bytes] = {}
        self._read_ranges = {}
        self._write_ranges = {}
        self.installed = (None, 0)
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
            try:
                self.transport.register(
                    self.staging.address, self.staging.nbytes, "worker-staging"
                )
            except Exception as exc:
                raise StagingAllocationError("cannot register worker staging") from exc
        except BaseException:
            try:
                if self.transport is not None:
                    self.transport.close()
                if not self.staging.close():
                    raise RuntimeError("worker staging still owned")
            except Exception as exc:
                _KEPT_UNTIL_EXIT.append(self)
                raise RuntimeError("worker staging cleanup unconfirmed") from exc
            raise
        if progress:
            self._thread = threading.Thread(
                target=self._run, name="maru-rdma-progress", daemon=True
            )
            self._thread.start()

    @property
    def write_slots(self):
        return self.slot_count - int(self.slot_count * self.config.rdma_load_reserve)

    def _acquire_gate(self, deadline=None, *, offthread=True):
        if not offthread and self.stages.connected:
            return self.gate.acquire(False)
        if deadline is None and (load := self.stages.current_load) is not None:
            remaining = load.deadline - time.monotonic()
            return remaining > 0 and self.gate.acquire(timeout=remaining)
        remaining = (
            self.config.rdma_timeout_s
            if deadline is None
            else deadline - time.monotonic()
        )
        return self.gate.acquire(timeout=max(0.0, remaining))

    @contextmanager
    def _post_gate(self, deadline):
        if self.stopped.is_set():
            yield "generation"
            return
        with self.transport.post_lock(deadline) as acquired:
            if acquired and self._acquire_gate(deadline):
                try:
                    yield ""
                finally:
                    self.gate.release()
                return
        yield "gate_busy" if acquired else "transport_busy"

    def advance(self, *, drop_credits=False):
        """Invalidate reads before a lifecycle operation drops their pins."""
        with self.gate:
            self._advance()
            if drop_credits:
                with self._slot_available:
                    self._credit_agents.clear()

    def attach_connection(self, conn, *, drop_credits):
        with self.gate:
            self._set_connection(None if conn.closed else conn)
            if drop_credits:
                with self._slot_available:
                    self._credit_agents.clear()

    def connection_lost(self, conn):
        with self.gate:
            if self._connection is conn:
                self._set_connection(None)

    def _set_connection(self, conn):
        with self._slot_available:
            self._connection = conn
            self._slot_available.notify_all()
        self.installed = (None, 0)
        self._write_ranges.clear()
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
            if not self._slot_available.acquire(False):
                return True
            try:
                return bool(
                    self._flights
                    or self._writing
                    or self._write_pending
                    or self.stopped.is_set()
                )
            finally:
                self._slot_available.release()
        finally:
            self.gate.release()

    def reading_source(self):
        with self.gate:
            return any(
                not f.peer.stage and f.pending is not None and not f.pending.completed
                for f in self._flights
            )

    def stop(self):
        super().stop()
        self.stop_slot_waits()

    def _load(self, name, metadata, *, read=False):
        with self.gate:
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

    def notify_peers(self, peers: list[ReadPeer], conn=_STANDALONE, *, append=False):
        """Order peer changes with read posting and handoff. Appended rows of
        a pool already known replace it only with a higher registration of
        the same range; a conflicting row ends the connection."""
        conflict = False
        with self.gate:
            if self.closed or self.stopped.is_set() or self._connection is not conn:
                return
            if peers and getattr(conn, "peers_withdrawn", False):
                return
            entries = self._peers.copy() if append else {}
            for peer in peers:
                if conflict:
                    break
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
                        pool.metadata if peer.incremental else peer.agent_metadata,
                        peer.incremental,
                        pool.page_size if peer.incremental else 0,
                        peer.stage,
                    )
                    old = self._peers.get(pool_id)
                    current = entries.get(pool_id)
                    if (
                        old is not None
                        and old.node_id == access.node_id
                        and old.node_epoch == access.node_epoch
                        and access.conn_gen < old.conn_gen
                    ):
                        entries[pool_id] = old
                        continue
                    if (
                        append
                        and access.incremental
                        and current is not None
                        and current != access
                        and (current.node_id, current.node_epoch, current.conn_gen)
                        == (access.node_id, access.node_epoch, access.conn_gen)
                    ):
                        if access.pool_registration < current.pool_registration:
                            continue
                        if (
                            access.pool_registration == current.pool_registration
                            or access.agent_name != current.agent_name
                            or not _same_range(current, access)
                        ):
                            conflict = True
                            break
                    entries[pool_id] = old if old == access else access
            if not conflict:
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
        if conflict:
            self._drop_connection(conn)
            return
        self._wake.set()
        if entries:
            self.refresh_peers()

    def _drop_connection(self, conn):
        """A row or offer contradicts what this connection installed: its
        connection ends, as on a loss."""
        logger.error("conflicting pool registration; dropping the connection")
        if self._on_lost is not None and conn is not _STANDALONE:
            self._on_lost(conn)
        else:
            self.connection_lost(conn)
        if conn is not _STANDALONE:
            conn.close()

    def refresh_peers(self):
        """Reconnect failed read peers outside the request path."""
        ready = {}
        with self._peer_lock:
            with self.gate:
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
                if access.incremental:
                    # Each registered range once: a newer registration of a
                    # pool reuses its range
                    ranges = self._read_ranges.setdefault(name, set())
                    loaded = (access.kind, access.base, access.metadata)
                    try:
                        if ranges and not self.transport.peer_ready_hint(name):
                            if self.transport.disconnect(name):
                                ranges.clear()
                            self._read_retry_at[name] = time.monotonic() + RECONNECT_S
                            continue
                        if loaded not in ranges and self.transport.add_range(
                            name, access.metadata
                        ):
                            ranges.add(loaded)
                        if loaded in ranges and self.transport.peer_ready_hint(name):
                            ready[pool_id] = access
                    except Exception:
                        if self.transport.disconnect(name):
                            ranges.clear()
                        self._read_retry_at[name] = time.monotonic() + RECONNECT_S
                        ready = {p: a for p, a in ready.items() if a.agent_name != name}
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
            and not getattr(self._connection, "peers_withdrawn", False)
            and (not flight.peer.stage or not self._connection.closed)
            and flight.generation == self.generation
            and flight.current()
            and self._peers.get(flight.location.pool_id) is flight.peer
            and self._ready_peers.get(flight.location.pool_id) is flight.peer
        )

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
            or (
                peer.incremental
                and (
                    peer.page_size <= 0
                    or loc.offset % peer.page_size
                    or loc.length > peer.page_size
                )
            )
        ):
            reason = "bad_location"
        return peer, reason

    def post_reads(self, batch, *, offthread=True):
        """Post reserved reads by peer, with ownership and checks under the gate."""
        by_peer = {}
        for flight in batch:
            by_peer.setdefault(flight.peer.agent_name, []).append(flight)
        try:
            for flights in by_peer.values():
                deadline = min(r.deadline for f in flights for r in f.waiters)
                with self._post_gate(deadline) as busy:
                    if busy:
                        for flight in flights:
                            for request in flight.waiters:
                                request.reason = busy
                                request.ready.set()
                    else:
                        self._post_reads(flights)
        finally:
            self._wake.set()

    def progress(self):
        if self.stopped.is_set() or not (
            self._flights or self._releases or self._write_pending or self._pin_waiters
        ):
            return False
        if not self.gate.acquire(False):
            return True
        try:
            pending = {
                f.pending
                for f in self._flights
                if f.pending is not None and not f.pending.finished
            }
        finally:
            self.gate.release()
        with self._slot_available:
            pending.update(self._write_pending)
        stages = {p.batch for p in pending if isinstance(p, StageRead)}
        for batch in stages:
            batch.poll()
        for transfer in pending:
            if isinstance(transfer, StageRead):
                continue
            if self.stopped.is_set():
                return False
            self.transport.poll_nowait(transfer)
        if not self.gate.acquire(False):
            return True
        try:
            if self.stopped.is_set():
                return False
            with self._slot_available:
                if self._releases:
                    while self._releases:
                        self._releases.popleft()()
                    self._slot_available.notify_all()
            active, unpins = self._advance_reads()
        finally:
            self.gate.release()
        with self._slot_available:
            for transfer, buffers in list(self._write_pending.items()):
                if transfer.finished and not self.stopped.is_set():
                    del self._write_pending[transfer]
                    for buffer in buffers:
                        self._release_write_slot(buffer)
            active = active or bool(self._write_pending)
        for request in unpins:
            if not self.stopped.is_set():
                self.release_pin(request)
        return active

    def release(self, read):
        if self.stopped.is_set() or read._released:
            return
        if not self.gate.acquire(False):
            with self._slot_available:
                self._releases.append(partial(self._release_read, read))
                self._slot_available.notify_all()
            self._wake.set()
            return
        try:
            self._release_read(read)
        finally:
            self.gate.release()

    def _joined(self, flight, request):
        if isinstance(flight.pending, StageRead) and flight.pending.lease:
            self.release_pin(request)

    def _defer_unpin(self, request):
        if request.flight and isinstance(request.flight.pending, StageRead):
            return
        super()._defer_unpin(request)

    def _item_pending(self, pending, flight):
        return pending[flight] if isinstance(pending, dict) else pending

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
            if not self._connection.attach_response.ssd_frame_items:
                return None
            return StageBatch(self.stages, valid).submit()
        return self.transport.post_locked(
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

    def bind_credits(
        self, credits, agent, node_id, node_epoch, conn=_STANDALONE, *, wait=False
    ):
        agent = copy.deepcopy(agent)
        domain = agent.domain
        if (
            domain.node_id != node_id
            or domain.node_epoch != node_epoch
            or domain.instance != self.config.instance_id
            or domain.number <= 0
        ):
            return False

        def current():
            old = self._domain_agents.get(domain)
            return (
                not self.stopped.is_set()
                and not self.closed
                and self._connection is conn
                and domain not in self._retired_domains
                and self._agent_domains.get(agent.agent_name, domain) == domain
                and (
                    old is None
                    or (
                        old.agent_name == agent.agent_name
                        and (agent.incremental or old == agent)
                    )
                )
            )

        conflict = False
        try:
            with self._write_range_lock if agent.incremental else self._peer_lock:
                with self.gate:
                    if not current():
                        return False
                    if agent.incremental:
                        known = self._write_ranges.get(domain, {})
                install = None
                if agent.incremental:
                    if (credits and agent.pools) or len(agent.pools) > 1:
                        return False
                    if agent.pools:
                        pool = agent.pools[0]
                        if (
                            pool.pool_registration <= 0
                            or pool.page_size <= 0
                            or pool.capacity < pool.page_size
                        ):
                            return False
                        previous = known.get(pool.pool_id)
                        if previous is not None and previous != pool:
                            # Only a higher registration of the same range replaces
                            # the descriptor; credits bound before keep theirs
                            if pool.pool_registration < previous.pool_registration:
                                return False
                            if (
                                pool.pool_registration == previous.pool_registration
                                or not _same_range(previous, pool)
                            ):
                                conflict = True
                        if previous is None:
                            try:
                                if not self.transport.add_range(
                                    agent.agent_name,
                                    pool.metadata,
                                    wait_s=self.config.rdma_timeout_s if wait else None,
                                ):
                                    return None
                            except Exception:
                                return False
                        install = pool
                    if conflict or any(c.pool_id not in known for c in credits):
                        return False
                    agent.pools = [
                        known[p] for p in dict.fromkeys(c.pool_id for c in credits)
                    ]
                elif not self._load(agent.agent_name, agent.agent_metadata):
                    return False
                pools = {p.pool_id: p for p in agent.pools}
                with self.gate, self._slot_available:
                    if not current():
                        return False
                    for credit in credits:
                        pool = pools.get(credit.pool_id)
                        if (
                            pool is None
                            or pool.pool_registration <= 0
                            or (
                                agent.incremental
                                and (
                                    credit.length != pool.page_size
                                    or credit.offset % pool.page_size
                                )
                            )
                            or credit.offset < 0
                            or credit.length <= 0
                            or credit.offset + credit.length > pool.capacity
                            or pool.kind != credit.kind
                        ):
                            return False
                    if any(
                        c in self._credit_agents
                        and self._credit_agents[c].domain != domain
                        for c in credits
                    ):
                        return False
                    if install is not None:
                        self._write_ranges.setdefault(domain, {})[install.pool_id] = (
                            install
                        )
                        self.installed = (domain, install.pool_registration)
                    self._domain_agents[domain] = agent
                    self._agent_domains[agent.agent_name] = domain
                    self._credit_agents.update((credit, agent) for credit in credits)
            return agent
        finally:
            if conflict:
                self._drop_connection(conn)

    def domain_retired(self, domain):
        with self._slot_available:
            return domain in self._retired_domains

    def owns_credit(self, credit):
        with self._slot_available:
            return credit in self._credit_agents

    def forget_credits(self, credits, conn=_STANDALONE):
        with self.gate, self._slot_available:
            if self._connection is not conn:
                return
            for credit in credits:
                self._credit_agents.pop(credit, None)

    def discard_retired_credit(self, credit):
        """Called by the exclusive owner of an unused credit."""
        with self._slot_available:
            agent = self._credit_agents.get(credit)
            if agent is None or agent.domain not in self._retired_domains:
                return False
            self._credit_agents.pop(credit, None)
            return True

    def at_write_limit(self):
        with self._slot_available:
            return len(self._writing) >= self.write_slots

    def submitting_write(self, buffer):
        with self._slot_available:
            self._submitted_writes.add(buffer)

    def stop_slot_waits(self):
        with self._slot_available:
            if self._slot_mode == "wait":
                self._slot_mode = "nowait"
            self._slot_available.notify_all()

    def alloc_write(self, credit, size, wait_s=0.0):
        if not 0 < size <= self.staging.slot_bytes or (credit and size > credit.length):
            return None
        with self._slot_available:
            connection = self._connection
            promoting = wait_s is None
            if promoting and connection is None:
                raise StorageUnavailableError("remote worker unavailable")

            def room():
                return self._free and len(self._writing) < self.write_slots

            def release_pending():
                return self._submitted_writes or (
                    self._releases and len(self._writing) < self.write_slots
                )

            if promoting or wait_s > 0:
                self._slot_available.wait_for(
                    lambda: (
                        room()
                        or self._connection is not connection
                        or (promoting and not release_pending())
                        or self._slot_mode != "wait"
                        or self.stopped.is_set()
                    ),
                    wait_s,
                )
            if self.stopped.is_set() or self._slot_mode == "closed":
                if credit is None:
                    raise StorageUnavailableError("remote staging closed")
                return None
            if not room() or self._connection is not connection:
                return None
            agent = self._credit_agents.get(credit)
            if credit is not None and (
                agent is None or agent.domain in self._retired_domains
            ):
                return None
            slot = self._free.popleft()
            buffer = WriteBuffer(
                self.staging.view(slot)[:size], slot, credit, agent, size
            )
            self._writing.add(buffer)
            return buffer

    def release_write(self, buffer):
        with self._slot_available:
            if not buffer.sending:
                self._release_write_slot(buffer)

    def write(self, buffer):
        return self.write_batch([buffer])[buffer]

    def write_batch(self, buffers: list[WriteBuffer]) -> dict[WriteBuffer, TransferEnd]:
        """Post the completed D2H copies in one WRITE per peer."""
        ends = dict.fromkeys(buffers, TransferEnd.NOT_POSTED)
        by_peer = {}
        for buffer in ends:
            if buffer.agent is not None:
                by_peer.setdefault(buffer.agent.agent_name, []).append(buffer)
        for peer, group in by_peer.items():
            self._write_peer(peer, group, ends)
        return ends

    def _prepare_writes(self, buffers, busy):
        posted = []
        pairs = []
        with self._slot_available:
            if self.stopped.is_set():
                return posted, pairs
            for buffer in buffers:
                if buffer.released or buffer.sending:
                    continue
                binding = self._credit_agents.pop(buffer.location, None)
                if (
                    busy
                    or self.closed
                    or self._connection is None
                    or binding is not buffer.agent
                    or binding.domain in self._retired_domains
                    or buffer.size > buffer.location.length
                ):
                    self._release_write_slot(buffer)
                    continue
                pool = next(
                    p for p in binding.pools if p.pool_id == buffer.location.pool_id
                )
                pairs.append(
                    (
                        self.staging.addr(buffer.slot),
                        pool.base + buffer.location.offset,
                        buffer.size,
                    )
                )
                buffer.sending = True
                posted.append(buffer)
        return posted, pairs

    def _write_peer(self, peer, buffers, ends):
        deadline = time.monotonic() + self.config.rdma_timeout_s
        with self._post_gate(deadline) as busy:
            if busy:
                # The deadline bounds the post only; returning the owned slots
                # and credit bindings waits for the gate.
                if not self.stopped.is_set():
                    with self.gate:
                        self._prepare_writes(buffers, busy)
                return
            posted, pairs = self._prepare_writes(buffers, busy)
            if not posted:
                return
            pending = None
            if not self.stopped.is_set() and time.monotonic() < deadline:
                try:
                    pending = self.transport.post_locked("WRITE", peer, pairs)
                except Exception as exc:
                    pending = getattr(exc, "pending_transfer", None)
            if pending is None:
                with self._slot_available:
                    for buffer in posted:
                        self._release_write_slot(buffer)
                return
        while (
            not self.stopped.is_set()
            and not pending.finished
            and time.monotonic() < deadline
        ):
            self.transport.poll_nowait(pending)
            if not pending.finished:
                time.sleep(0.0002)
        with self.gate, self._slot_available:
            stopped = self.stopped.is_set()
            end = (
                TransferEnd.DONE
                if pending.completed and not stopped
                else TransferEnd.UNKNOWN
            )
            ends.update(dict.fromkeys(posted, end))
            if end == TransferEnd.UNKNOWN and not stopped:
                self._retired_domains.update(buffer.agent.domain for buffer in posted)
                self._submitted_writes.difference_update(posted)
                self._slot_available.notify_all()
            if pending.finished and not stopped:
                for buffer in posted:
                    self._release_write_slot(buffer)
            else:
                self._write_pending[pending] = posted
                self._wake.set()

    def _release_write_slot(self, buffer):
        if not buffer.released and not self.stopped.is_set():
            buffer.sending = False
            buffer.released = True
            buffer.view = RELEASED_VIEW
            self._writing.discard(buffer)
            self._submitted_writes.discard(buffer)
            self._free.append(buffer.slot)
            self._slot_available.notify_all()

    def close(self):
        with self.gate, self._slot_available:
            self._advance()
            if not self.stopped.is_set():
                self._credit_agents.clear()
            self.closed = True
            self._slot_mode = "closed"
            self._slot_available.notify_all()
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
        with self._write_range_lock, self._peer_lock:
            if not keep and not self.stopped.is_set():
                try:
                    self.transport.close()
                    return self.staging.close()
                except Exception:
                    logger.exception("RDMA staging cleanup failed")
        _KEPT_UNTIL_EXIT.append(self)
        return False

    def _run(self):
        while True:
            with self.gate:
                if self.closed:
                    return
            active = self.progress()
            self._wake.wait(0.0002 if active else None)
            self._wake.clear()
