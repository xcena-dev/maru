# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared read registration and independently revoked write registrations."""

from __future__ import annotations

import errno
import fcntl
import logging
import mmap
import os
import re
import socket
import struct
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from maru_common.remote_protocol import DEFAULT_WRITER_SETUP_TIMEOUT_S, AgentsRequest
from maru_common.serializer import POOL_FRAME_BYTES
from maru_common.storage_types import (
    GRANT_PROGRESS_CAPABILITY,
    STAGED_STORE_CAPABILITY,
    RemotePool,
    WriteAgent,
    WriteDomain,
)
from maru_remote.auth import load_key
from maru_remote.checked import require_checked_transport
from maru_remote.exporter import NixlExporter
from maru_remote.progress import ConnectProgress
from maru_remote.transport import NixlTransport

from .peer_ops import (
    RegistrationBusyError,
    WriterClosedError,
    WriterLimitError,
    peer_node,
)
from .remote_server import TcpRemoteServer

logger = logging.getLogger(__name__)

AGENTS_PER_NODE = 64
WRITE_DOMAINS_PER_NODE = 64
MAX_AGENT_NAME = 256
MAX_AGENT_METADATA = 1 << 20


def agent_name(node_id: str, node_epoch: str) -> str:
    return f"maru-mem-{node_id}-{node_epoch}"


class RunOps:
    def __init__(self) -> None:
        self.target: Any = None

    def __getattr__(self, name: str) -> Any:
        if self.target is None:
            raise RuntimeError("memory node not ready")
        return getattr(self.target, name)


@dataclass
class _Writer:
    transport: NixlTransport
    exporter: NixlExporter
    progress: ConnectProgress
    name: str
    pools: dict[str, RemotePool] = field(default_factory=dict)

    def publish(self, pool):
        self.pools[pool.pool_id] = pool


class _PeerRefusedError(ValueError):
    """The transport refused a metadata load."""


class RemoteParts:
    """Mappings stay alive until every registration is revoked."""

    def __init__(
        self,
        name: str,
        make_transport: Callable[[str], NixlTransport],
        *,
        end_run: Callable[[str], None],
        agents_max: int = AGENTS_PER_NODE,
        domains_max: int = WRITE_DOMAINS_PER_NODE,
    ):
        self.name, self._make_transport = name, make_transport
        self._end_run = end_run
        self.agents_max, self.domains_max = agents_max, domains_max
        self.transport = make_transport(name)
        self.identity = self.transport.metadata()
        self.dynamic = False
        self.extension_finished = self.fence
        self._read_registering = False
        self._registering = False
        self._extending = None
        self._deferred_removals = {}
        # Published ranges in publish order; writers register only these.
        self._writable = []
        self._published = {}
        # Keeps attach and publish from sharing the registration flags.
        self._registration_lock = threading.Lock()
        self._read_stage_id = None
        self._write_stage = None
        self.exporter = NixlExporter(self.transport)
        self.progress = ConnectProgress(self.transport)
        self.server: TcpRemoteServer | None = None
        self._lock = threading.Condition()
        self._maps: dict[str, mmap.mmap] = {}
        self._failed_maps: list[mmap.mmap] = []
        self._writers: dict[WriteDomain, _Writer] = {}
        # In-progress writers own their registrations until their cleanup ends.
        self._pending: dict[WriteDomain, float] = {}
        self._failed_writers: dict[WriteDomain, _Writer] = {}
        self._revoking = set()
        self._closed_domains: set[WriteDomain] = set()
        self._agents: dict[str, tuple[str, bytes]] = {}
        self._closed = False
        self._spare: tuple[_Writer, int] | None = None
        self._refilling = False
        self._spare_registration_deadline: float | None = None
        self._close_maps_after_spare = False
        self._failed_spares: list[_Writer] = []

    def start_writers(self, setup):
        self._setup = setup
        try:
            self._fill_spare()
        except Exception:
            logger.exception("Could not prepare initial spare writer")

    @contextmanager
    def _registration(self, *, read: bool):
        with self._registration_lock:
            with self._lock:
                if self._closed:
                    raise WriterClosedError("registration closed")
                self._registering, self._read_registering = True, read
            try:
                yield
            finally:
                with self._lock:
                    self._registering = self._read_registering = False
                    self._lock.notify_all()
                    if self._closed:
                        self._revoke()
                    else:
                        for origin, names in self._deferred_removals.items():
                            self.agents(origin, AgentsRequest(remove=list(names)))
                        self._deferred_removals.clear()
        if self._closed:
            raise WriterClosedError("registration closed")

    def attach(self, pool_id: str, memory: mmap.mmap) -> None:
        """Register a prepared range for READ only."""
        with self._registration(read=True):
            try:
                self._attach_range(self.exporter, pool_id, memory)
            except Exception:
                # A partial registration owns the mapping until the transport closes.
                self._failed_maps.append(memory)
                raise
            with self._lock:
                self._maps[pool_id] = memory

    @staticmethod
    def _attach_range(exporter, pool_id, memory):
        exporter.attach(pool_id, memory)
        # Leave room for the enclosing agent, pool and protocol fields.
        if len(exporter.export(pool_id).metadata) > POOL_FRAME_BYTES - (64 << 10):
            raise ValueError("pool metadata exceeds frame budget")

    def _descriptor(self, info, registration, exporter):
        export = exporter.export(info.pool_id)
        if info.capacity > export.nbytes:
            raise ValueError(f"{info.pool_id} exceeds its registered range")
        return RemotePool(
            info.pool_id,
            info.kind,
            info.pool_generation,
            info.capacity,
            export.base,
            export.metadata,
            registration,
            info.page_size if self.dynamic else 0,
        )

    def publish(self, info, registration):
        """Return once every open writer can write the range. A pool
        published before keeps its ranges and their place in ``_writable``:
        only the descriptors change."""
        with self._registration(read=False):
            with self._lock:
                if self._closed:
                    raise WriterClosedError("registration closed")
                remote = self._descriptor(info, registration, self.exporter)
                memory = self._maps[info.pool_id]
                if info.pool_id not in self._published:
                    self._writable.append((info.pool_id, memory))
                self._published[info.pool_id] = remote
                writers = list(self._writers.items())
            for domain, entry in writers:
                with self._lock:
                    if self._closed:
                        raise WriterClosedError("registration closed")
                    if domain in self._closed_domains:
                        continue
                    registered = entry.exporter.export(info.pool_id) is not None
                    if not registered:
                        self._extending = domain
                if not registered:
                    try:
                        self._attach_range(entry.exporter, info.pool_id, memory)
                    finally:
                        with self._lock:
                            self._extending = None
                            fenced = domain in self._closed_domains
                        if fenced:
                            self.extension_finished(domain)
                with self._lock:
                    if self._closed:
                        raise WriterClosedError("registration closed")
                    if domain not in self._closed_domains:
                        entry.publish(
                            self._descriptor(info, registration, entry.exporter)
                        )
            self._extend_spare()
        return remote

    def writer_pool(self, domain, pool_id):
        with self._lock:
            self._check_domain(domain)
            return self._writers[domain].pools[pool_id]

    def register_staging(self, info, memory, registration, *, write):
        if write:
            self._write_stage = info, registration
            self._writable.append((info.pool_id, memory))
            return
        self._read_stage_id = info.pool_id
        self._attach_range(self.exporter, info.pool_id, memory)
        return self._descriptor(info, registration, self.exporter)

    def remote_pools(self) -> list[RemotePool]:
        with self._lock:
            return list(self._published.values())

    def _check_domain(self, domain: WriteDomain | None) -> None:
        if self._closed or domain in self._closed_domains:
            raise WriterClosedError("write domain closed")

    def writer(self, domain: WriteDomain, deadline: float | None = None) -> WriteAgent:
        with self._lock:
            self._check_domain(domain)
            entry = self._writers.get(domain)
            if entry is not None:
                return self._agent(domain, entry)
            if deadline is None:
                raise ValueError("write registration missing")
            if time.monotonic() >= deadline:
                raise TimeoutError("writer setup timed out")
            if (
                domain in self._pending
                or domain in self._failed_writers
                or sum(
                    d.node_id == domain.node_id
                    for d in (
                        *self._writers,
                        *self._pending,
                        *self._failed_writers,
                        *self._revoking,
                    )
                )
                >= self.domains_max
            ):
                raise WriterLimitError("write domain limit")
            self._pending[domain] = deadline
        return self._prepare_writer(domain, deadline)

    def _new_writer(self):
        name = f"{self.name}-write-{uuid.uuid4().hex}"
        transport = self._make_transport(name)
        try:
            return _Writer(
                transport, NixlExporter(transport), ConnectProgress(transport), name
            )
        except BaseException:
            transport.close()
            raise

    def _extend_spare(self):
        with self._lock:
            self._check_domain(None)
            if self._spare is None or self._spare[1] == len(self._writable):
                return
            spare, self._spare = self._spare, None
            self._refilling = True
        try:
            self._fill_spare(*spare)
        except WriterClosedError:
            raise
        except Exception:
            logger.exception("Could not extend spare writer")
            with self._lock:
                self._schedule_refill()

    def _fill_spare(self, entry=None, registered=0, deadline=None):
        registration_deadline = (
            deadline
            if deadline is not None
            else time.monotonic() + DEFAULT_WRITER_SETUP_TIMEOUT_S
        )
        try:
            if entry is None:
                entry = self._new_writer()
            while True:
                with self._lock:
                    self._check_domain(None)
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError("spare writer setup timed out")
                    if registered == len(self._writable):
                        self._spare = entry, registered
                        self._spare_registration_deadline = None
                        self._refilling = False
                        self._lock.notify_all()
                        return
                    pool_id, memory = self._writable[registered]
                    self._spare_registration_deadline = registration_deadline
                self._attach_range(entry.exporter, pool_id, memory)
                registered += 1
        except BaseException:
            try:
                if entry is not None:
                    self._close_writer(entry)
            except BaseException:
                with self._lock:
                    self._failed_spares.append(entry)
                raise
            finally:
                with self._lock:
                    self._spare_registration_deadline = None
                    self._refilling = False
                    self._lock.notify_all()
                    if self._close_maps_after_spare and not self._failed_spares:
                        self._close_maps()
            raise

    def _refill_spare(self):
        started = time.monotonic()
        try:
            self._fill_spare(deadline=started + DEFAULT_WRITER_SETUP_TIMEOUT_S)
            status = "ready"
        except Exception as exc:
            status = f"failed ({exc})"
        logger.info(
            "Spare writer setup %s (source=new elapsed=%.3fs)",
            status,
            time.monotonic() - started,
        )

    def _schedule_refill(self):
        if not self._closed and not self._refilling and self._spare is None:
            try:
                self._setup.submit(self._refill_spare)
                self._refilling = True
            except RuntimeError:
                pass  # The setup executor has stopped.

    def _prepare_writer(self, domain, deadline):
        started = time.monotonic()
        with self._lock:
            entry, registered = self._spare or (None, 0)
            self._spare = None
        source = "spare" if entry is not None else "new"
        logger.info("Preparing writer for %s (source=%s)", domain, source)
        ready = False
        try:
            if entry is None:
                entry = self._new_writer()
            transport = entry.transport
            installed = {}
            agent = None
            while True:
                with self._lock:
                    self._check_domain(domain)
                    if time.monotonic() >= deadline:
                        raise TimeoutError("writer setup timed out")
                    ranges = self._writable[registered:]
                    if agent is not None and not ranges and installed == self._agents:
                        for pool in self._published.values():
                            entry.publish(
                                self._descriptor(
                                    pool, pool.pool_registration, entry.exporter
                                )
                            )
                        self._writers[domain] = entry
                        self._schedule_refill()
                        del self._pending[domain]
                        self._lock.notify_all()
                        ready = True
                        return agent
                    agents = self._agents.copy()
                for pool_id, memory in ranges:
                    with self._lock:
                        self._check_domain(domain)
                        if time.monotonic() >= deadline:
                            raise TimeoutError("writer setup timed out")
                    self._attach_range(entry.exporter, pool_id, memory)
                    registered += 1
                if agent is None:
                    agent = self._agent(domain, entry)
                for worker, record in installed.items():
                    if agents.get(worker) != record:
                        transport.remove_peer(worker)
                for worker, record in agents.items():
                    if installed.get(worker) != record:
                        self._add(transport, worker, record[1])
                        entry.progress.expect(worker)
                installed = agents
        except BaseException:
            try:
                if entry is not None:
                    self._close_writer(entry)
                    entry = None
            finally:
                with self._lock:
                    del self._pending[domain]
                    if entry is not None:
                        self._failed_writers[domain] = entry
                    if source == "spare":
                        self._schedule_refill()
                    self._lock.notify_all()
            raise
        finally:
            logger.info(
                "Writer setup for %s %s (source=%s elapsed=%.3fs)",
                domain,
                "ready" if ready else "failed",
                source,
                time.monotonic() - started,
            )

    def _agent(self, domain, entry):
        if self.dynamic:
            return WriteAgent(domain, entry.name, b"", [], incremental=True)
        return WriteAgent(
            domain,
            entry.name,
            entry.transport.metadata(),
            [self._descriptor(*self._write_stage, entry.exporter)]
            if self._write_stage
            else [
                self._descriptor(p, p.pool_registration, entry.exporter)
                for p in self.remote_pools()
            ],
        )

    @contextmanager
    def hold_writer(self, agent: WriteAgent):
        with self._lock:
            self._check_domain(agent.domain)
            entry = self._writers.get(agent.domain)
            if entry is None or entry.name != agent.agent_name:
                raise ValueError("write registration closed")
            yield

    def fence(self, domain: WriteDomain) -> bool:
        """False while the private setup thread still owns cleanup."""
        with self._lock:
            self._closed_domains.add(domain)
            if domain == self._extending or domain in self._pending:
                return False
            if domain in self._failed_writers:
                raise RuntimeError("private write registration cleanup failed")
            entry = self._writers.pop(domain, None)
            if entry is None:
                return domain not in self._revoking
            self._revoking.add(domain)
        try:
            self._close_writer(entry)
        except BaseException:
            with self._lock:
                self._writers[domain] = entry
            raise
        finally:
            with self._lock:
                self._revoking.remove(domain)
                self._lock.notify_all()
        return True

    def _close_writer(self, entry):
        for pool_id, _ in list(self._writable):
            entry.exporter.detach(pool_id)
        entry.progress.close()
        entry.transport.close()

    def _revoke_writer(self, domain):
        entry = self._writers.get(domain) or self._failed_writers.get(domain)
        if entry is not None:
            self._close_writer(entry)
            self._writers.pop(domain, None)
            self._failed_writers.pop(domain, None)

    @staticmethod
    def _add(transport, name, metadata) -> None:
        try:
            actual = transport.add_peer(metadata)
        except (UnicodeDecodeError, MemoryError):
            # NIXL may have returned a name that the transport could not record.
            raise
        except Exception as exc:
            # A malformed NIXL blob can leave connection info under an unknown name.
            if "NIXL_ERR_MISMATCH" in str(exc):
                raise
            raise _PeerRefusedError("peer metadata refused") from exc
        if actual != name:
            raise ValueError("agent name mismatch")

    def _targets(self):
        return [
            (self.transport, self.progress),
            *[
                (w.transport, w.progress)
                for d, w in self._writers.items()
                if d not in self._closed_domains
            ],
        ]

    def agents(self, origin: str, request: AgentsRequest) -> None:
        with self._lock:
            if self._registering and request.add and not self._closed:
                raise RegistrationBusyError("registration in progress")
            if self._closed:
                raise ValueError("agent updates unavailable")
            add = {a.agent_name: a.agent_metadata for a in request.add}
            if (
                len(add) != len(request.add)
                or len(add) > self.agents_max
                or len(request.remove) > self.agents_max
            ):
                raise ValueError("agent update limit")
            for name in request.remove:
                if name in self._agents and self._agents[name][0] != origin:
                    raise ValueError("agent belongs to another run")
            if self._registering:
                self._deferred_removals.setdefault(origin, set()).update(request.remove)
                return
            for name, metadata in add.items():
                if (
                    not name
                    or len(name) > MAX_AGENT_NAME
                    or not metadata
                    or len(metadata) > MAX_AGENT_METADATA
                ):
                    raise ValueError("invalid agent metadata")
                existing = self._agents.get(name)
                if existing is not None and existing != (origin, metadata):
                    raise ValueError("agent metadata changed")
            kept = {n: a for n, a in self._agents.items() if n not in request.remove}
            kept.update({n: (origin, md) for n, md in add.items()})
            if (
                sum(peer_node(o) == peer_node(origin) for o, _ in kept.values())
                > self.agents_max
            ):
                raise ValueError("agent limit")
            targets = self._targets()
            try:
                for name in request.remove:
                    if name in self._agents:
                        for transport, _ in targets:
                            transport.remove_peer(name)
                        del self._agents[name]
                self._add_agents(targets, add, request.remove)
            except _PeerRefusedError:
                raise
            except Exception as exc:
                self._closed = True
                self._end_run(f"agent metadata update failed: {exc}")
                raise
            self._agents = kept

    def _add_agents(self, targets, add, removed) -> None:
        installed = []
        try:
            for name, metadata in add.items():
                if name in self._agents:
                    continue
                for transport, _ in targets:
                    self._add(transport, name, metadata)
                    installed.append((transport, name))
        except _PeerRefusedError as exc:
            for transport, name in reversed(installed):
                transport.remove_peer(name)
            absent = (add.keys() | removed) - self._agents.keys()
            for transport, _ in targets:
                if not transport.peer_metadata_matches(self._agents.keys(), absent):
                    raise RuntimeError("peer metadata rollback uncertain") from exc
            raise
        for name in add:
            for _, progress in targets:
                progress.expect(name)

    def forget_agents(self, origin: str) -> None:
        with self._lock:
            # Removed now, not deferred behind a registration
            self._lock.wait_for(lambda: not self._registering or self._closed)
            if self._closed:
                return
            names = [n for n, (o, _) in self._agents.items() if o == origin]
            self.agents(origin, AgentsRequest(remove=names))

    def close(self) -> None:
        with self._lock:
            self._revoke()
            if self._registering:
                raise RegistrationBusyError("pool registration in progress")
            if self._spare_registration_deadline is None:
                self._close_maps()
            else:
                self._close_maps_after_spare = True

    def _close_maps(self):
        for memory in (*self._maps.values(), *self._failed_maps):
            memory.close()
        self._maps.clear()
        self._failed_maps.clear()

    def revoke(self) -> bool:
        """Revoke public registrations. Return whether private registration ended."""
        with self._lock:
            self._revoke()
            return self._spare_registration_deadline is None

    def _revoke(self) -> None:
        self._closed = True
        self._lock.wait_for(lambda: not self._revoking)
        # Revoke the credentials already visible to peers immediately. Private
        # setup cannot publish after _closed and owns its in-progress cleanup.
        for domain in list(self._writers):
            if domain != self._extending:
                self._revoke_writer(domain)
        if self._spare is not None:
            self._close_writer(self._spare[0])
            self._spare = None
        if self._read_registering:
            return
        for pool_id in self._maps:
            self.exporter.detach(pool_id)
        if self._read_stage_id:
            self.exporter.detach(self._read_stage_id)
        self.progress.close()
        self.transport.close()
        if self._registering:
            return
        while self._pending:
            remaining = min(self._pending.values()) - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("private writer cleanup exceeded its setup deadline")
            self._lock.wait(remaining)
        if self._spare_registration_deadline is not None:
            self._lock.wait_for(
                lambda: self._spare_registration_deadline is None,
                timeout=self._spare_registration_deadline - time.monotonic(),
            )
        while self._failed_spares:
            self._close_writer(self._failed_spares[-1])
            self._failed_spares.pop()
        for domain in list(self._failed_writers):
            self._revoke_writer(domain)


def ssd_netdev(listen, device):
    """Resolve an IPv4 listener to the single physical RDMA port's netdev."""
    match = re.fullmatch(r"([a-zA-Z0-9_.-]+):([1-9][0-9]*)", device)
    if not match:
        return None
    try:
        device_dir = Path("/sys/class/infiniband") / match[1]
        function = (device_dir / "device").resolve(strict=True)
        if (function / "subsystem").resolve().name != "pci":
            return None
        port = device_dir / "ports" / match[2]
        ndevs = set()
        for entry in (port / "gid_attrs/ndevs").iterdir():
            try:
                name = entry.read_text().strip()
            except OSError as exc:
                if exc.errno == errno.EINVAL:
                    continue
                raise
            if name:
                ndevs.add(name)
        if len(ndevs) != 1:
            return None
        name = ndevs.pop()
        if (Path("/sys/class/net") / name / "device").resolve() != function:
            return None
        addr = socket.gethostbyname(listen.rpartition(":")[0])
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            info = fcntl.ioctl(probe, 0x8915, struct.pack("256s", name.encode()))
        return name if socket.inet_ntoa(info[20:24]) == addr else None
    except (OSError, ValueError):
        return None


def make_remote_parts(run) -> RemoteParts:
    config = run.config
    rs = config.remote_server
    assert rs is not None
    key = load_key(rs.key_file)
    if run.make_transport is None:
        require_checked_transport(os.environ, ordered_writes=run.role.ssd)

    netdev = ssd_netdev(rs.listen, rs.rdma_device) if run.role.ssd else None
    if netdev and run.make_transport is None:
        # SSD write visibility is qualified on RC.
        tls = [t.strip().split(":")[0] for t in os.environ["UCX_TLS"].split(",")]
        if not any(t.startswith("rc") for t in tls) or any(
            t.startswith("dc") for t in tls
        ):
            netdev = None

    def make(name):
        if run.make_transport is not None:
            return run.make_transport(name, rs.rdma_device)
        require_checked_transport(os.environ, ordered_writes=run.role.ssd)
        return NixlTransport(name, ucx_device=rs.rdma_device)

    parts = RemoteParts(
        agent_name(config.node_id, run.node_epoch),
        make,
        end_run=lambda reason: run.store.end_run(reason),
    )
    parts.server = TcpRemoteServer(
        rs.listen,
        key,
        node_id=config.node_id,
        node_epoch=run.node_epoch,
        capabilities=[
            *run.role.capabilities(),
            STAGED_STORE_CAPABILITY,
            GRANT_PROGRESS_CAPABILITY,
        ],
        netdev=netdev,
        page_size=config.page_size,
        agent_name=parts.name,
        agent_metadata=parts.transport.metadata,
        progress=parts.progress,
        ops=run.role.remote_ops,
        check_memory=run.role.check_generation,
        hint_actions=run.role.hint_actions,
        extension_hint=run.role.hint,
        extension_reserve_hint=run.role.reserve_hint,
        extension_write_end=run.role.write_end if run.role.write_ends else None,
        connection_closed=run.role.connection_closed,
        ssd=bool(run.role.ssd),
    )
    return parts
