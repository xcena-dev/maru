# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared read registration and independently revoked write registrations."""

from __future__ import annotations

import errno
import fcntl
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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from maru_common.remote_protocol import AgentsRequest
from maru_common.storage_types import PoolInfo, RemotePool, WriteAgent, WriteDomain
from maru_remote.auth import load_key
from maru_remote.checked import require_checked_transport
from maru_remote.exporter import NixlExporter
from maru_remote.progress import ConnectProgress
from maru_remote.transport import NixlTransport

from .peer_ops import WriterClosedError, WriterLimitError, peer_node
from .remote_server import TcpRemoteServer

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
        self.exporter = NixlExporter(self.transport)
        self.progress = ConnectProgress(self.transport)
        self.server: TcpRemoteServer | None = None
        self._lock = threading.Condition()
        self._maps: dict[str, mmap.mmap] = {}
        self._read_maps = {}
        self._write_maps = {}
        self._infos: list[PoolInfo] = []
        self.pool_registrations: dict[str, int] = {}
        self._writers: dict[WriteDomain, _Writer] = {}
        # In-progress writers own their registrations until their cleanup ends.
        self._pending: dict[WriteDomain, float] = {}
        self._failed_writers: dict[WriteDomain, _Writer] = {}
        self._closed_domains: set[WriteDomain] = set()
        self._agents: dict[str, tuple[str, bytes]] = {}
        self._closed = False

    def attach(self, info: PoolInfo, memory: mmap.mmap) -> None:
        self._maps[info.pool_id] = memory
        self.register(info, memory, read=True, write=True)

    def register(self, info, memory, *, read, write):
        self._infos.append(info)
        if read:
            self._read_maps[info.pool_id] = memory
            self.exporter.attach(info.pool_id, memory)
        if write:
            self._write_maps[info.pool_id] = memory

    def _pools(self, exporter: NixlExporter) -> list[RemotePool]:
        pools = []
        for info in self._infos:
            export = exporter.export(info.pool_id)
            if export is not None:
                pools.append(
                    RemotePool(
                        info.pool_id,
                        info.kind,
                        info.pool_generation,
                        info.capacity,
                        export.base,
                        export.metadata,
                        self.pool_registrations[info.pool_id],
                    )
                )
        return pools

    def remote_pools(self) -> list[RemotePool]:
        return self._pools(self.exporter)

    def _check_domain(self, domain: WriteDomain) -> None:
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
                    for d in (*self._writers, *self._pending, *self._failed_writers)
                )
                >= self.domains_max
            ):
                raise WriterLimitError("write domain limit")
            self._pending[domain] = deadline
        transport = None
        try:
            name = f"{self.name}-write-{uuid.uuid4().hex}"
            transport = self._make_transport(name)
            entry = _Writer(
                transport, NixlExporter(transport), ConnectProgress(transport), name
            )
            for pool_id, memory in self._write_maps.items():
                with self._lock:
                    self._check_domain(domain)
                    if time.monotonic() >= deadline:
                        raise TimeoutError("writer setup timed out")
                entry.exporter.attach(pool_id, memory)
            agent = self._agent(domain, entry)
            installed = {}
            while True:
                with self._lock:
                    self._check_domain(domain)
                    if time.monotonic() >= deadline:
                        raise TimeoutError("writer setup timed out")
                    if installed == self._agents:
                        self._writers[domain] = entry
                        del self._pending[domain]
                        self._lock.notify_all()
                        return agent
                    agents = self._agents.copy()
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
                elif transport is not None:
                    transport.close()
            finally:
                with self._lock:
                    del self._pending[domain]
                    if entry is not None:
                        self._failed_writers[domain] = entry
                    self._lock.notify_all()
            raise

    def _agent(self, domain, entry):
        return WriteAgent(
            domain, entry.name, entry.transport.metadata(), self._pools(entry.exporter)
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
            if domain in self._pending:
                return False
            if domain in self._failed_writers:
                raise RuntimeError("private write registration cleanup failed")
            self._revoke_writer(domain)
            return True

    def _close_writer(self, entry):
        for pool_id in self._write_maps:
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
            *[(w.transport, w.progress) for w in self._writers.values()],
        ]

    def agents(self, origin: str, request: AgentsRequest) -> None:
        with self._lock:
            if self._closed:
                raise ValueError("agent updates closed")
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
        if self._closed:
            return
        names = [n for n, (o, _) in self._agents.items() if o == origin]
        self.agents(origin, AgentsRequest(remove=names))

    def close(self) -> None:
        with self._lock:
            self._revoke()
            for memory in self._maps.values():
                memory.close()
            self._maps.clear()
            self._writers.clear()

    def revoke(self) -> None:
        """Fence every registration, keeping mappings and RM holds alive."""
        with self._lock:
            self._revoke()

    def _revoke(self) -> None:
        self._closed = True
        # Revoke the credentials already visible to peers immediately. Private
        # setup cannot publish after _closed and owns its in-progress cleanup.
        for domain in list(self._writers):
            self._revoke_writer(domain)
        for pool_id in self._read_maps:
            self.exporter.detach(pool_id)
        self.progress.close()
        self.transport.close()
        while self._pending:
            remaining = min(self._pending.values()) - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("private writer cleanup exceeded its setup deadline")
            self._lock.wait(remaining)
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
    device = rs.rdma_device if not run.role.ssd or netdev else ""
    if netdev and run.make_transport is None:
        # SSD write visibility is qualified on RC.
        tls = [t.strip().split(":")[0] for t in os.environ["UCX_TLS"].split(",")]
        if not any(t.startswith("rc") for t in tls) or any(
            t.startswith("dc") for t in tls
        ):
            netdev = None

    def make(name):
        if run.make_transport is not None:
            return run.make_transport(name, device)
        require_checked_transport(os.environ, ordered_writes=run.role.ssd)
        return NixlTransport(name, ucx_device=device)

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
        capabilities=run.capabilities(),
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
        connection_closed=run.role.connection_closed,
    )
    return parts
