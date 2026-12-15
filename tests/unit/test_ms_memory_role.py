# SPDX-License-Identifier: Apache-2.0
"""Memory-node lifetime, registration and worker-direct data access."""

import dataclasses
import os
import socket
import tempfile
import threading
import time
from contextlib import ExitStack, closing
from types import SimpleNamespace

import pytest

from maru_common.protocol import MessageType
from maru_common.remote_protocol import (
    REMOTE_WIRE_VERSION,
    AgentMetadata,
    AgentsRequest,
    HelloRequest,
    RemoteWriteDoneRequest,
    ReserveRequest,
    TransferEnd,
    Written,
    peer_origin,
)
from maru_common.remote_protocol import (
    RemoteMessageType as Code,
)
from maru_common.serializer import op_digest
from maru_common.storage_types import (
    MEMORY_CAPABILITY,
    REMOTE_CAPABILITY,
    STAGED_STORE_CAPABILITY,
    WORKER_RDMA_CAPABILITY,
    Key,
    OpRef,
    Status,
    WriteDomain,
)
from maru_remote.auth import load_key, write_key
from maru_remote.transport import TransferState
from maru_shm.ipc import GetAccessResp
from maru_shm.types import AccessType
from maru_storage_service.config import RemoteServerConfig
from maru_storage_service.remote_client import RemoteConnection
from maru_storage_service.service import StorageService
from tests.unit.ms_fake_server import FakeMaruServer
from tests.unit.ms_node_helpers import (
    PAGE,
    FakeRm,
    free_port,
    node_config,
    remove_tree,
    short_tmpdir,
)
from tests.unit.remote_fakes import reset_fake_agents
from tests.unit.remote_transport_fakes import FakeTransport, mapped

A = peer_origin("gpu-a", "run-a")
DOMAIN = WriteDomain("gpu-a", "run-a", "instance", 1)


def call(fn, origin, req):
    result, event = [], threading.Event()

    def done(answer):
        result.append(answer)
        event.set()

    fn(origin, req, done)
    assert event.wait(5)
    assert len(result) == 1
    return result[0]


class MemoryEnv:
    def __init__(self):
        self.directory = short_tmpdir()
        self.fake = FakeMaruServer()
        self.key_path = f"{self.directory}/maru.key"
        write_key(self.key_path)
        config = node_config(
            self.fake.url, f"{self.directory}/unused.sock", role="memory"
        )
        self.config = dataclasses.replace(
            config,
            remote_server=RemoteServerConfig(
                f"127.0.0.1:{free_port()}", self.key_path, 2 * PAGE, 8 * PAGE
            ),
        )
        self.nodes, self.clients = [], []
        self.seq = 0
        self.node = self.start()
        self.ops = self.node.role.ops
        self.parts = self.node.role.parts

    def start(self, **options):
        node = StorageService(
            self.config,
            make_transport=lambda name, device: FakeTransport(name),
            rpc_timeout_s=0.15,
            evict_interval_s=100,
            **options,
        )
        self.nodes.append(node)
        node.start()
        return node

    def op(self, origin=A):
        self.seq += 1
        return OpRef(origin, self.seq, b"", 0)

    def reserve(self, pages=1, domain=DOMAIN):
        origin = peer_origin(domain.node_id, domain.node_epoch)
        return call(
            self.ops.reserve,
            origin,
            ReserveRequest(self.op(origin), pages, domain=domain),
        )

    def write(self, credits, domain=DOMAIN, end=TransferEnd.DONE, key="k"):
        origin = peer_origin(domain.node_id, domain.node_epoch)
        return call(
            self.ops.write_done,
            origin,
            RemoteWriteDoneRequest(
                self.op(origin),
                [
                    Written(Key("ns", f"{key}{i}"), c, PAGE, end)
                    for i, c in enumerate(credits)
                ],
                domain,
            ),
        )

    def connect(self, **changes):
        req = HelloRequest(
            REMOTE_WIRE_VERSION,
            "gpu-a",
            "run-a",
            "boot",
            123,
            self.node.server.server_epoch,
            "",
            b"",
            PAGE,
            1,
            [REMOTE_CAPABILITY, WORKER_RDMA_CAPABILITY],
        )
        req = dataclasses.replace(req, **changes)
        conn, answer = RemoteConnection.open(
            self.parts.server.address, load_key(self.key_path), req, 3
        )
        self.clients.append(conn)
        return conn, answer

    def send(self, conn, code, req):
        req = dataclasses.replace(
            req, op=dataclasses.replace(req.op, digest=op_digest(req))
        )
        return conn.call(code, req, 3)

    def close(self):
        for conn in self.clients:
            conn.close()
        for node in reversed(self.nodes):
            node.stop()
        self.fake.close()
        remove_tree(self.directory)


@pytest.fixture
def refill_done(memory, monkeypatch):
    done = threading.Event()
    refill = memory.parts._refill_spare

    def run():
        try:
            refill()
        finally:
            done.set()

    monkeypatch.setattr(memory.parts, "_refill_spare", run)
    return done


@pytest.fixture
def memory():
    reset_fake_agents()
    env = MemoryEnv()
    yield env
    env.close()
    reset_fake_agents()


@pytest.mark.parametrize("fail_revoke", [False, True])
def test_failed_fd_region_registration_aborts_start(tmp_path, fail_revoke, monkeypatch):
    from maru_storage_service.drivers import cxl

    fake = FakeMaruServer()
    rm = FakeRm()
    key_path = str(tmp_path / "remote.key")
    write_key(key_path)
    config = node_config(
        fake.url,
        str(tmp_path / "unused.sock"),
        role="memory",
        cxl_pages=16,
        region_pages=8,
    )
    config = dataclasses.replace(
        config, remote_server=RemoteServerConfig("127.0.0.1:0", key_path, 2 * PAGE)
    )
    regions = [rm.region(8 * PAGE) for _ in range(2)]
    for region in regions:
        region.handle.offset = 0
        region.dax_path = region.device_uuid = ""
        region.access_type = AccessType.FD
    rm.regions[config.node_id] = regions
    rm.capacity = 0
    mappings = []
    events = []
    replies = []
    hold, unhold = rm.node_hold, rm.unhold
    map_region = cxl.map_region

    def track_mapping(*args):
        mapping = map_region(*args)
        mappings.append(mapping)
        return mapping

    monkeypatch.setattr(cxl, "map_region", track_mapping)

    def node_hold(*args, **kwargs):
        hold(*args, **kwargs)
        with tempfile.TemporaryFile(dir=tmp_path) as backing:
            backing.truncate(8 * PAGE)
            access = GetAccessResp(length=8 * PAGE, map_fd=os.dup(backing.fileno()))
        replies.append(access)
        return access

    def node_unhold(*args):
        events.append(("unhold", tuple(mapping.closed for mapping in mappings)))
        unhold(*args)

    rm.node_hold = node_hold
    rm.unhold = node_unhold

    class Transport(FakeTransport):
        def register(self, address, size, tag=""):
            if events:
                raise RuntimeError("NIC registration failed")
            events.append(("register", tag))
            return super().register(address, size, tag)

        def deregister(self, handle):
            events.append(("deregister", tuple(mapping.closed for mapping in mappings)))
            if fail_revoke:
                raise RuntimeError("NIC revocation failed")
            super().deregister(handle)

    node = StorageService(
        config, region_source=rm, make_transport=lambda name, _device: Transport(name)
    )
    try:
        with pytest.raises(RuntimeError, match="NIC registration failed"):
            node.start()
        assert not fake.requests(MessageType.NODE_OPEN)
        assert node.role.parts.server._server_epoch is None
        assert len(mappings) == 2
        assert events[1] == ("deregister", (False, False))
        if fail_revoke:
            assert "NIC revocation failed" in node.teardown_failed
            assert events[2:] == []
            assert all(not mapping.closed for mapping in mappings)
            assert all(node.own_holder in rm.holds[r.handle.region_id] for r in regions)
        else:
            assert node.teardown_failed is None
            assert events[2:] == [("unhold", (True, True))] * 2
            assert not any(rm.holds.values())
    finally:
        if node.teardown_failed is not None:
            fail_revoke = False
            node.role.parts.close()
            node.tier("local_cxl").after_transfers_closed()
            node._ownership.close()
        else:
            node.stop()
        for access in replies:
            if access.map_fd is not None:
                os.close(access.map_fd)
        fake.close()


def test_memory_run_exports_before_serving_and_uses_no_data_mover(memory):
    node, parts = memory.node, memory.parts
    assert node.local is None
    conn, hello = memory.connect()
    assert hello.status == Status.OK and set(hello.capabilities) == {
        MEMORY_CAPABILITY,
        STAGED_STORE_CAPABILITY,
    }
    assert hello.boot == node.server.host_boot_id
    assert hello.hint_actions == []
    assert hello.agent_name == parts.name
    (pool,) = hello.pools
    assert pool.pool_registration == node.pool_registrations[pool.pool_id] > 0
    assert pool.base and pool.metadata
    with socket.socket(socket.AF_UNIX) as probe:
        assert probe.connect_ex(f"{memory.directory}/unused.sock") != 0
    assert not conn.closed


def test_workers_write_and_read_directly_through_separate_registrations(memory):
    conn, hello = memory.connect()
    gpu = FakeTransport("worker")
    source, addr = mapped(PAGE, 7)
    gpu.register(addr, PAGE)
    assert (
        conn.call(
            Code.AGENTS, AgentsRequest(add=[AgentMetadata("worker", gpu.metadata())]), 3
        ).status
        == Status.OK
    )
    reserved = memory.send(
        conn, Code.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    assert reserved.status == Status.OK
    (credit,) = reserved.credits
    writer = reserved.write_agent
    assert writer.domain == DOMAIN and writer.agent_name != hello.agent_name
    peer = gpu.add_peer(writer.agent_metadata)
    (pool,) = writer.pools
    assert pool.pool_registration > 0
    assert (
        gpu.post("WRITE", peer, [(addr, pool.base + credit.offset, PAGE)]).poll_state()
        == TransferState.DONE
    )
    result = memory.send(
        conn,
        Code.WRITE_DONE,
        RemoteWriteDoneRequest(
            memory.op(),
            [Written(Key("ns", "data"), credit, PAGE, TransferEnd.DONE)],
            DOMAIN,
        ),
    )
    assert result.items[0].result == "ADDED"
    reader = gpu.add_peer(hello.pools[0].metadata)
    source[:] = bytes(PAGE)
    assert (
        gpu.post(
            "READ", reader, [(addr, hello.pools[0].base + credit.offset, PAGE)]
        ).poll_state()
        == TransferState.DONE
    )
    assert source[:] == bytes([7]) * PAGE
    gpu.close()
    source.close()


def test_unchecked_transport_is_refused_before_an_agent_is_created(memory, monkeypatch):
    from maru_remote.checked import UncheckedTransportError

    memory.node.stop()
    monkeypatch.setenv("UCX_TLS", "tcp")
    node = StorageService(memory.config)
    with pytest.raises(UncheckedTransportError):
        node.start()
    assert node.wait_finished(0) and node.teardown_failed is None


def test_listener_failure_does_not_open_a_catalog_session(memory):
    other = StorageService(
        dataclasses.replace(memory.config, node_id="other"),
        make_transport=lambda name, device: FakeTransport(name),
    )
    with pytest.raises(OSError):
        other.start()
    assert "other" not in memory.fake.nodes
    assert other.wait_finished(0) and other.teardown_failed is None


def test_a_failed_revocation_keeps_all_mappings_until_process_restart(
    memory, monkeypatch
):
    memory.reserve()
    transport = memory.parts._writers[DOMAIN].transport
    with monkeypatch.context() as patch:
        patch.setattr(
            transport,
            "deregister",
            lambda _: (_ for _ in ()).throw(RuntimeError("busy")),
        )
        memory.node.stop()
        assert memory.node.teardown_failed is not None
        assert memory.parts._maps and all(
            not m.closed for m in memory.parts._maps.values()
        )
        assert transport.agent.regs
    memory.parts.close()
    for tier in memory.node._tiers.values():
        tier.close()
    memory.node._ownership.close()


def test_agents_are_idempotent_bounded_per_gpu_node_and_connect_each_registration(
    memory,
):
    parts = memory.parts
    parts.agents_max = 2
    workers = [FakeTransport(f"worker{i}") for i in range(3)]
    adds = [AgentMetadata(w.agent.name, w.metadata()) for w in workers]
    req = AgentsRequest(add=adds[:2])
    assert call(memory.ops.agents, A, req).status == Status.OK
    assert call(memory.ops.agents, A, req).status == Status.OK
    assert (
        call(memory.ops.agents, A, AgentsRequest(add=adds[2:])).status
        == Status.REJECTED
    )
    next_run = peer_origin(DOMAIN.node_id, "run-b")
    assert (
        call(memory.ops.agents, next_run, AgentsRequest(add=adds[2:])).status
        == Status.REJECTED
    )
    memory.reserve()
    writer = parts._writers[DOMAIN]
    assert set(parts._agents) <= parts.transport.agent.peers
    assert set(parts._agents) <= writer.transport.agent.peers
    assert set(parts._agents) <= writer.progress.expecting()
    assert (
        call(memory.ops.agents, A, AgentsRequest(remove=[adds[0].agent_name])).status
        == Status.OK
    )
    assert (
        call(memory.ops.agents, next_run, AgentsRequest(add=adds[2:])).status
        == Status.OK
    )
    for worker in workers:
        worker.close()


@pytest.mark.parametrize("expired", [False, True])
def test_private_writer_tracks_agent_changes_until_its_setup_deadline(
    memory, monkeypatch, expired
):
    parts = memory.parts
    now = time.monotonic()
    monkeypatch.setattr(
        "maru_storage_service.memory_node.time", SimpleNamespace(monotonic=lambda: now)
    )
    add = parts._add
    loaded = []
    with ExitStack() as stack:
        records = {}
        for name in ("keep", "one", "two", "three"):
            worker = stack.enter_context(closing(FakeTransport(name)))
            records[name] = AgentMetadata(name, worker.metadata())

        def update(names, remove=()):
            req = AgentsRequest(add=[records[n] for n in names], remove=list(remove))
            assert call(memory.ops.agents, A, req).status == Status.OK

        def change(transport, name, metadata):
            nonlocal now
            add(transport, name, metadata)
            if transport is parts.transport:
                return
            loaded.append(name)
            if name == "one":
                update(["two"], ["one"])
                if expired:
                    now += 10
            elif name == "two":
                update(["three"], ["two"])

        update(["keep", "one"])
        monkeypatch.setattr(parts, "_add", change)
        request = ReserveRequest(
            memory.op(), 1, domain=DOMAIN, writer_setup_timeout_s=5
        )
        reply = call(memory.ops.reserve, A, request)
        if expired:
            assert loaded == ["keep", "one"]
            assert (
                reply.domain_fenced and not reply.credits and reply.write_agent is None
            )
            other = memory.reserve(domain=dataclasses.replace(DOMAIN, number=2))
            assert other.credits
        else:
            assert reply.status == Status.OK and len(reply.credits) == 1
            assert loaded == ["keep", "one", "two", "three"]
            assert parts._writers[DOMAIN].transport.agent.peers == {"keep", "three"}


@pytest.mark.parametrize("field", ["owner", "name", "metadata", "size"])
def test_invalid_agent_updates_are_rejected_before_metadata_is_exposed(memory, field):
    worker = FakeTransport("worker")
    record = AgentMetadata("worker", worker.metadata())
    assert call(memory.ops.agents, A, AgentsRequest(add=[record])).status == Status.OK
    origin = A
    if field == "owner":
        origin = peer_origin("other", "run")
    elif field == "name":
        record = dataclasses.replace(record, agent_name="")
    elif field == "metadata":
        record = dataclasses.replace(record, agent_metadata=b"changed")
    else:
        record = dataclasses.replace(record, agent_metadata=b"x" * ((1 << 20) + 1))
    assert (
        call(memory.ops.agents, origin, AgentsRequest(add=[record])).status
        == Status.REJECTED
    )
    assert memory.parts._agents == {"worker": (A, worker.metadata())}
    worker.close()


def test_failed_batch_undoes_new_peers_and_keeps_requested_removals(
    memory, monkeypatch
):
    parts = memory.parts
    with ExitStack() as stack:
        records = []
        for name in ("keep", "replace", "last"):
            worker = stack.enter_context(closing(FakeTransport(name)))
            records.append(AgentMetadata(name, worker.metadata()))
        assert (
            call(memory.ops.agents, A, AgentsRequest(add=records[:2])).status
            == Status.OK
        )
        memory.reserve()
        writer = parts._writers[DOMAIN].transport
        load = writer.add_peer
        remove = writer.remove_peer
        loads = []
        removals = []

        def refuse_last(metadata):
            loads.append(metadata)
            if metadata == records[-1].agent_metadata:
                raise RuntimeError("peer metadata refused")
            return load(metadata)

        def remove_peer(name):
            removals.append(name)
            remove(name)

        monkeypatch.setattr(writer, "add_peer", refuse_last)
        monkeypatch.setattr(writer, "remove_peer", remove_peer)
        request = AgentsRequest(remove=["replace"], add=records)
        assert call(memory.ops.agents, A, request).status == Status.REJECTED
        assert loads == [r.agent_metadata for r in records[1:]]
        assert removals == ["replace", "replace"]
        assert parts._agents == {"keep": (A, records[0].agent_metadata)}
        assert writer.agent.peers == parts.transport.agent.peers == {"keep"}
        assert not memory.node.ended


def test_write_domain_agent_limit_counts_failed_registrations(memory, monkeypatch):
    from tests.unit.test_ms_peer_ops import fail_fence, fence

    parts = memory.parts
    parts.domains_max = 1
    memory.reserve()
    with monkeypatch.context() as patch:
        fail_fence(memory, patch)
        assert fence(memory).result == "failure"
        other = dataclasses.replace(DOMAIN, number=2)
        full = memory.reserve(domain=other)
        assert full.status == Status.OK and not full.credits
        assert len(parts._writers) == 1
    assert fence(memory).result == "success"
    assert memory.reserve(domain=other).credits


def test_hint_is_explicitly_unsupported_and_old_capabilities_are_refused(memory):
    from maru_common.remote_protocol import RemoteHintRequest
    from maru_common.storage_types import HintAction

    conn, response = memory.connect()
    assert response.status == Status.OK
    assert (
        conn.call(Code.HINT, RemoteHintRequest(HintAction.READ_HINT, "r"), 3).status
        == Status.REJECTED
    )
    _, refused = memory.connect(capabilities=[REMOTE_CAPABILITY, "stage_v1"])
    assert refused.status == Status.REJECTED and refused.pools == []


def test_memory_command_reports_key_errors_without_creating_a_transport(
    memory, monkeypatch, capsys
):
    from maru_storage_service import cli

    memory.node.stop()
    missing = dataclasses.replace(
        memory.config,
        remote_server=dataclasses.replace(
            memory.config.remote_server, key_file=f"{memory.directory}/missing"
        ),
    )
    assert cli.serve(missing) == cli.EXIT_START
    assert "cannot start" in capsys.readouterr().err


def test_uncertain_agent_update_ends_the_run_and_revokes_registrations(memory):
    worker = FakeTransport("actual-name")
    request = AgentsRequest(add=[AgentMetadata("declared-name", worker.metadata())])
    assert call(memory.ops.agents, A, request).status == Status.REJECTED
    assert memory.node.wait_finished(5) and memory.node.new_run
    assert memory.node.teardown_failed is None
    assert not memory.parts.transport.agent.peers
    assert not memory.parts.transport.agent.regs
    worker.close()


def test_add_failure_after_native_install_ends_the_run(memory, monkeypatch):
    agent = memory.parts.transport.agent
    load = agent.add_remote_agent

    def partial_install(metadata):
        load(metadata)
        raise RuntimeError("peer load incomplete")

    monkeypatch.setattr(agent, "add_remote_agent", partial_install)
    with closing(FakeTransport("worker")) as worker:
        request = AgentsRequest(add=[AgentMetadata("worker", worker.metadata())])
        assert call(memory.ops.agents, A, request).status == Status.REJECTED
        assert memory.node.wait_finished(5) and memory.node.new_run
        assert not agent.regs
