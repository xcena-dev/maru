# SPDX-License-Identifier: Apache-2.0
"""Memory-node lifetime, registration and worker-direct data access."""

import dataclasses
import errno
import os
import socket
import tempfile
import threading
import time
from contextlib import ExitStack, closing
from pathlib import Path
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
    StageEnd,
    StageItem,
    StageRequest,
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
    SSD_REMOTE_CAPABILITY,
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
from maru_storage_service.config import RemoteServerConfig, parse_node_config
from maru_storage_service.remote_client import RemoteConnection
from maru_storage_service.service import StorageService
from tests.unit.ms_fake_server import FakeMaruServer
from tests.unit.ms_node_helpers import (
    PAGE,
    FakeRm,
    MetadataServer,
    free_port,
    node_config,
    remove_tree,
    short_tmpdir,
    wait_until,
)
from tests.unit.remote_fakes import reset_fake_agents
from tests.unit.remote_transport_fakes import FakeTransport, mapped
from tests.unit.ssd_harness import pool_file as pool_file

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
    def __init__(
        self,
        ssd_directory=None,
        rdma_device="",
        peer_limit=PAGE,
        qualified=True,
        read_limit=PAGE,
    ):
        self.directory = short_tmpdir()
        self.fake = MetadataServer() if ssd_directory else FakeMaruServer()
        self.key_path = f"{self.directory}/maru.key"
        write_key(self.key_path)
        config = node_config(
            self.fake.address if ssd_directory else self.fake.url,
            f"{self.directory}/unused.sock",
            role="memory",
        )
        self.config = dataclasses.replace(
            config,
            remote_server=RemoteServerConfig(
                f"127.0.0.1:{free_port()}", self.key_path, 2 * PAGE, 8 * PAGE
            ),
        )
        if ssd_directory:
            self.config = parse_node_config(
                {
                    "node_id": "memory",
                    "page_size": PAGE,
                    "state_dir": self.directory,
                    "server": self.fake.address,
                    "tiers": [
                        {
                            "store": "ssd",
                            "size": 16 * PAGE,
                            "path": str(ssd_directory),
                            "read_staging_size": 2 * PAGE,
                            "peer_read_max_bytes": read_limit,
                            "io_inflight_max_bytes": 2 * PAGE,
                            "write_staging_size": 4 * PAGE,
                        }
                    ],
                    "remote_server": {
                        "listen": self.config.remote_server.listen,
                        "key_file": self.key_path,
                        "peer_quarantine_max": peer_limit,
                        "rdma_device": rdma_device,
                        **(
                            {"ssd_write_qualified": qualified}
                            if qualified is not None
                            else {}
                        ),
                    },
                },
                role="memory",
            )
        self.nodes, self.clients = [], []
        self.seq = 0
        self.node = self.start()
        self.ops = self.node.role.ops
        self.parts = self.node.role.parts

    def start(self, **options):
        def transport(name, device):
            assert device == self.config.remote_server.rdma_device
            return FakeTransport(name)

        node = StorageService(
            self.config,
            make_transport=transport,
            rpc_timeout_s=0.15,
            evict_interval_s=100,
            **options,
        )
        self.nodes.append(node)
        node.start()
        return node

    def successor(self):
        old = self.node
        new = StorageService(self.config, make_transport=old.make_transport)
        new._ownership, new.ssd_file, new.staging_regions = (
            old._ownership,
            old.ssd_file,
            old.staging_regions,
        )
        self.nodes.append(new)
        old._owns_ownership = False
        return new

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
        if self.config.top.store == "ssd":
            req.capabilities.extend([SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY])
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


def fake_rdma_port(root, monkeypatch, gids, *, same_pci):
    from maru_storage_service import memory_node

    sysfs = root / "sys"
    ib = sysfs / "class/infiniband/rdma0"
    ndevs = ib / "ports/1/gid_attrs/ndevs"
    ndevs.mkdir(parents=True)
    errors = {}
    for index, value in enumerate(gids):
        entry = ndevs / str(index)
        if isinstance(value, int):
            entry.touch()
            errors[entry] = value
        else:
            entry.write_text(value)
    read_text = Path.read_text

    def read_entry(path, *args, **kwargs):
        if path in errors:
            raise OSError(errors[path], "cannot read GID netdev")
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_entry)
    pci = sysfs / "bus/pci"
    pci.mkdir(parents=True)
    first = sysfs / "devices/first"
    second = sysfs / "devices/second"
    for fn in (first, second):
        fn.mkdir(parents=True)
        (fn / "subsystem").symlink_to(pci)
    (ib / "device").symlink_to(first)
    net = sysfs / "class/net/lo"
    net.mkdir(parents=True)
    (net / "device").symlink_to(first if same_pci else second)
    monkeypatch.setattr(
        memory_node, "Path", lambda path: sysfs / Path(path).relative_to("/sys")
    )
    return "rdma0:1"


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
def memory(request, monkeypatch):
    reset_fake_agents()
    root = None
    profile = getattr(request, "param", "")
    device = ""
    if profile.startswith("ssd"):
        root = request.getfixturevalue("pool_file")[1]
        if profile in (
            "ssd",
            "ssd_two_kept",
            "ssd_read_pair",
            "ssd_default",
            "ssd_optout",
        ):
            monkeypatch.setattr(
                "maru_storage_service.memory_node.ssd_netdev", lambda *args: "lo"
            )
        elif profile != "ssd_readonly":
            gids = {
                "ssd_mismatch": ["lo"],
                "ssd_sparse": [errno.EINVAL] * 6 + ["lo", "\n", "lo"],
                "ssd_ambiguous": ["lo", "other0"],
                "ssd_gid_error": ["lo", errno.EIO],
            }[profile]
            device = fake_rdma_port(
                root, monkeypatch, gids, same_pci=profile != "ssd_mismatch"
            )
    env = MemoryEnv(
        root,
        device,
        2 * PAGE if profile == "ssd_two_kept" else PAGE,
        read_limit=2 * PAGE if profile == "ssd_read_pair" else PAGE,
        qualified=None if profile == "ssd_default" else profile != "ssd_optout",
    )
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


@pytest.mark.parametrize(
    "memory, expected_credits",
    [
        ("ssd_default", 0),
        ("ssd_optout", 0),
        ("ssd_readonly", 0),
        ("ssd_mismatch", 0),
        ("ssd_sparse", 1),
        ("ssd_ambiguous", 0),
        ("ssd_gid_error", 0),
    ],
    indirect=["memory"],
)
def test_ssd_advertises_read_staging_and_grants_only_qualified_writes(
    memory, expected_credits
):
    conn, hello = memory.connect()
    assert hello.status == Status.OK and SSD_REMOTE_CAPABILITY in hello.capabilities
    assert hello.stage and not hello.pools
    grant = memory.send(
        conn, Code.RESERVE, ReserveRequest(memory.op(), 1, domain=DOMAIN)
    )
    assert grant.status == Status.OK and len(grant.credits) == expected_credits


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


@pytest.mark.parametrize("memory", ["dram", "ssd"], indirect=True)
def test_workers_write_and_read_through_separate_registrations(memory):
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
    if hello.stage:
        assert hello.pools == []
        read_pool = hello.stage.staging
        assert read_pool.pool_id != pool.pool_id == credit.pool_id
        req = StageRequest(
            1,
            "worker",
            hello.stage.ssd_registration,
            [
                StageItem(
                    Key("ns", "data"),
                    memory.fake.server.ms_service.catalog.locations(Key("ns", "data"))[
                        0
                    ].location,
                )
            ],
            1000,
        )
        ready = conn.call(Code.STAGE, req, 3)
        assert ready.items[0].end == StageEnd.READY
        offset = ready.items[0].offset
    else:
        read_pool = hello.pools[0]
        offset = credit.offset
    reader = gpu.add_peer(read_pool.metadata)
    source[:] = bytes(PAGE)
    assert (
        gpu.post("READ", reader, [(addr, read_pool.base + offset, PAGE)]).poll_state()
        == TransferState.DONE
    )
    assert source[:] == bytes([7]) * PAGE
    gpu.close()
    source.close()


@pytest.mark.parametrize(
    "memory, tls, ordering, expected",
    [
        ("dram", "tcp", None, None),
        ("dram", "rc", "yes", "yes"),
        ("ssd_default", "rc", "yes", None),
        ("ssd_default", "rc", None, "no"),
    ],
    indirect=["memory"],
)
def test_memory_transport_settings_at_startup(
    memory, monkeypatch, tls, ordering, expected
):
    from maru_remote.checked import UncheckedTransportError

    memory.node.stop()
    setting = "UCX_IB_PCI_RELAXED_ORDERING"
    monkeypatch.setenv("UCX_TLS", tls)
    if ordering is None:
        monkeypatch.delenv(setting, raising=False)
    else:
        monkeypatch.setenv(setting, ordering)

    def transport(name, **kwargs):
        assert expected is not None and os.environ.get(setting) == expected
        return FakeTransport(name, **kwargs)

    monkeypatch.setattr("maru_storage_service.memory_node.NixlTransport", transport)
    node = StorageService(memory.config)
    memory.nodes.append(node)
    if expected is None:
        with pytest.raises(UncheckedTransportError):
            node.start()
        assert node.wait_finished(0) and node.teardown_failed is None
    else:
        node.start()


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


@pytest.mark.parametrize("memory", ["dram", "ssd"], indirect=True)
def test_hint_is_explicitly_unsupported_and_old_capabilities_are_refused(memory):
    from maru_common.remote_protocol import RemoteHintRequest
    from maru_common.storage_types import HintAction

    conn, response = memory.connect()
    assert response.status == Status.OK
    assert (
        conn.call(Code.HINT, RemoteHintRequest(HintAction.READ_HINT, "r"), 3).status
        == Status.REJECTED
    )
    caps = [REMOTE_CAPABILITY, "stage_v1"]
    if memory.config.top.store == "ssd":
        caps = [REMOTE_CAPABILITY, WORKER_RDMA_CAPABILITY, SSD_REMOTE_CAPABILITY]
    _, refused = memory.connect(capabilities=caps)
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


@pytest.mark.parametrize("memory", ["ssd"], indirect=True)
def test_ssd_peer_control_preserves_reader_progress_and_cleanup_order(
    memory, monkeypatch
):
    from concurrent.futures import ThreadPoolExecutor

    from maru_common.remote_protocol import (
        HelloRefusal,
        PingRequest,
        Unstaged,
        UnstageEnd,
        UnstageRequest,
    )
    from tests.unit.test_ms_gpu_remote import pause_call

    conn, hello = memory.connect()
    key = Key("ns", "k0")
    assert memory.write(memory.reserve().credits).items[0].result == "ADDED"
    loc = memory.fake.server.ms_service.catalog.locations(key)[0].location
    req = StageRequest(
        1, "w", hello.stage.ssd_registration, [StageItem(key, loc)], 2000
    )
    ready = conn.call(Code.STAGE, req, 2).items[0]
    assert ready.end == StageEnd.READY
    with ThreadPoolExecutor() as threads:
        with pause_call(monkeypatch, memory.parts, "agents") as (entered, _, _):
            adding = threads.submit(conn.call, Code.AGENTS, AgentsRequest(), 3)
            assert entered.wait(2)
            reserve = ReserveRequest(memory.op(), 1, domain=DOMAIN)
            reserve.op = dataclasses.replace(reserve.op, digest=op_digest(reserve))
            conn.submit(Code.RESERVE, reserve, lambda _: None)
            assert conn.call(Code.PING, PingRequest(), 2).status == Status.OK
            refused = conn.call(Code.STAGE, dataclasses.replace(req, seq=2), 2)
            assert refused.status == Status.BUSY
            conn.close()
            _, blocked = memory.connect(node_epoch="next")
            assert (blocked.status, blocked.refusal) == (
                Status.BUSY,
                HelloRefusal.NOT_READY,
            )
        with pytest.raises(ConnectionError):
            adding.result(3)

    def reconnect():
        successor, greeting = memory.connect(node_epoch="next")
        return successor if greeting.status == Status.OK else None

    successor = wait_until(reconnect)
    assert not memory.node.staging_regions.stats()["write_kept_bytes"]
    assert successor.call(Code.STAGE, req, 2).status == Status.BUSY
    ended = Unstaged(hello.node_epoch, ready.lease, ready.offset, UnstageEnd.DONE)
    successor.call(Code.UNSTAGE, UnstageRequest("w", [ended]), 2)
    assert (
        successor.call(Code.STAGE, dataclasses.replace(req, seq=2), 2).items[0].end
        == StageEnd.READY
    )
