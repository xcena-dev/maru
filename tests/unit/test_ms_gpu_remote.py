# SPDX-License-Identifier: Apache-2.0
"""Worker staging through GPU control, memory COMMIT and Catalog pins."""

import collections
import dataclasses
import errno
import json
import mmap
import os
import select
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from maru_common.config import MaruConfig
from maru_common.ms_rpc import PLACEHOLDER_OP, RpcUnknownError
from maru_common.node_protocol import (
    AbortRequest,
    CreditRequest,
    CreditReturnRequest,
    CreditReturnResponse,
    DetachRequest,
    NodeMessageType,
    Notify,
    Peers,
    ReadJoinRequest,
    TransferDefaults,
    UnstageRequest,
    WriteDoneItem,
    WriteDoneRequest,
)
from maru_common.protocol import NodeHeartbeatRequest
from maru_common.remote_protocol import (
    OP_WINDOW_FULL,
    CancelResponse,
    RemoteMessageType,
    TransferEnd,
)
from maru_common.storage_types import (
    GRANT_PROGRESS_CAPABILITY,
    MAX_BATCH,
    STAGED_STORE_CAPABILITY,
    WORKER_RDMA_CAPABILITY,
    CloseMode,
    ItemResult,
    Key,
    KeyLocation,
    NotifyKind,
    Status,
    StorageUnavailableError,
)
from maru_handler import MaruHandler
from maru_handler.client import AttachRefusedError, CreditUnavailableError
from maru_handler.client.maru_client import MaruClient
from maru_remote.auth import write_key
from maru_storage_service.cli import config_to_dict
from maru_storage_service.config import RemoteServerConfig, parse_node_config
from maru_storage_service.gpu.remote import LeaseReleases
from maru_storage_service.grant_turns import GrantTurns
from maru_storage_service.pool_manager import PageState
from maru_storage_service.ports import ReplyError, ServerStopped
from maru_storage_service.service import Node, StorageService
from tests.unit.ms_node_helpers import (
    DOMAIN,
    LOOKUP_TIMEOUT_MS,
    PAGE,
    REMOTE_TIMEOUT_S,
    FakeRm,
    MetadataServer,
    RawWorker,
    exit_before_orphan_drain,
    free_port,
    node_config,
    remove_tree,
    short_tmpdir,
    wait_until,
)
from tests.unit.remote_fakes import reset_fake_agents
from tests.unit.remote_transport_fakes import FakeTransport, mapped
from tests.unit.ssd_harness import pool_file as pool_file


@pytest.fixture
def pair(monkeypatch, request):
    yield from _gpu_memory_pair(monkeypatch, request, getattr(request, "param", "dram"))


@pytest.fixture
def ssd_pair(monkeypatch, request):
    yield from _gpu_memory_pair(monkeypatch, request, "ssd")


def _gpu_memory_pair(monkeypatch, request, profile):
    reset_fake_agents()
    directory = short_tmpdir()
    initial_extents = None
    if isinstance(profile, tuple):
        profile, initial_extents = profile
    catalog = MetadataServer(
        fixed_pools=profile != "ssd" and not profile.startswith("growth")
    )
    key = f"{directory}/maru.key"
    write_key(key)
    staging_budget = {
        "staging_max_bytes": {"one_worker_budget": 8, "growth_three_regions": 40}.get(
            profile, 32
        )
        * PAGE
    }
    store_batches = profile == "store_batches"
    if store_batches:
        # Scale the 32 MiB page workload to the test pool.
        monkeypatch.setattr(
            "maru_storage_service.config.CREDIT_MAX_MIN_BYTES", 16 * PAGE
        )
    memory_config = dataclasses.replace(
        node_config(
            catalog.address,
            f"{directory}/unused",
            node_id="memory",
            role="memory",
            pages=128 if store_batches else 16,
            budgets={"credit_total_max_bytes": 8 * PAGE} if store_batches else None,
        ),
        remote_server=RemoteServerConfig(f"127.0.0.1:{free_port()}", key, 8 * PAGE),
    )
    options = {}
    if profile == "ssd":
        root = request.getfixturevalue("pool_file")[1]
        memory_config = parse_node_config(
            {
                "node_id": "memory",
                "state_dir": directory,
                "page_size": PAGE,
                "server": catalog.address,
                "remote_server": {
                    "listen": memory_config.remote_server.listen,
                    "ssd_write_qualified": True,
                    "key_file": key,
                },
                "tiers": [
                    {
                        "store": "ssd",
                        "path": str(root),
                        "size": 16 * PAGE,
                        "read_staging_size": 4 * PAGE,
                        "peer_read_max_bytes": 2 * PAGE,
                        "write_staging_size": 8 * PAGE,
                    }
                ],
            },
            role="memory",
        )
        monkeypatch.setattr(
            "maru_storage_service.memory_node.ssd_netdev", lambda *args: "lo"
        )
    if profile == "growth_dram":
        memory_config = dataclasses.replace(
            memory_config,
            tiers=(dataclasses.replace(memory_config.top, region_size=2 * PAGE),),
        )
    regions = {"growth_handover": 1, "growth_two_regions": 2, "growth_three_regions": 3}
    if extents := regions.get(profile):
        # Extents of four pages; a KEPT page may be retired again at once
        memory_config = dataclasses.replace(
            memory_config,
            tiers=(
                dataclasses.replace(
                    memory_config.top, size=4 * extents * PAGE, region_size=4 * PAGE
                ),
            ),
        )
        options = {"kept_backoff_s": 0}
    if profile in ("local_cxl", "growth_cxl", "growth_recovery", "growth_reset"):
        memory_config = dataclasses.replace(
            memory_config,
            tiers=node_config(
                catalog.address,
                f"{directory}/unused",
                node_id="memory",
                role="memory",
                cxl_pages=16,
                region_pages=4,
            ).tiers,
        )
        options = {
            "region_source": FakeRm(),
            "map_region": lambda pool: mmap.mmap(-1, pool.capacity),
        }
    if profile == "growth_reset":
        from maru_storage_service.config import RegionExtensionConfig
        from tests.unit.test_ms_memory_generation import ResettableExtension

        extension = ResettableExtension()
        monkeypatch.setattr(
            "maru_storage_service.region_extension.load_region_extension",
            lambda *args: extension,
        )
        memory_config = dataclasses.replace(
            memory_config, region_extension=RegionExtensionConfig("fake", "opaque")
        )
    if profile == "growth_recovery":
        from maru_common.storage_types import RmDomain
        from maru_storage_service.server_client import read_host_boot_id
        from tests.unit.ms_fakes import FakeNode

        old = FakeNode(catalog.wire(), "memory", read_host_boot_id())
        rm = options["region_source"]
        lengths = [2 << 30] + [PAGE] * (MAX_BATCH - 1)
        regions = rm.regions["memory"] = [rm.region(length) for length in lengths]
        infos = [
            dataclasses.replace(
                old.cxl(DOMAIN, r.handle.region_id),
                capacity=r.handle.length,
                page_size=(1 << 20) if i == 0 else PAGE,
                device_id=r.device_uuid,
            )
            for i, r in enumerate(regions)
        ]
        assert old.open(infos, [RmDomain(DOMAIN, ("dev-uuid",))]).status == Status.OK
        loc = dataclasses.replace(old.loc(infos[0], 0, length=3), offset=3 << 29)
        assert old.commit((Key("ns", "upper"), loc)).items[0].result == ItemResult.ADDED
        filled = old.commit(*[(Key("ns", p.pool_id), old.loc(p, 0)) for p in infos[1:]])
        assert all(i.result == ItemResult.ADDED for i in filled.items)
        old.close(CloseMode.RESTART)
        backing = tempfile.TemporaryFile(dir=directory)
        request.addfinalizer(backing.close)
        offsets = {}

        def map_owned(pool):
            if pool.pool_id not in offsets:
                start = backing.seek(0, os.SEEK_END)
                backing.truncate(start + pool.region.handle.length)
                offsets[pool.pool_id] = start
            return mmap.mmap(
                backing.fileno(),
                pool.region.handle.length,
                offset=offsets[pool.pool_id],
            )

        backing.truncate(lengths[0])
        offsets[infos[0].pool_id] = 0
        os.pwrite(backing.fileno(), b"old", loc.offset)
        options["map_region"] = map_owned
        memory_config = dataclasses.replace(
            memory_config,
            tiers=(
                dataclasses.replace(
                    memory_config.top,
                    size=sum(lengths) + memory_config.top.region_size,
                ),
            ),
        )
    memory = StorageService(
        memory_config,
        make_transport=lambda name, device: FakeTransport(name),
        rpc_timeout_s=0.3,
        evict_interval_s=100,
        **options,
    )
    resume_preparation = threading.Event()
    prepared = threading.Event()
    if profile.startswith("growth"):
        prepare = memory.role.prepare_pool

        def prepare_extent(tier, pool):
            if initial_extents is not None and tier.owned_count > initial_extents:
                assert resume_preparation.wait(30)
            prepare(tier, pool)
            if tier.owned_bytes == tier.tier.size:
                prepared.set()

        monkeypatch.setattr(memory.role, "prepare_pool", prepare_extent)
    memory.start()
    if profile == "legacy_memory":
        memory.role.parts.server.capabilities.remove(STAGED_STORE_CAPABILITY)
    if profile == "stage_support_memory":
        from maru_common.storage_types import SSD_REMOTE_CAPABILITY

        # STAGE support advertised by a node that exports only direct rows
        memory.role.parts.server.capabilities.append(SSD_REMOTE_CAPABILITY)
    gpu_config = parse_node_config(
        {
            "node_id": "gpu",
            "socket": f"{directory}/node.sock",
            "state_dir": directory,
            "server": catalog.address,
            "page_size": PAGE,
            "tiers": [
                {
                    "store": "remote",
                    "url": memory_config.remote_server.listen,
                    "key_file": key,
                    **(
                        {}
                        if profile in ("auto_capped", "default_staging_budget")
                        else {"staging_size": (32 if store_batches else 8) * PAGE}
                    ),
                    **({} if profile == "default_staging_budget" else staging_budget),
                    "quarantine_max": 2 * PAGE,
                    "timeout_s": REMOTE_TIMEOUT_S,
                    # the slow writer's tests tell writer setup from the
                    # ordinary timeout, so the latter stays the shorter one
                    **(
                        {"writer_setup_timeout_s": 4, "timeout_s": 0.5}
                        if profile == "slow_writer"
                        else {}
                    ),
                }
            ],
            "budgets": {}
            if store_batches
            else {
                "credit_max_bytes": 4 * PAGE,
                "credit_total_max_bytes": 8 * PAGE,
            },
        }
    )
    nodes, clients = [memory], []
    lease_releases = collections.defaultdict(LeaseReleases)

    def start_gpu(config=gpu_config):
        # As the GPU process does, a new run follows NOT_READY while the
        # memory node still cleans up the previous run's origin.
        deadline = time.monotonic() + 10
        while True:
            node = StorageService(
                config, rpc_timeout_s=0.3, gpu_drain_grace_s=0.01, evict_interval_s=100
            )
            # Unacknowledged lease releases outlive the run, as in Node
            node.lease_releases = lease_releases[config.node_id]
            nodes.append(node)
            try:
                node.start()
                return node
            except ServerStopped:
                if "not_ready" not in (node.ended or "") or (
                    time.monotonic() > deadline
                ):
                    raise
                assert node.wait_finished(5)

    gpu = start_gpu()
    monkeypatch.setattr(
        "maru_handler.client.worker_rdma._transport",
        lambda config, name: FakeTransport(name),
    )

    def client(
        instance="instance",
        *,
        engine_id=None,
        reconnect_s=0.02,
        path=gpu_config.socket,
        legacy=False,
        **kwargs,
    ):
        config = MaruConfig(
            maru_node=path,
            engine_id=engine_id or f"engine-{len(clients)}",
            cache_namespace="ns",
            instance_id=instance,
            chunk_size_bytes=kwargs.pop("chunk_size_bytes", PAGE),
            pin_pools=False,
            auto_connect=False,
            **{"lookup_timeout_ms": LOOKUP_TIMEOUT_MS, **kwargs},
        )
        worker = MaruClient(config, rpc_timeout_s=1, reconnect_s=reconnect_s)
        if legacy:
            attach = worker._attach_request

            def legacy_attach():
                req = attach()
                req.capabilities.remove(STAGED_STORE_CAPABILITY)
                return req

            worker._attach_request = legacy_attach
        clients.append(worker)
        assert worker.connect()
        return worker

    def raw(**overrides):
        worker = RawWorker(gpu_config.socket)
        clients.append(worker)
        caps = [WORKER_RDMA_CAPABILITY]
        if profile == "ssd":
            from maru_common.storage_types import SSD_REMOTE_CAPABILITY

            caps.extend([SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY])
        assert (
            worker.attach(capabilities=caps, instance="instance", **overrides).status
            == Status.OK
        )
        agent = FakeTransport(worker.incarnation)
        clients.append(agent)
        assert (
            worker.request(
                NodeMessageType.READ_JOIN,
                ReadJoinRequest(worker.incarnation, agent.metadata()),
            ).status
            == Status.OK
        )
        return worker, agent

    yield SimpleNamespace(
        gpu=gpu,
        memory=memory,
        memory_options=options,
        resume_preparation=resume_preparation,
        prepared=prepared,
        catalog=catalog,
        client=client,
        raw=raw,
        nodes=nodes,
        start_gpu=start_gpu,
        lease_releases=lease_releases,
        config=gpu_config,
    )
    resume_preparation.set()
    for c in reversed(clients):
        c.close()
    for node in reversed(nodes):
        node.stop()
        assert node.teardown_failed is None
    catalog.close()
    remove_tree(directory)
    reset_fake_agents()


def store(pair, value=b"a" * PAGE):
    writer = pair.client()
    handle = writer.alloc(PAGE)
    handle.buf[:] = value
    assert writer.batch_store(["kv"], [handle]) == [True]
    return writer


@contextmanager
def gpu_process(pair, tmp_path, *, remote_options=None):
    pair.gpu.stop()
    config = tmp_path / "gpu.json"
    data = config_to_dict(pair.config)
    # The process tests run real heartbeats while workers and transports start up.
    # Use the normal remote RPC timeout instead of the in-process fixture's 0.5 s.
    data["tiers"][0].pop("timeout_s")
    data["tiers"][0].update(remote_options or {})
    config.write_text(json.dumps(data))
    log = tmp_path / "gpu.log"
    cmd = [
        sys.executable,
        "-m",
        "maru_storage_service",
        "--role",
        "gpu",
        "--config",
        config,
    ]
    with log.open("w") as output, subprocess.Popen(cmd, stderr=output) as gpu:

        def wait_for(message, count=1):
            def logged():
                contents = log.read_text()
                assert gpu.poll() is None, contents
                return contents.count(message) >= count

            wait_until(logged, timeout=30, what=message)

        try:
            yield gpu, wait_for
        finally:
            if gpu.poll() is None:
                gpu.kill()


@pytest.fixture
def replacement_memory(pair):
    memory = StorageService(
        pair.memory.config, make_transport=pair.memory.make_transport
    )
    pair.nodes.append(memory)
    return memory


def read_value(client, key, *, offthread=False):
    [value] = client.batch_retrieve([key], offthread=offthread)
    if value is None:
        return None
    try:
        return bytes(value.view)
    finally:
        client.release_retrieved([value])


def check_remote_round_trip(pair, writer):
    handle = writer.alloc(PAGE)
    handle.buf[:] = b"b" * PAGE
    assert writer.batch_store(["after"], [handle]) == [True]
    reader = pair.client("reader", load_only=True)
    [hit] = reader.batch_retrieve(["after"])
    assert hit is not None and bytes(hit.view) == b"b" * PAGE
    reader.release_retrieved([hit])


def test_gpu_process_waits_until_memory_is_ready(
    pair, tmp_path, replacement_memory, monkeypatch
):
    pair.memory.stop()
    with gpu_process(pair, tmp_path) as (_, wait_for):
        wait_for("starting a new run in 1.0 s")
        serve = replacement_memory.role.serve

        def delay_ready(run):
            # The listener can already authenticate and answer HELLO.
            wait_for("not_ready")
            serve(run)

        monkeypatch.setattr(replacement_memory.role, "serve", delay_ready)
        replacement_memory.start()
        wait_for("serving gpu node gpu")
        check_remote_round_trip(pair, pair.client())


def test_gpu_process_retries_busy_hello_without_refusal(pair, tmp_path, monkeypatch):
    usable = threading.Event()
    monkeypatch.setattr(pair.memory.role.parts.server, "check_memory", usable.is_set)
    with gpu_process(pair, tmp_path) as (_, wait_for):
        wait_for("memory generation changed or unknown")
        usable.set()
        wait_for("serving gpu node gpu")
        check_remote_round_trip(pair, pair.client())


@pytest.mark.parametrize("mismatch", ["version", "magic"])
def test_gpu_process_exits_on_incompatible_framing(
    pair, tmp_path, monkeypatch, mismatch
):
    from maru_common import node_protocol
    from maru_storage_service import remote_server
    from maru_storage_service.cli import EXIT_START

    # The GPU CLI runs in a separate process with its original framing.
    pair.gpu.stop()
    if mismatch == "version":
        version = node_protocol.PROTOCOL_VERSION
        monkeypatch.setattr(node_protocol, "PROTOCOL_VERSION", version + 1)
        monkeypatch.setattr(remote_server, "PROTOCOL_VERSION", version + 1)
        reason = (
            f"incompatible frame protocol version (GPU {version}, memory {version + 1})"
        )
    else:
        monkeypatch.setattr(
            node_protocol, "PROTOCOL_MAGIC", node_protocol.PROTOCOL_MAGIC + 1
        )
        reason = "not a maru message"

    with gpu_process(pair, tmp_path) as (gpu, _):
        assert gpu.wait(timeout=15) == EXIT_START
    log = (tmp_path / "gpu.log").read_text()
    assert reason in log and "starting a new run" not in log


def test_epoch_mismatch_retries_with_catalog_address_hint(pair):
    pair.gpu.stop()
    parts = pair.memory.role.parts
    parts.server.ready("different-catalog", parts.remote_pools())
    with pytest.raises(ServerStopped, match="same MaruServer") as stopped:
        pair.start_gpu()
    assert pair.config.server in str(stopped.value)
    assert pair.nodes[-1].new_run


def test_host_down_during_connect_retries(pair, monkeypatch):
    pair.gpu.stop()
    monkeypatch.setattr(socket.socket, "connect_ex", lambda sock, addr: errno.EHOSTDOWN)
    with pytest.raises(ServerStopped, match="memory node unavailable"):
        pair.start_gpu()
    assert pair.nodes[-1].new_run


def test_gpu_process_recovers_after_memory_restart(pair, tmp_path, replacement_memory):
    with gpu_process(pair, tmp_path) as (_, wait_for):
        wait_for("serving gpu node gpu")
        writer = store(pair)
        old_epoch = writer.node_epoch
        pair.memory.stop()
        # Lose the live connection and fail two subsequent opens.
        wait_for("starting a new run in 4.0 s")
        replacement_memory.start()
        wait_for("serving gpu node gpu", count=2)
        wait_until(lambda: writer.node_epoch and writer.node_epoch != old_epoch)
        check_remote_round_trip(pair, writer)


def test_sigterm_stops_gpu_process_waiting_for_memory(pair, tmp_path):
    pair.memory.stop()
    with gpu_process(pair, tmp_path) as (gpu, wait_for):
        wait_for("starting a new run in 4.0 s")
        gpu.terminate()
        assert gpu.wait(timeout=2) == 0


def test_sigterm_interrupts_gpu_waiting_for_memory_authentication(pair, tmp_path):
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(10)
        options = {"url": f"127.0.0.1:{listener.getsockname()[1]}", "timeout_s": 30}
        with gpu_process(pair, tmp_path, remote_options=options) as (gpu, _):
            # The TCP connection is established. Hold the first key challenge.
            with listener.accept()[0] as peer:
                peer.settimeout(2)
                gpu.terminate()
                assert gpu.wait(timeout=2) == 0
                assert peer.recv(1) == b""


def test_gpu_retries_temporary_dns_failure_and_stops_on_unknown_host(pair):
    pair.gpu.stop()
    config = config_to_dict(pair.config)
    _, port = config["tiers"][0]["url"].rsplit(":", 1)
    config["tiers"][0]["url"] = f"memory.test:{port}"
    node = Node(parse_node_config(config), pause_s=0)
    failures = [
        socket.gaierror(socket.EAI_AGAIN, "temporary lookup failure"),
        socket.gaierror(socket.EAI_NONAME, "unknown host"),
    ]
    with patch.object(socket, "getaddrinfo", side_effect=failures) as lookup:
        with ThreadPoolExecutor(1) as pool:
            running = pool.submit(node.run)
            try:
                with pytest.raises(socket.gaierror) as failure:
                    running.result(timeout=10)
            finally:
                node.stop()
    assert failure.value.errno == socket.EAI_NONAME
    assert [call.args[0] for call in lookup.call_args_list] == ["memory.test"] * 2


def test_a_page_size_refusal_reaches_the_start_error(pair, capsys):
    from maru_storage_service.cli import EXIT_START, serve

    base = pair.config
    options = base.top.options
    other = parse_node_config(
        {
            "node_id": "gpu2",
            "socket": f"{base.state_dir}/node2.sock",
            "state_dir": base.state_dir,
            "server": base.server,
            "page_size": 2 * PAGE,
            "tiers": [
                {
                    "store": "remote",
                    "url": options["url"],
                    "key_file": options["key_file"],
                    "staging_size": 16 * PAGE,
                    "quarantine_max": 2 * PAGE,
                    "timeout_s": 0.5,
                }
            ],
        }
    )
    assert serve(other) == EXIT_START
    err = capsys.readouterr().err
    assert "refused HELLO" in err and f"page_size is {2 * PAGE}" in err


@pytest.mark.parametrize(
    "pair, mismatch, reason",
    [
        ("dram", "key", "key proof failed"),
        ("dram", "version", "version"),
        ("ssd", "staged_store", "HELLO incomplete"),
    ],
    indirect=["pair"],
)
def test_remote_open_rejects_incompatible_peers(pair, monkeypatch, mismatch, reason):
    from maru_storage_service.gpu import remote

    pair.gpu.stop()
    if mismatch == "key":
        monkeypatch.setattr(remote, "load_key", lambda path: b"wrong key")
    elif mismatch == "staged_store":
        pair.memory.role.parts.server.capabilities.remove(STAGED_STORE_CAPABILITY)
    else:
        monkeypatch.setattr(
            remote, "REMOTE_WIRE_VERSION", remote.REMOTE_WIRE_VERSION + 1
        )
    with pytest.raises(ConnectionError, match=reason):
        pair.start_gpu(dataclasses.replace(pair.config, node_id="other-gpu"))
    failed = pair.nodes[-1]
    assert failed.wait_finished(5) and not failed.new_run


@pytest.mark.parametrize("pair", ["growth_dram", "ssd"], indirect=True)
def test_dynamic_remote_pools_require_a_staged_worker(pair):
    with pytest.raises(AttachRefusedError, match="staged_store_v1"):
        pair.client(legacy=True)


@pytest.mark.parametrize("pair", ["growth_dram"], indirect=True)
def test_prepared_remote_pools_are_published_on_first_store(pair, monkeypatch):
    from maru_storage_service.drivers.dram import DramTier

    assert pair.prepared.wait(5)
    memory = pair.memory
    top = memory.config.top
    parts = memory.role.parts
    read_ranges = set(parts.transport.agent.registered)
    assert sum(size for _, size in read_ranges) == top.size
    # The spare writer registers assigned pools only.
    assert not parts._spare[0].transport.agent.registered
    assert not memory.pools.pool_ids()
    observed = memory.server.observe_run()
    assert not memory.server.pool_list(
        observed.server_epoch, observed.node_epoch, observed.pool_version
    )
    assert not pair.gpu.store.remote.peers[0].pools

    def unexpected(*args, **kwargs):
        raise AssertionError("first store allocated memory or registered it for READ")

    monkeypatch.setattr(DramTier, "allocate", unexpected)
    monkeypatch.setattr(parts.transport.agent, "register_memory", unexpected)
    stride = PAGE - 1
    writer = pair.client(chunk_size_bytes=stride)
    ops = pair.gpu.store
    listed = []
    grant = ops.workers.grant

    def granted(rec, domain):
        listed.append({p.pool_id for p in ops.remote.peers[0].pools})
        return grant(rec, domain)

    monkeypatch.setattr(ops.workers, "grant", granted)
    handle = writer.alloc(stride)
    handle.buf[:] = b"a" * stride
    assert writer.batch_store(["kv"], [handle]) == [True]
    wait_until(lambda: read_value(writer, "kv") == b"a" * stride)
    [stored] = pair.catalog.server.ms_service.catalog.locations(Key("ns", "kv"))
    # Workers learn the newly assigned pool before credit in it is granted.
    assert stored.location.pool_id in listed[0]
    pool = next(p for p in parts.remote_pools() if p.pool_id == stored.location.pool_id)
    assert (pool.base, top.region_size) in read_ranges
    assert (
        pool.page_size == stride and pool.capacity == top.region_size // stride * stride
    )

    transport = writer._rdma.transport
    installing = threading.Event()
    add_range = transport.add_range

    def install(peer, *args, **kwargs):
        if peer == handle.remote.agent.agent_name:
            installing.set()
        return add_range(peer, *args, **kwargs)

    monkeypatch.setattr(transport, "add_range", install)
    send = writer._send_write_done
    writer.config.rdma_timeout_s = 5
    with ThreadPoolExecutor(max_workers=2) as sender:

        def concurrent_write(keys, handles, future):
            if keys[0] == "in-flight":
                sender.submit(send, keys, handles, future)
            else:
                send(keys, handles, future)

        monkeypatch.setattr(writer, "_send_write_done", concurrent_write)
        with pause_call(monkeypatch, transport, "poll_nowait") as (posted, _, _):
            transport.stall()
            prior = writer.store_async(["in-flight"], [writer.alloc(stride)])
            assert posted.wait(5)
            transport.stall(False)
            keys = ["second", "third", "fourth"]
            handles = [writer.alloc(stride) for _ in keys]
            for h in handles:
                h.buf[:] = b"b" * stride
            batch = writer.store_async(keys, handles)
            try:
                assert installing.wait(5) and not batch.done()
                sender.submit(writer._rdma.refresh_peers).result(3)
            finally:
                transport.finish_stalled()
        assert prior.result(5) == [True]
        assert batch.result(5) == [True] * len(keys)
    wait_until(lambda: read_value(writer, keys[-1]) == b"b" * stride)


@pytest.mark.parametrize("pair", ["growth_dram"], indirect=True)
def test_writers_register_assigned_pools_only(pair, monkeypatch):
    assert pair.prepared.wait(5)
    memory = pair.memory
    parts = memory.role.parts
    store(pair)
    (entry,) = parts._writers.values()

    def registered():
        return {base for base, _ in entry.transport.agent.registered}

    wait_until(lambda: registered() == {p.base for p in parts.remote_pools()})
    assert len(parts.remote_pools()) < len(parts._maps)
    checked = []
    add_pool = memory.pools.add_pool

    def add_after_registration(info, *args, **kwargs):
        [pool] = [p for p in parts.remote_pools() if p.pool_id == info.pool_id]
        checked.append(pool.base in registered() and pool.pool_id in entry.pools)
        return add_pool(info, *args, **kwargs)

    # Credit in a pool is granted only after the pool manager adds it.
    monkeypatch.setattr(memory.pools, "add_pool", add_after_registration)
    stride = PAGE - 1
    writer = pair.client(chunk_size_bytes=stride)
    handle = writer.alloc(stride)
    handle.buf[:] = b"b" * stride
    assert writer.batch_store(["small"], [handle]) == [True]
    assert checked and all(checked)
    wait_until(lambda: read_value(writer, "small") == b"b" * stride)


def region_removals(pair, monkeypatch):
    """(pool, whether it went) of each region the memory node tried to hand
    over."""
    answers = []
    remove = pair.memory.store.metadata.remove_pool

    def observed(pool_id, registration, **kwargs):
        done = remove(pool_id, registration, **kwargs)
        answers.append((pool_id, done))
        return done

    monkeypatch.setattr(pair.memory.store.metadata, "remove_pool", observed)
    return answers


@pytest.mark.parametrize("pair", ["growth_handover"], indirect=True)
def test_a_starved_stride_takes_over_a_region_of_another(pair, monkeypatch):
    """A store of a page size with no region is refused and asks for one: the
    memory node removes another size's region and registers the same pool
    again, never under a pinned read, and gives it back the same way."""
    assert pair.prepared.wait(5)
    answers = region_removals(pair, monkeypatch)
    memory = pair.memory
    catalog = pair.catalog.server.ms_service.catalog
    pins = pair.catalog.server.ms_service.pins
    small = PAGE // 2

    def entry(key):
        [found] = catalog.locations(Key("ns", key))
        return found

    def put(client, key, size, fill):
        handle = client.alloc(size)
        handle.buf[:] = fill * size
        return client.batch_store([key], [handle]) == [True]

    def unpinned(key):
        location = entry(key).location
        return lambda: not pins.count(Key("ns", key), location)

    def assigned(stride):
        info = memory.pools.pool_info(region)
        return info is not None and info.page_size == stride

    writer_a = pair.client("a")
    writer_b = pair.client("b", chunk_size_bytes=small)
    reader = pair.client("reader", load_only=True)
    assert put(writer_a, "a0", PAGE, b"0") and put(writer_a, "a1", PAGE, b"1")
    region, first = entry("a0").location.pool_id, entry("a0").pool.registration

    # A READ pins a0: the region stays with A and B's store is refused
    reader._rdma.transport.stall()
    pending = reader.start_retrieve(["a0"])
    assert not put(writer_b, "b0", small, b"x")
    wait_until(lambda: (region, False) in answers)
    wait_until(lambda: memory.pools.creditable(region))
    assert put(writer_a, "a2", PAGE, b"2")
    assert entry("a2").location.pool_id == region
    assert entry("a2").pool.registration == first

    # The READ ends; its staging copy stays with the reader
    reader._rdma.transport.finish_stalled()
    reader._rdma.transport.stall(False)
    [held] = pending.result()
    wait_until(unpinned("a0"))
    assert not put(writer_b, "b1", small, b"x")
    wait_until(lambda: assigned(small))
    assert put(writer_b, "b2", small, b"b")
    moved = entry("b2")
    assert moved.location.pool_id == region and moved.pool.registration > first
    other = pair.client("other", load_only=True)
    wait_until(lambda: read_value(other, "b2") == b"b" * small)
    assert read_value(other, "a0") is None
    assert bytes(held.view) == b"0" * PAGE
    reader.release_retrieved([held])

    # Back to A: its writer stores once it installed the newest registration
    wait_until(unpinned("b2"))
    assert not put(writer_a, "a3", PAGE, b"3")
    wait_until(lambda: assigned(PAGE))
    assert put(writer_a, "a4", PAGE, b"4")
    back = entry("a4")
    assert back.location.pool_id == region
    assert back.pool.registration > moved.pool.registration
    wait_until(lambda: read_value(other, "a4") == b"4" * PAGE)
    assert read_value(other, "b2") is None


@pytest.mark.parametrize("ready", [False, True])
@pytest.mark.parametrize("pair", ["growth_handover"], indirect=True)
def test_a_region_is_handed_over_around_the_last_commit_in_it(pair, monkeypatch, ready):
    """The region stays until the COMMIT made its page ``ready``. Then it may
    go before the COMMIT is fully applied, which ends well all the same."""
    assert pair.prepared.wait(5)
    memory, small = pair.memory, PAGE // 2
    placement, claims = memory.store.placement, []
    claim, on_ready = placement.claim, placement.on_ready
    applying, resume = threading.Event(), threading.Event()

    def observed(*args):
        claims.append(claim(*args))
        return claims[-1]

    def paused(ref):
        if ready:
            on_ready(ref)
        applying.set()
        assert resume.wait(5)
        if not ready:
            on_ready(ref)

    def put(client, key, size):
        handle = client.alloc(size)
        handle.buf[:] = b"x" * size
        return client.batch_store([key], [handle]) == [True]

    monkeypatch.setattr(placement, "claim", observed)
    monkeypatch.setattr(placement, "on_ready", paused)
    a, b = pair.client("a"), pair.client("b", chunk_size_bytes=small)
    with (
        ThreadPoolExecutor(max_workers=1) as threads,
        pause_call(
            monkeypatch,
            memory.pools,
            "add_pool",
            when=lambda info, **kwargs: info.page_size == small,
        ) as (removed, register, _),
    ):
        stored = threads.submit(put, a, "a0", PAGE)
        assert applying.wait(5)
        assert not put(b, "b0", small)
        if ready:
            assert removed.wait(5)
        else:
            wait_until(lambda: claims)
            assert not any(claims)
        resume.set()
        assert stored.result(5)
        register.set()
    wait_until(lambda: put(b, "b1", small))
    wait_until(lambda: put(a, "a1", PAGE))


@pytest.mark.parametrize("pair", ["growth_handover"], indirect=True)
def test_nothing_is_retired_for_a_stride_whose_last_region_just_left(pair, monkeypatch):
    assert pair.prepared.wait(5)
    memory, small = pair.memory, PAGE // 2

    def put(client, key, size):
        handle = client.alloc(size)
        handle.buf[:] = b"x" * size
        return client.batch_store([key], [handle]) == [True]

    a, b = pair.client("a"), pair.client("b", chunk_size_bytes=small)
    assert put(a, "a0", PAGE)
    with (
        ThreadPoolExecutor(1, "short-store") as threads,
        pause_call(
            monkeypatch,
            memory.store,
            "_tier_usage",
            when=lambda pools: threading.current_thread().name.startswith("short"),
        ) as (asking, answer, _),
        pause_call(
            monkeypatch,
            memory.pools,
            "add_pool",
            when=lambda info, **kwargs: info.page_size == small,
        ) as (removed, register, _),
    ):
        asked = threads.submit(memory.store.request_remote_retire, PAGE, set())
        assert asking.wait(5)
        assert not put(b, "b0", small)
        assert removed.wait(5)
        answer.set()
        assert asked.result(5) == ""
        register.set()
    wait_until(lambda: put(b, "b1", small))


@pytest.mark.parametrize("pair", ["growth_two_regions"], indirect=True)
def test_a_starved_stride_passes_over_a_region_being_read(pair, monkeypatch):
    """A read key keeps the least recently used region with all its keys, and
    the same request takes the next region, with the last peer row."""
    assert pair.prepared.wait(5)
    answers = region_removals(pair, monkeypatch)
    # Eviction passes would retire pages one by one; hand-overs go on
    monkeypatch.setattr(pair.memory.store, "_evict_once", lambda: None)
    monkeypatch.setattr("maru_storage_service.pool_set.MAX_POOLS_PER_NODE", 3)
    small, tiny = PAGE // 2, PAGE // 4

    def put(client, key, size, fill):
        handle = client.alloc(size)
        handle.buf[:] = fill * size
        return client.batch_store([key], [handle]) == [True]

    def region(key):
        entries = pair.catalog.server.ms_service.catalog.live_locations(Key("ns", key))
        return next((e.location.pool_id for e in entries), None)

    a, b, c = (
        pair.client(name, chunk_size_bytes=size)
        for name, size in (("a", PAGE), ("b", small), ("c", tiny))
    )
    reader = pair.client("reader", load_only=True)
    assert all(put(a, f"a{i}", PAGE, b"a") for i in range(3))
    assert put(b, "b0", small, b"b")
    older, newer = region("a0"), region("b0")
    reader._rdma.transport.stall()
    pending = reader.start_retrieve(["a1"])
    assert not put(c, "c0", tiny, b"c")
    wait_until(lambda: answers == [(older, False), (newer, True)])
    wait_until(lambda: put(c, "c1", tiny, b"c"))
    assert region("c1") == newer and region("b0") is None
    assert {region(f"a{i}") for i in range(3)} == {older}
    reader._rdma.transport.finish_stalled()
    reader._rdma.transport.stall(False)
    [held] = pending.result()
    assert bytes(held.view) == b"a" * PAGE
    reader.release_retrieved([held])


@pytest.mark.parametrize(
    ("pair", "trigger", "block"),
    [
        ("growth_two_regions", "request", None),
        ("growth_two_regions", "watermark", None),
        ("growth_two_regions", "request", "pin"),
        ("growth_three_regions", "request", "pins"),
        ("growth_two_regions", "watermark", "rows"),
    ],
    indirect=["pair"],
)
def test_a_stride_under_pressure_takes_a_colder_region_of_another(
    pair, monkeypatch, trigger, block
):
    """B would retire its own pages for its stores, but every READY page of
    A's region is older: the region goes to B instead, by the store that came
    up short or by the eviction pass after a store filled B. A pin there (in
    each colder region) or no peer row left keeps the region, and B retires
    its own pages."""
    assert pair.prepared.wait(5)
    answers = region_removals(pair, monkeypatch)
    memory = pair.memory
    catalog = pair.catalog.server.ms_service.catalog
    pins = pair.catalog.server.ms_service.pins
    # Eviction passes run where the test calls them; hand-overs go on
    evict = memory.store._evict_once
    monkeypatch.setattr(memory.store, "_evict_once", lambda: None)
    small = PAGE // 2

    def entry(key):
        [found] = catalog.locations(Key("ns", key))
        return found

    def put(client, keys, size, fill):
        handles = [client.alloc(size) for _ in keys]
        for handle in handles:
            handle.buf[:] = fill * size
        return client.batch_store(keys, handles)

    def assigned(stride):
        info = memory.pools.pool_info(region)
        return info is not None and info.page_size == stride

    writer_a = pair.client("a")
    writer_b = pair.client("b", chunk_size_bytes=small)
    reader = pair.client("reader", load_only=True)
    other = pair.client("other", load_only=True)
    assert put(writer_a, ["a0"], PAGE, b"a") == [True]
    assert put(writer_a, ["a1"], PAGE, b"a") == [True]
    region, first = entry("a0").location.pool_id, entry("a0").pool.registration
    read = ["a0"]
    if block == "pins":
        writer_c = pair.client("c", chunk_size_bytes=PAGE // 4)
        assert put(writer_c, ["c0"], PAGE // 4, b"c") == [True]
        read.append("c0")
    # B's region: six of its eight pages, all newer than A's
    for i in range(6):
        assert put(writer_b, [f"b{i}"], small, b"b") == [True]
    own = entry("b0").location.pool_id
    if block == "rows":
        # Both regions have their peer row: none is left
        monkeypatch.setattr("maru_storage_service.pool_set.MAX_POOLS_PER_NODE", 2)

    # The removal of A's region waits until the pin rows have pinned it
    with pause_call(
        monkeypatch,
        memory.store.metadata,
        "remove_pool",
        when=lambda pool_id, *args, **kwargs: pool_id == region,
    ) as (removing, resume, _):
        if trigger == "request":
            # Two pages are left for three: two are stored, the third refused
            assert put(writer_b, ["n0", "n1", "n2"], small, b"n") == [
                True,
                True,
                False,
            ]
        else:
            # Both fit; the pass after them finds B over its high watermark
            assert put(writer_b, ["n0", "n1"], small, b"n") == [True, True]
            evict()
            if block is None:
                # A pass while A's region leaves retires none of B's pages
                assert removing.wait(5)
                evict()
        if block in ("pin", "pins"):
            # READs pin a key of each region after A's closed
            assert removing.wait(5)
            reader._rdma.transport.stall()
            pending = reader.start_retrieve(read)
            wait_until(
                lambda: all(pins.on_pool(entry(k).location.pool_id) for k in read)
            )
            resume.set()
            kept = [(entry(k).location.pool_id, False) for k in read]
            wait_until(lambda: answers == kept)
            wait_until(lambda: all(memory.pools.creditable(p) for p, _ in kept))
    assert entry("n0").location.pool_id == own

    if block is None:
        # A's region comes to B at a new registration; B's oldest page stays
        wait_until(lambda: assigned(small))
        assert put(writer_b, ["n3"], small, b"m") == [True]
        moved = entry("n3")
        assert moved.location.pool_id == region
        assert moved.pool.registration > first
        wait_until(lambda: read_value(other, "n3") == b"m" * small)
        assert read_value(other, "b0") == b"b" * small
        assert read_value(other, "a0") is None
    else:
        # B's next stores retire its own pages; A keeps its region, which is
        # not compared again while it is not used
        for key in ("n3", "n4", "n5", "n6"):
            assert put(writer_b, [key], small, b"m") == [True]
            assert entry(key).location.pool_id == own
        assert read_value(other, "b0") is None
        assert assigned(PAGE) and entry("a0").pool.registration == first
        assert read_value(other, "a0") == b"a" * PAGE
        assert read_value(other, "a1") == b"a" * PAGE
        assert len(answers) == (0 if block == "rows" else len(read))
    if block in ("pin", "pins"):
        reader._rdma.transport.finish_stalled()
        reader._rdma.transport.stall(False)
        held = pending.result()
        assert bytes(held[0].view) == b"a" * PAGE
        reader.release_retrieved(held)


@pytest.mark.parametrize(
    ("pair", "staged"),
    [
        ("dram", True),
        ("ssd", True),
        ("legacy_memory", False),
        (("growth_dram", 2), True),
        (("growth_cxl", 2), True),
    ],
    indirect=["pair"],
)
def test_worker_writer_commits_and_another_worker_reads_without_a_copy_cache(
    pair, staged, monkeypatch
):
    writer = pair.client()
    assert (STAGED_STORE_CAPABILITY in writer.attach_info.capabilities) == staged
    assert writer.attach_info.transfer_defaults == TransferDefaults(
        async_load=True, async_store=staged
    )
    handle = writer.alloc(PAGE)
    assert (handle.location is None) == staged
    handle.buf[:] = b"a" * PAGE
    assert writer.batch_store(["kv"], [handle]) == [True]
    remote_ssd = pair.memory.config.top.store == "ssd"
    reader = pair.client(
        writer.config.instance_id if remote_ssd else "reader", load_only=True, tp_rank=1
    )
    assert writer.attach_info.pools == []
    assert writer._rdma.staging.nbytes == pair.config.top.options["staging_size"]
    assert writer._rdma.kept_limit == 2
    if pair.memory.pool_set is not None:
        wait_until(lambda: read_value(reader, "kv") == b"a" * PAGE)
        small = PAGE // 2
        other = pair.client("other", chunk_size_bytes=small)
        assert other.batch_store(["other"], [other.alloc(small)]) == [True]
        standby = pair.client("standby", chunk_size_bytes=small)
        fencing, fenced = threading.Event(), threading.Event()
        fence = pair.memory.role.ops.fence_domain

        def observe_fence(origin, req, done):
            def observed(reply):
                done(reply)
                if req.domain.instance == "other" and reply.result == "success":
                    fenced.set()

            fence(origin, req, observed)
            if req.domain.instance == "other":
                fencing.set()

        monkeypatch.setattr(pair.memory.role.ops, "fence_domain", observe_fence)
        parts = pair.memory.role.parts
        transport = parts.transport
        if pair.memory.config.top.store == "local_cxl":
            domain = pair.gpu.store.workers.domains["other"]
            transport = parts._writers[domain].transport
        busy = threading.Event()
        join = pair.gpu.store.read_join

        def observe_join(*args):
            reply = join(*args)
            if reply.status == Status.BUSY:
                busy.set()
            return reply

        monkeypatch.setattr(pair.gpu.store, "read_join", observe_join)
        handles = [writer.alloc(PAGE) for _ in range(6)]
        for i, second in enumerate(handles):
            second.buf[:] = bytes([i]) * PAGE
        keys = [f"extra-{i}" for i in range(len(handles))]
        installing, allow_read = threading.Event(), threading.Event()
        notify = reader._rdma.notify_peers

        def hold_read_update(peers, conn, *, append=False):
            if append:
                installing.set()
                assert allow_read.wait(10)
            notify(peers, conn, append=append)

        monkeypatch.setattr(reader._rdma, "notify_peers", hold_read_update)
        with ThreadPoolExecutor(max_workers=1) as executor:
            with pause_call(monkeypatch, transport.agent, "register_memory") as (
                registering,
                _,
                _,
            ):
                pending = writer.store_async(keys, handles)
                pair.resume_preparation.set()
                assert registering.wait(10)
                other.close()
                assert fencing.wait(5)
                assert standby.batch_store(["independent"], [standby.alloc(small)]) == [
                    True
                ]
                new_reader = executor.submit(pair.client, "joining", load_only=True)
                assert busy.wait(5)
                assert read_value(reader, "kv") == b"a" * PAGE
                assert read_value(reader, keys[-1]) is None
                tail = writer.alloc(PAGE)
                tail.buf[:] = b"t" * PAGE
            joining = new_reader.result(5)
            assert fenced.wait(5)
            wait_until(lambda: read_value(joining, "kv") == b"a" * PAGE)
        try:
            assert pending.result(10) == [True] * len(handles)
            assert writer.batch_store(["tail"], [tail]) == [True]
            assert installing.wait(5)
            assert read_value(reader, keys[-1]) is None
        finally:
            allow_read.set()
        wait_until(lambda: read_value(reader, keys[-1]) == bytes([5]) * PAGE)
    if remote_ssd:
        from maru_storage_service.drivers import ssd_extents

        handler = MaruHandler(reader.config)
        handler._cpu = reader
        assert handler.ssd_max_frame_items == 1
        wait_until(lambda: writer.attach_info.ssd_frame_items == 1)
        with writer._rdma.stages.load(), handler.remote_ssd_request():
            for rank in (writer, handler, writer, handler):
                assert read_value(rank, "kv", offthread=True) == b"a" * PAGE
        regions = pair.memory.staging_regions
        wait_until(lambda: not regions.stats()["read_held_bytes"].get("gpu"))

        def fail_read(*args, **kwargs):
            raise OSError("read failed")

        with monkeypatch.context() as patch:
            patch.setattr(ssd_extents, "transfer", fail_read)
            assert read_value(handler, "kv", offthread=True) is None
        assert read_value(handler, "kv", offthread=True) == b"a" * PAGE
        reader.close()
        wait_until(lambda: not regions.stats()["read_held_bytes"].get("gpu"))
    else:
        assert read_value(reader, "kv") == b"a" * PAGE
        posts = len(reader._rdma.transport.agent.released)
        assert read_value(reader, "kv") == b"a" * PAGE
        assert len(reader._rdma.transport.agent.released) > posts


def test_worker_reconnects_its_read_peer_while_control_stays_connected(pair):
    store(pair)
    reader = pair.client("reader", load_only=True)
    storage = reader._storage
    transport = reader._rdma.transport
    peer = reader.attach_info.peers[0].agent_name
    transport.fail_next()
    assert reader.batch_retrieve(["kv"]) == [None]
    wait_until(lambda: transport.peer_ready_hint(peer))
    [read] = reader.batch_retrieve(["kv"])
    assert bytes(read.view) == b"a" * PAGE
    reader.release_retrieved([read])
    assert reader._storage is storage and not storage.closed
    wait_until(lambda: reader._rdma.snapshot().get("kept_slots") == 1)


@pytest.mark.parametrize("pair", ["store_batches"], indirect=True)
def test_remote_credit_keeps_up_with_consecutive_store_steps(pair, monkeypatch):
    writer = pair.client()
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0
    for step in range(3):
        keys = [f"{step}-{i}" for i in range(24)]
        handles = [writer.alloc(PAGE) for _ in keys]
        assert writer.batch_store(keys, handles) == [True] * len(keys)
    assert pair.memory.pools.bytes_in(PageState.READY) == 72 * PAGE


@pytest.mark.parametrize("reader_held", [False, True])
def test_full_pool_resumes_staged_write_after_retire(pair, monkeypatch, reader_held):
    writer = pair.client()
    waiting = threading.Event()
    waiting_on_reader = threading.Event()
    release_reader = threading.Event()
    if reader_held:
        pools = pair.memory.pools
        pools.budgets.transfer_reserve_bytes["dram"] = (
            pools.bytes_in(PageState.FREE) - PAGE
        )
        monkeypatch.setattr(
            pair.memory.store.local_pins,
            "readers",
            lambda ref: int(not release_reader.is_set()),
        )
    remote_call = pair.gpu.store.remote.call

    def observe(code, req, **kwargs):
        reply = remote_call(code, req, **kwargs)
        if (
            code == RemoteMessageType.RESERVE
            and reply.short_reason == "space"
            and reply.waiting
        ):
            waiting.set()
            if pair.memory.pools.bytes_in(PageState.RETIRING):
                waiting_on_reader.set()
        return reply

    monkeypatch.setattr(pair.gpu.store.remote, "call", observe)
    usable = pair.memory.pools.grade_room(pair.memory.store.credit_tiers, PAGE)
    with pause_call(monkeypatch, pair.memory.store.metadata, "retire") as (
        retiring,
        _,
        _,
    ):
        for i in range(usable):
            assert writer.batch_store([str(i)], [writer.alloc(PAGE)]) == [True]
        source = writer.alloc(PAGE)
        source.buf[:] = b"r" * PAGE
        pending = writer.store_async(["after-retire"], [source])
        assert waiting.wait(5) and retiring.wait(5)
        assert not pending.done()
    if reader_held:
        try:
            assert waiting_on_reader.wait(5) and not pending.done()
        finally:
            release_reader.set()
            pair.memory.store.wake_eviction()
    assert pending.result(5) == [True]
    if not reader_held:
        assert read_value(writer, "after-retire") == b"r" * PAGE


@pytest.mark.parametrize("pair", ["store_batches"], indirect=True)
def test_worker_stages_the_next_step_while_reserve_is_in_flight(pair, monkeypatch):
    writer = pair.client()
    with pause_call(monkeypatch, pair.memory.role.ops, "reserve") as (entered, _, _):
        first = writer.store_async(["first"], [writer.alloc(PAGE)])
        assert entered.wait(5)
        handles = [writer.alloc(PAGE) for _ in range(8)]
    assert first.result(5) == [True]
    assert writer.batch_store([f"next-{i}" for i in range(8)], handles) == [True] * 8


class WorkerClock:
    """The worker's clock, moved only by the test."""

    def __init__(self, monkeypatch):
        self.now = time.monotonic()
        monkeypatch.setattr(
            "maru_handler.client.maru_client.time",
            SimpleNamespace(monotonic=lambda: self.now),
        )

    def advance(self, seconds, *, wake=True):
        from maru_handler.client.maru_client import _deadlines

        self.now += seconds
        if wake:  # run the timers now due; without, they run late
            _deadlines().schedule(self.now, lambda: None)


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
@pytest.mark.parametrize("timer", ["on_time", "late"])
@pytest.mark.parametrize("cancel", ["taken", "not_taken_once"])
def test_a_credit_after_the_grant_deadline_is_returned_unwritten(
    pair, monkeypatch, timer, cancel
):
    writer = pair.client()
    assert writer.batch_store(["warm"], [writer.alloc(PAGE)]) == [True]
    returns = []
    real_cancel = pair.memory.role.ops.cancel

    def cancel_once_busy(origin, req, done):
        if req.locations:
            returns.append(req.locations)
            if cancel == "not_taken_once" and len(returns) == 1:
                done(CancelResponse(Status.BUSY, error=OP_WINDOW_FULL))
                return
        real_cancel(origin, req, done)

    monkeypatch.setattr(pair.memory.role.ops, "cancel", cancel_once_busy)
    clock = WorkerClock(monkeypatch)
    with pause_call(monkeypatch, pair.memory.role.ops, "reserve") as (held, go, _):
        pending = writer.store_async(["late"], [writer.alloc(PAGE)])
        assert held.wait(5)
        # A late timer leaves the decision to the hand-off, by the clock
        clock.advance(writer.config.store_timeout_s + 1, wake=timer == "on_time")
        if timer == "on_time":
            assert pending.result(5) == [False]
        go.set()
        assert pending.result(5) == [False]
    wait_until(lambda: len(returns) == (2 if cancel == "not_taken_once" else 1))
    wait_until(lambda: pair.memory.pools.bytes_in(PageState.CREDITED) == 0)
    assert writer.stats["store_skipped_grant_timeout"] == 1
    assert writer.batch_exists(["warm", "late"]) == [True, False]
    assert writer.batch_store(["next"], [writer.alloc(PAGE)]) == [True]


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_the_hand_off_reads_the_clock_under_its_lock(pair, monkeypatch):
    writer = pair.client()
    assert writer.batch_store(["warm"], [writer.alloc(PAGE)]) == [True]
    clock = WorkerClock(monkeypatch)

    class HandOff:
        """The worker lock; holds the refill thread at the credit hand-off."""

        def __init__(self, lock):
            self.lock, self.armed = lock, False
            self.reached, self.go = threading.Event(), threading.Event()

        def __enter__(self):
            if self.armed and sys._getframe(1).f_code.co_name == "_grant_staged":
                self.armed = False
                self.reached.set()
                assert self.go.wait(5)
            return self.lock.__enter__()

        def __exit__(self, *exc):
            return self.lock.__exit__(*exc)

        def __getattr__(self, name):
            return getattr(self.lock, name)

    gate = HandOff(writer._lock)
    monkeypatch.setattr(writer, "_lock", gate)
    with pause_call(monkeypatch, pair.memory.role.ops, "reserve") as (held, go, _):
        pending = writer.store_async(["crossed"], [writer.alloc(PAGE)])
        assert held.wait(5)
        gate.armed = True
        go.set()
        assert gate.reached.wait(5)
        # The deadline passes while the hand-off waits for the lock
        clock.advance(writer.config.store_timeout_s + 1, wake=False)
        gate.go.set()
        assert pending.result(5) == [False]
    wait_until(lambda: pair.memory.pools.bytes_in(PageState.CREDITED) == 0)
    assert writer.batch_exists(["crossed"]) == [False]


@pytest.mark.parametrize("pair", ["growth_dram"], indirect=True)
def test_an_offer_no_source_waits_for_is_not_installed(pair, monkeypatch):
    writer = pair.client()
    clock = WorkerClock(monkeypatch)
    post = writer._post
    offered, release = threading.Event(), threading.Event()

    def watch(task):
        if getattr(task, "__name__", "") == "install":
            offered.set()
        return post(task)

    monkeypatch.setattr(writer, "_post", watch)
    post(lambda: release.wait(5))  # the sender starts nothing else meanwhile
    pending = writer.store_async(["offered"], [writer.alloc(PAGE)])
    try:
        assert offered.wait(5)
        clock.advance(writer.config.store_timeout_s + 1)
        assert pending.result(5) == [False]
    finally:
        release.set()
    flushed = threading.Event()
    post(flushed.set)
    assert flushed.wait(5)
    assert writer._rdma.installed == (None, 0)


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_one_request_writes_only_sources_still_waiting(pair, monkeypatch):
    writer = pair.client()
    assert writer.batch_store(["warm"], [writer.alloc(PAGE)]) == [True]
    clock = WorkerClock(monkeypatch)
    with pause_call(monkeypatch, writer, "_place_staged") as (placing, place, _):
        early = writer.store_async(["early"], [writer.alloc(PAGE)])
        assert placing.wait(5)
        clock.advance(writer.config.store_timeout_s / 2)
        late = writer.store_async(["late"], [writer.alloc(PAGE)])
        with pause_call(monkeypatch, pair.memory.role.ops, "reserve") as (
            held,
            go,
            _,
        ):
            place.set()  # one CREDIT for both sources
            assert held.wait(5)
            clock.advance(writer.config.store_timeout_s / 2 + 1)
            assert early.result(5) == [False]
            go.set()
            assert late.result(5) == [True]
    wait_until(lambda: pair.memory.pools.bytes_in(PageState.CREDITED) == 0)
    assert writer.batch_exists(["early", "late"]) == [False, True]


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_busy_credit_answers_end_at_the_grant_deadline(pair, monkeypatch):
    from maru_common.remote_protocol import ReserveResponse

    writer = pair.client()
    call = pair.gpu.store.remote.call
    asked = []

    def busy(code, request, **kwargs):
        if code == RemoteMessageType.RESERVE:
            asked.append(request.progress_seq)
            if request.progress_seq == asked[0]:
                return ReserveResponse(Status.BUSY, error=OP_WINDOW_FULL)
        return call(code, request, **kwargs)

    class SenderWaits:
        """The send lock; tells when the sender thread waits for it."""

        def __init__(self, lock):
            self.lock, self.waiting = lock, threading.Event()

        def acquire(self, *args, **kwargs):
            if threading.current_thread().name == "maru-write-done":
                self.waiting.set()
            return self.lock.acquire(*args, **kwargs)

        def release(self):
            self.lock.release()

    monkeypatch.setattr(pair.gpu.store.remote, "call", busy)
    clock = WorkerClock(monkeypatch)
    pending = writer.store_async(["busy"], [writer.alloc(PAGE)])
    wait_until(lambda: asked)
    storage = writer._storage
    lock = SenderWaits(storage._send_lock)
    monkeypatch.setattr(storage, "_send_lock", lock)
    lock.lock.acquire()
    try:
        clock.advance(1)  # the BUSY resend now waits for the send lock
        assert lock.waiting.wait(5)
        clock.advance(writer.config.store_timeout_s)
        assert pending.result(5) == [False]
    finally:
        lock.lock.release()
    # Decided with the lock held: no source waits, so nothing is sent
    later = writer.store_async(["later"], [writer.alloc(PAGE)])
    assert later.result(5) == [True]
    assert asked.count(asked[0]) == 1
    assert writer.stats["store_skipped_grant_timeout"] == 1


@pytest.mark.parametrize("pair", ["slow_writer"], indirect=True)
@pytest.mark.parametrize("delay", ["descriptor", "worker_metadata"])
def test_first_reserve_waits_for_writer_setup_before_granting_credit(
    pair, monkeypatch, delay
):
    remote = pair.gpu.store.remote
    ordinary = remote.options["timeout_s"]
    entered, release = threading.Event(), threading.Event()
    parts = pair.memory.role.parts

    calls = []
    reserves = []
    call = remote.connection.call

    def observe(code, request, timeout):
        calls.append((code, timeout))
        reply = call(code, request, timeout)
        if code == RemoteMessageType.RESERVE:
            reserves.append((request.domain, reply))
        return reply

    def pause_first():
        if not entered.is_set():
            entered.set()
            assert release.wait(6)

    if delay == "descriptor":
        descriptor = parts._agent

        def delayed_descriptor(domain, entry):
            pause_first()
            return descriptor(domain, entry)

        monkeypatch.setattr(parts, "_agent", delayed_descriptor)
    else:
        add = parts._add

        def delayed_metadata(transport, name, metadata):
            if transport is not parts.transport:
                pause_first()
            return add(transport, name, metadata)

        monkeypatch.setattr(parts, "_add", delayed_metadata)

    other = pair.start_gpu(
        dataclasses.replace(
            pair.config, node_id="gpu-b", socket=pair.config.socket + ".b"
        )
    )
    other_remote = other.store.remote
    other_call = other_remote.connection.call
    completed = []

    def record_other(code, request, timeout):
        reply = other_call(code, request, timeout)
        if reply.status == Status.OK:
            completed.append((code, timeout))
        return reply

    monkeypatch.setattr(other_remote.connection, "call", record_other)
    monkeypatch.setattr(remote.connection, "call", observe)
    with ThreadPoolExecutor(max_workers=1) as pool:
        connecting = pool.submit(pair.client, engine_id="tp", legacy=True)
        try:
            assert entered.wait(5)
            readers = [
                pair.client(engine_id="tp", tp_rank=rank, load_only=True)
                for rank in (1, 2)
            ]
            assert all(reader._rdma.name in parts._agents for reader in readers)
            other_writer = pair.client("other", path=other.config.socket, legacy=True)
            handles = [other_writer.alloc(PAGE) for _ in range(4)]
            assert (
                other_writer.batch_store([f"other-{i}" for i in range(4)], handles)
                == [True] * 4
            )
            wait_until(lambda: other_writer.credits.unused_bytes >= PAGE)
            wait_until(lambda: (RemoteMessageType.PING, ordinary) in completed)
            assert {
                (RemoteMessageType.RESERVE, ordinary),
                (RemoteMessageType.WRITE_DONE, ordinary),
            } <= set(completed)
            assert not release.wait(ordinary * 2)
            assert not connecting.done() and not pair.gpu.store._credits
            assert not remote.connection.closed
        finally:
            release.set()
        worker = connecting.result(5)
    domain, first = reserves[0]
    assert first.status == Status.OK and len(first.credits) == 4
    assert first.write_agent.domain == domain
    installed = parts._writers[domain].transport.agent.peers
    assert {reader._rdma.name for reader in readers} <= installed
    wait_until(lambda: worker.credits.unused_bytes == 4 * PAGE)
    assert worker.attach_info.staging.timeout_s == ordinary
    handles = [worker.alloc(PAGE) for _ in range(4)]
    keys = [f"cold-{i}" for i in range(4)]
    for i, handle in enumerate(handles):
        handle.buf[:] = bytes([i]) * PAGE
    assert worker.batch_store(keys, handles) == [True] * 4
    wait_until(lambda: worker.credits.unused_bytes >= PAGE)
    for reader in readers:
        reads = reader.batch_retrieve(keys)
        try:
            assert [bytes(r.view) for r in reads] == [
                bytes([i]) * PAGE for i in range(4)
            ]
        finally:
            reader.release_retrieved(reads)
    budgets = [t for code, t in calls if code == RemoteMessageType.RESERVE]
    assert budgets[0] == 4 + ordinary and set(budgets[1:]) == {ordinary}
    wait_until(lambda: (RemoteMessageType.PING, ordinary) in calls)
    assert pair.gpu.ended is None and other.ended is None


@pytest.mark.parametrize(
    "pair,pending_cap",
    [("dram", False), ("dram", True), ("ssd", False), ("ssd", True)],
    indirect=["pair"],
)
def test_catalog_publication_waits_for_memory_commit(pair, monkeypatch, pending_cap):
    writer = pair.client()
    held, release = threading.Event(), threading.Event()
    real = pair.memory.store.metadata.commit
    if pending_cap:
        pair.memory.pools.budgets.commit_pending_max_bytes = PAGE
        other, _ = pair.raw()
        grant = other.credit(2 * PAGE)
        waiting = threading.Event()
        remote_call = pair.gpu.store.remote.call

        def observe(code, req, **kwargs):
            reply = remote_call(code, req, **kwargs)
            if (
                code == RemoteMessageType.RESERVE
                and reply.waiting
                and reply.short_reason == "pending"
            ):
                waiting.set()
            return reply

        monkeypatch.setattr(pair.gpu.store.remote, "call", observe)
        clock = WorkerClock(monkeypatch)

    def commit(items):
        held.set()
        assert release.wait(5)
        return real(items)

    monkeypatch.setattr(pair.memory.store.metadata, "commit", commit)
    handle = writer.alloc(PAGE)
    handle.buf[:] = b"b" * PAGE
    pending = writer.store_async(["kv"], [handle])
    assert held.wait(5)
    try:
        assert not pending.done()
        second = writer.alloc(PAGE)
        second.buf[:] = b"s" * PAGE
        next_commit = writer.store_async(["next"], [second])
        if pending_cap:
            assert waiting.wait(5)
            assert not next_commit.done()
            # Every backend ends an unassigned source at its grant deadline
            clock.advance(writer.config.store_timeout_s + 1)
            returned = other.request(
                NodeMessageType.CREDIT_RETURN, CreditReturnRequest(grant.credits[:1])
            )
            assert returned.items[0].result == ItemResult.OK
            req = other.stamp(
                WriteDoneRequest(
                    PLACEHOLDER_OP,
                    [
                        WriteDoneItem(
                            Key("ns", "independent"),
                            grant.credits[1],
                            8,
                            domain=grant.write_agent.domain,
                        )
                    ],
                )
            )
            independent = other.conn.submit(NodeMessageType.WRITE_DONE, req)
        wait_until(lambda: pair.memory.pools.bytes_in(PageState.PENDING) == 2 * PAGE)
        assert handle.location != second.location
        assert writer.batch_exists(["kv", "next"]) == [False, False]
    finally:
        release.set()
    assert pending.result(5) == [True]
    if pending_cap:
        assert independent.result(5).items[0].result == ItemResult.ADDED
        assert next_commit.result(5) == [False]
        assert writer.stats["store_skipped_grant_timeout"] == 1
    else:
        assert next_commit.result(5) == [True]
    assert writer.batch_exists(["kv", "next"]) == [True, not pending_cap]


def test_stalled_ssd_write_bounds_other_gpu_grants(ssd_pair, monkeypatch):
    from maru_storage_service.drivers import ssd_extents
    from tests.unit.ssd_harness import pause_call as pause_writes

    pair = ssd_pair
    remote = pair.gpu.store.remote
    monkeypatch.setattr(remote, "options", dict(remote.options, timeout_s=5))
    second = pair.start_gpu(
        dataclasses.replace(
            pair.config, node_id="gpu-b", socket=pair.config.socket + ".b"
        )
    )
    a = pair.client(rdma_load_reserve=0)
    b = pair.client("other", path=second.config.socket, store_timeout_s=0.5)
    keys = [f"held-{i}" for i in range(8)]
    entered, resume = pause_writes(monkeypatch, ssd_extents, "transfer")
    try:
        writes = a.store_async(keys, [a.alloc(PAGE) for _ in keys])
        assert entered.wait(3)
        wait_until(
            lambda: pair.memory.pools.bytes_in(PageState.TRANSFER) == len(keys) * PAGE
        )
        with pause_call(
            monkeypatch,
            pair.memory.role.ops,
            "cancel",
            when=lambda origin, req, done: (
                req.worker == b.identity.incarnation and req.progress_seq
            ),
        ) as (withdrawn, _, _):
            waiting = b.store_async(["waiting"], [b.alloc(PAGE)])
            wait_until(lambda: b.stats["store_grant_space_limited"])
            monkeypatch.setattr(pair.memory.pools, "_ssd_write_timeout_s", 0)
            assert waiting.result(3) == [False] and withdrawn.wait(3)
            assert b.stats["store_skipped_grant_timeout"]
        b.config.store_timeout_s = 30
        assert b.store_async(["stalled"], [b.alloc(PAGE)]).result(3) == [False]
        assert b.stats["store_skipped_grant_stalled"]
        assert not writes.done() and not any(b.batch_exists(keys))
    finally:
        resume.set()
    assert writes.result(3) == [True] * len(keys)
    assert all(b.batch_exists(keys))
    assert b.batch_store(["next"], [b.alloc(PAGE)]) == [True]


@pytest.mark.parametrize("pair", ["dram", "local_cxl"], indirect=True)
def test_credit_replay_and_return_use_the_same_reservation(pair):
    worker, _ = pair.raw()
    request = worker.stamp(CreditRequest(PLACEHOLDER_OP, "session", PAGE))
    first = worker.credit(PAGE, stamped=request)
    again = worker.credit(PAGE, stamped=request)
    assert again.credits == first.credits
    assert len(pair.gpu.store._reserves) == 1
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == PAGE
    assert first.status == Status.OK and len(first.credits) == 1
    response = worker.request(
        NodeMessageType.CREDIT_RETURN, CreditReturnRequest(first.credits)
    )
    assert response.items[0].result == ItemResult.OK
    assert not pair.gpu.store._credits
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0

    pools = pair.memory.pools.pool_ids()
    # Leave FREE pages only in pools this worker cannot map.
    if len(pools) > 1:
        held = worker.credit(4 * PAGE).credits
        assert len(held) == 4 and all(c.pool_id == pools[0] for c in held)
        excluded = pools[1:]
    else:
        excluded = pools
    request = worker.stamp(CreditRequest(PLACEHOLDER_OP, "session", PAGE, excluded))
    denied = worker.credit(PAGE, stamped=request)
    assert not denied.credits and not denied.space_limited


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_rejected_catalog_commits_release_the_worker_credit_budget(pair, monkeypatch):
    writer = pair.client()
    keys = [f"rejected-{i}" for i in range(4)]
    handles = [writer.alloc(PAGE) for _ in keys]
    with monkeypatch.context() as patch:
        patch.setattr(
            pair.catalog.server.ms_service.catalog, "check_commit", lambda *_: "refused"
        )
        assert writer.batch_store(keys, handles) == [False] * len(keys)
    assert writer.batch_exists(keys) == [False] * len(keys)
    assert pair.memory.pools.bytes_in(PageState.FREE) == 16 * PAGE
    assert writer.batch_store(["next"], [writer.alloc(PAGE)]) == [True]


def test_failed_write_agent_load_returns_the_full_grant(pair, monkeypatch):
    load = FakeTransport.add_peer
    failed = []

    def fail_once(transport, metadata, *, peer=None):
        if peer and "-write-" in peer and not failed:
            failed.append(peer)
            raise RuntimeError("write agent unavailable")
        return load(transport, metadata, peer=peer)

    monkeypatch.setattr(FakeTransport, "add_peer", fail_once)
    worker = pair.client()
    assert worker.batch_store(["refused"], [worker.alloc(PAGE)]) == [False]
    assert len(failed) == 1 and worker.credits.unused_bytes == 0
    wait_until(lambda: not pair.gpu.store._credits, what="unused grant returned")
    handle = worker.alloc(PAGE)
    assert worker.batch_store(["after-bind-failure"], [handle]) == [True]


def test_returning_remote_credit_releases_128_worker_bindings(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    worker = pair.client(legacy=True)
    returned = set()
    for batch in range(32):
        if batch:
            worker._refill_once()
        wait_until(lambda: worker.credits.unused_bytes == 4 * PAGE)
        assert len(worker._rdma._credit_agents) == 4
        returned.update(worker._rdma._credit_agents)
        worker._on_notify(
            Notify(NotifyKind.CREDIT_RETURN, bytes=4 * PAGE), worker._storage
        )
        wait_until(lambda: not worker._rdma._credit_agents)
    assert len(returned) == 128
    assert worker.credits.unused_bytes == 0
    assert not pair.gpu.store._credits
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0


def test_unknown_write_fences_the_shared_instance_before_reclaim(pair):
    first, _ = pair.raw()
    second, _ = pair.raw()
    a, b = first.credit(PAGE), second.credit(PAGE)
    assert a.write_agent.domain == b.write_agent.domain
    domain = a.write_agent.domain
    request = first.stamp(
        WriteDoneRequest(
            PLACEHOLDER_OP,
            [
                WriteDoneItem(
                    Key("ns", "unknown"),
                    a.credits[0],
                    PAGE,
                    domain,
                    TransferEnd.UNKNOWN,
                )
            ],
        )
    )
    assert (
        first.request(NodeMessageType.WRITE_DONE, request).items[0].result
        == ItemResult.OK
    )
    assert domain in pair.memory.role.parts._closed_domains
    assert pair.memory.pools.bytes_in(PageState.QUARANTINED) == 0
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0
    assert not pair.gpu.store._credits
    newer = second.credit(PAGE)
    assert newer.write_agent.domain.number > domain.number


@pytest.mark.parametrize("failure", ["idle_ttl", "write_error"])
def test_worker_resumes_storing_after_its_cached_domain_is_fenced(pair, failure):
    writer = pair.client(legacy=True)
    wait_until(lambda: writer.credits.unused_bytes == 4 * PAGE)
    original = pair.gpu.store.workers.domains["instance"]
    if failure == "idle_ttl":
        ops = pair.memory.role.ops
        now = time.monotonic()
        ops._clock = lambda: now + 120
        assert ops.sweep() == 4
        assert original in pair.memory.role.parts._closed_domains
    else:
        writer._rdma.transport.fail_next()
    handle = writer.alloc(PAGE)
    handle.buf[:] = b"a" * PAGE
    assert writer.batch_store(["failed"], [handle]) == [False]
    assert writer._rdma.capacity() == writer._rdma.slot_count
    wait_until(
        lambda: (
            pair.gpu.store.workers.domains.get("instance", original) != original
            and writer.credits.unused_bytes >= PAGE
        )
    )
    assert original in pair.memory.role.parts._closed_domains
    handle = writer.alloc(PAGE)
    assert handle.remote.agent.domain.number > original.number
    handle.buf[:] = b"b" * PAGE
    assert writer.batch_store(["resumed"], [handle]) == [True]
    assert writer.batch_exists(["failed", "resumed"]) == [False, True]


def test_worker_exit_fences_only_its_instance_domain(pair):
    first = pair.client("first")
    second = pair.client("second")
    for worker in (first, second):
        assert worker.batch_store(["shared"], [worker.alloc(PAGE)]) == [True]
    domain = pair.gpu.store.workers.domains["first"]
    other = pair.gpu.store.workers.domains["second"]
    pair.gpu.store.workers._worker_exited(first.identity.incarnation)
    wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
    assert other not in pair.memory.role.parts._closed_domains
    assert second.connected


@pytest.mark.parametrize("pair", ["one_worker_budget"], indirect=True)
def test_cuda_stop_fences_writes_and_keeps_worker_ownership(pair):
    writer = pair.client()
    assert writer.batch_store(["ready"], [writer.alloc(PAGE)]) == [True]
    handle = writer.alloc(PAGE)
    domain = pair.gpu.store.workers.domains["instance"]
    writer.stop()
    wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
    assert handle in writer._handles and handle.state == "writing"
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.client(load_only=True)


def test_inflight_read_keeps_its_orphan_pin_while_the_gpu_ss_restarts(pair):
    from maru_handler.client.server_conn import ServerConn, WorkerIdentity
    from maru_handler.client.worker_rdma import WorkerRdma

    store(pair)
    raw, agent = pair.raw()
    info = raw.response
    server = ServerConn(
        info.server,
        WorkerIdentity("raw", 0, 0, raw.incarnation, "ns"),
        node_id=info.node_id,
        node_epoch=info.node_epoch,
        pid=info.pid,
        pid_start=info.pid_start,
        timeout_s=1,
    )
    config = MaruConfig(
        maru_node=pair.config.socket,
        engine_id="raw",
        cache_namespace="ns",
        chunk_size_bytes=PAGE,
        rdma_staging_size=4 * PAGE,
        rdma_timeout_s=5,
    )
    rdma = WorkerRdma(
        config, PAGE, transport_factory=lambda name: agent, progress=False
    )
    try:
        server.open()
        hit = server.lookup_and_pin(["kv"])[0].outcome(0)
        rdma.notify_peers(info.peers)
        agent.stall()
        pending = rdma.start(hit, rdma.capture(), server.unpin)
        assert pending.flight is not None
        pair.gpu.stop()
        pair.gpu = pair.start_gpu()
        assert raw.incarnation in pair.gpu.role.orphans.pending
        assert pair.catalog.server.ms_service.pins.get(hit.pin_id) is not None
        agent.finish_stalled()
        rdma.progress()
        read = pending.result()
        assert read is not None and bytes(read.view) == b"a" * PAGE
        read.release()
        assert server._flush_unpins()
        assert pair.catalog.server.ms_service.pins.get(hit.pin_id) is None
    finally:
        server.close()
        rdma.close()


def test_control_disconnect_invalidates_peers_and_ends_the_gpu_run(pair, monkeypatch):
    store(pair)
    reader = pair.client("reader", load_only=True)
    scheduler = pair.client("scheduler", metadata_only=True)
    keys = [Key("ns", "kv")]
    assert scheduler._server.probe(keys)[0].result == ItemResult.HIT
    assert scheduler.residency_scope() is None  # memory nodes evict
    stopping, resume = threading.Event(), threading.Event()
    stop_workers = pair.gpu.role.stop_workers

    def hold_workers():
        stopping.set()
        assert resume.wait(5)
        stop_workers()

    monkeypatch.setattr(pair.gpu.role, "stop_workers", hold_workers)
    try:
        pair.gpu.store.remote.connection.close()
        assert stopping.wait(5)
        wait_until(lambda: not reader._rdma._peers)
        assert scheduler._server.probe(keys)[0].result == ItemResult.MISS
        miss = reader._server.lookup_and_pin(["kv"])[0].outcome(0)
        assert miss.result == ItemResult.MISS and miss.pin_id is None
    finally:
        resume.set()
    assert pair.gpu.wait_finished(5)
    assert pair.gpu.ended


def test_control_disconnect_still_closes_run_if_withdrawal_is_unanswered(
    pair, monkeypatch
):
    peers = []

    def unanswered(usage):
        peers.append(pair.gpu.server.memory_peer)
        raise RpcUnknownError("heartbeat unanswered")

    monkeypatch.setattr(pair.gpu.server, "heartbeat", unanswered)
    pair.gpu.store.remote.connection.close()
    assert pair.gpu.wait_finished(5)
    assert peers == [None]
    assert (
        pair.catalog.server.ms_service.registry.nodes["gpu"].session.closed_at
        is not None
    )


def test_lost_registration_reply_is_retried_before_workers_connect(pair, monkeypatch):
    pair.gpu.stop()
    rpc = pair.catalog.rpc
    answer = rpc._answer
    attempts = []

    def drop_first_reply(frame):
        reply = answer(frame)
        _, request = rpc._serializer.decode_request(frame)
        if (
            isinstance(request, NodeHeartbeatRequest)
            and request.memory_peer is not None
        ):
            _, response = rpc._serializer.decode_response(reply)
            with socket.socket(socket.AF_UNIX) as worker:
                attempts.append(
                    (request, response.status, worker.connect_ex(pair.config.socket))
                )
            if len(attempts) == 1:
                return None
        return reply

    monkeypatch.setattr(rpc, "_answer", drop_first_reply)
    gpu = pair.start_gpu()
    request = attempts[0][0]
    assert request.session == gpu.server.session
    assert request.memory_peer == ("memory", pair.memory.node_epoch)
    assert attempts == [(request, Status.OK, errno.ECONNREFUSED)] * 2
    worker = pair.client(load_only=True)
    assert worker.attach_info.node_epoch == gpu.node_epoch


@pytest.mark.parametrize("repeated", [False, True], ids=["once", "every-join"])
def test_failed_read_join_preserves_another_workers_store(pair, monkeypatch, repeated):
    writer = store(pair)
    handle = writer.alloc(PAGE)
    handle.buf[:] = b"b" * PAGE
    domain = pair.gpu.store.workers.domains["instance"]
    parts = pair.memory.role.parts
    target = parts._writers[domain].transport if repeated else parts.transport
    transport = writer._rdma.transport

    with closing(FakeTransport("worker-b")) as agent:
        join = ReadJoinRequest("worker-b", agent.metadata())

        def reattach():
            with closing(RawWorker(pair.config.socket)) as worker:
                assert (
                    worker.attach(
                        capabilities=[WORKER_RDMA_CAPABILITY], instance="b"
                    ).status
                    == Status.OK
                )
                return worker.request(NodeMessageType.READ_JOIN, join).status

        def refuse(metadata):
            assert metadata == join.agent_metadata
            raise RuntimeError("peer metadata refused")

        with pause_call(monkeypatch, transport, "poll_nowait") as (polling, _, _):
            transport.stall()
            pending = writer.store_async(["during-join"], [handle])
            assert polling.wait(3)
            with monkeypatch.context() as patch:
                patch.setattr(target, "add_peer", refuse)
                for _ in range(2 if repeated else 1):
                    assert reattach() == Status.REJECTED
                    assert "worker-b" not in parts._agents
                    assert not parts.transport.has_peer("worker-b")
            assert transport.finish_stalled() == 1
            transport.stall(False)
        assert pending.result(3) == [True]
        if not repeated:
            assert reattach() == Status.OK

    assert not pair.memory.ended and not pair.gpu.ended
    assert pair.gpu.store.workers.domains[domain.instance] == domain
    after = writer.alloc(PAGE)
    assert writer.batch_store(["after-join"], [after]) == [True]
    assert after.remote.agent.domain == domain
    reads = writer.batch_retrieve(["kv", "during-join"])
    assert [bytes(r.view) for r in reads] == [b"a" * PAGE, b"b" * PAGE]
    writer.release_retrieved(reads)


@pytest.mark.parametrize(
    ("pair", "restart"),
    [
        ("dram", "stop"),
        ("dram", "rollback_failure"),
        ("growth_recovery", "stop"),
        (("growth_reset", 1), "reset"),
    ],
    indirect=["pair"],
)
def test_memory_restart_uses_new_pool_registrations(pair, monkeypatch, restart):
    writer = store(pair)
    before = pair.gpu.store.remote.peers[0]
    if pair.memory.dynamic and restart != "reset":
        wait_until(lambda: len(before.pools) == MAX_BATCH + 1)
        wait_until(lambda: read_value(writer, "upper") == b"old")
        last = pair.catalog.server.ms_service.catalog.locations(Key("ns", "kv"))[0]
        assert last.location.pool_id == before.pools[-1].pool_id
    if restart == "reset":
        wait_until(lambda: read_value(writer, "kv") == b"a" * PAGE)
        old_read = writer.start_retrieve(["kv"])
        with pause_call(
            monkeypatch, pair.memory.role.parts.transport.agent, "register_memory"
        ) as (registering, resume, _):
            pending = writer.store_async(
                [str(i) for i in range(4)], [writer.alloc(PAGE) for _ in range(4)]
            )
            pair.resume_preparation.set()
            assert registering.wait(5)
            pair.memory.role.extension.generation = "g2"
            assert not pair.memory.role.check_generation()
            assert pair.gpu.wait_finished(5)
            assert old_read.result() == [None]
            resume.set()
        assert pair.memory.wait_finished(5) and pair.memory.teardown_failed is None
    elif restart == "rollback_failure":
        parts = pair.memory.role.parts
        (entry,) = parts._writers.values()
        remove = parts.transport.remove_peer
        failed = []

        def refuse(metadata):
            raise RuntimeError("peer metadata unavailable")

        def fail_rollback(name):
            if not failed:
                failed.append(name)
                raise RuntimeError("peer removal failed")
            remove(name)

        with monkeypatch.context() as patch:
            patch.setattr(entry.transport, "add_peer", refuse)
            patch.setattr(parts.transport, "remove_peer", fail_rollback)
            with pytest.raises(StorageUnavailableError):
                pair.client("b", load_only=True)
        assert pair.memory.wait_finished(5) and pair.memory.new_run
        assert "peer removal failed" in pair.memory.ended
    else:
        pair.memory.stop()
    wait_until(lambda: pair.gpu.wait_finished(0))
    replacement = StorageService(
        dataclasses.replace(
            pair.memory.config,
            tiers=(dataclasses.replace(pair.memory.config.top, size=4 * PAGE),),
        )
        if pair.memory.dynamic and restart != "reset"
        else pair.memory.config,
        make_transport=lambda name, device: FakeTransport(name),
        rpc_timeout_s=0.3,
        evict_interval_s=100,
        **pair.memory_options,
    )
    pair.nodes.append(replacement)
    replacement.start()
    pair.gpu = pair.start_gpu()
    after = pair.gpu.store.remote.peers[0]
    assert after.node_epoch != before.node_epoch
    assert {p.pool_registration for p in after.pools}.isdisjoint(
        p.pool_registration for p in before.pools
    )
    reader = pair.client("reader", load_only=True)
    if replacement.dynamic and restart != "reset":
        wait_until(lambda: read_value(reader, "upper") == b"old")
        wait_until(lambda: read_value(reader, "kv") == b"a" * PAGE)
    else:
        assert reader.batch_retrieve(["kv"]) == [None]
    wait_until(lambda: writer.node_epoch == pair.gpu.node_epoch)
    if restart == "reset":
        pending.result(10)
    assert writer.batch_store(["after"], [writer.alloc(PAGE)]) == [True]


@pytest.mark.parametrize(
    ("pair", "capped"),
    [("default_staging_budget", False), ("auto_capped", True)],
    indirect=["pair"],
)
def test_staging_budget_for_concurrent_workers(pair, capped):
    for rank, (objects, longest, load_share, slots) in enumerate(
        ((3, 0, 0, 3), (5, 0, 0, 5), (4, 0, 0.5, 8), (1, 8, 0, 16))
    ):
        worker = pair.client(
            tp_rank=rank,
            step_objects=objects,
            staging_objects=longest,
            rdma_load_reserve=load_share,
        )
        assert worker.attach_info.staging.size == slots * PAGE
        if longest:
            assert worker.attach_info.staging.write_slots == longest
    if capped:
        with pytest.raises(AttachRefusedError, match="staging budget"):
            pair.client("extra", step_objects=1)
    else:
        pair.client("extra", step_objects=1)
        old = RawWorker(pair.config.socket)
        try:
            attached = old.attach(
                capabilities=[WORKER_RDMA_CAPABILITY, STAGED_STORE_CAPABILITY],
                instance="old",
                step_objects=(9 << 30) // PAGE,
            )
            assert attached.status == Status.OK and attached.staging.size == 8 << 30
        finally:
            old.close()


@pytest.mark.parametrize(("total_gib", "headroom_gib"), [(20, 4), (80, 8)])
def test_concurrent_staging_registration_reports_reduced_write_range(
    pair, monkeypatch, tmp_path, total_gib, headroom_gib
):
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        f"MemTotal: {total_gib << 20} kB\n"
        f"MemAvailable: {(headroom_gib << 20) + 12 * PAGE // 1024} kB\n"
    )
    monkeypatch.setattr("maru_handler.storage.cpu._MEMINFO", str(meminfo))
    entered, resume = threading.Event(), threading.Event()
    register = FakeTransport.register

    def limited(transport, addr, nbytes, tag=""):
        if tag == "worker-staging" and nbytes > 4 * PAGE:
            entered.set()
            assert resume.wait(5)
            raise MemoryError("registration limit")
        return register(transport, addr, nbytes, tag)

    monkeypatch.setattr(FakeTransport, "register", limited)
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(pair.client, "first", rdma_load_reserve=0.5)
        try:
            assert entered.wait(5)
            second = pair.client("second", rdma_load_reserve=0.5)
        finally:
            resume.set()
        first = pending.result(5)
    monkeypatch.setattr(FakeTransport, "register", register)
    third = pair.client("third", rdma_load_reserve=0.5)
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.client("extra")
    for worker in (first, second, third):
        approved = worker.attach_info.staging
        assert (approved.size, approved.write_slots) == (4 * PAGE, 2)
        handles = [worker.alloc(PAGE) for _ in range(2)]
        for wait in (0, None):
            with pytest.raises(CreditUnavailableError):
                worker.alloc(PAGE, wait_s=wait)
        for handle in handles:
            worker.free(handle)


@pytest.mark.parametrize("pair", ["local_cxl"], indirect=True)
def test_read_agent_metadata_covers_every_memory_pool(pair):
    writer = pair.client()
    for index in range(5):
        handle = writer.alloc(PAGE)
        handle.buf[:] = bytes([index]) * PAGE
        assert writer.batch_store([f"k{index}"], [handle]) == [True]
    reader = pair.client("reader", load_only=True)
    reads = reader.batch_retrieve([f"k{i}" for i in range(5)])
    assert all(r is not None for r in reads)
    assert len({r.location.pool_id for r in reads}) > 1
    for i, read in enumerate(reads):
        assert bytes(read.view) == bytes([i]) * PAGE
    duplicate = writer.alloc(PAGE)
    duplicate.buf[:] = b"x" * PAGE
    assert writer.batch_store(["k0"], [duplicate]) == [True]
    assert duplicate.location.pool_id != reads[0].location.pool_id
    assert pair.memory.pools.bytes_in(PageState.READY) == len(reads) * PAGE
    [original] = reader.batch_retrieve(["k0"])
    assert original.location == reads[0].location
    assert bytes(original.view) == bytes(PAGE)
    reader.release_retrieved([*reads, original])


@pytest.mark.parametrize(
    "after,pair",
    [
        ("connected", "ssd"),
        ("detach", "ssd"),
        ("restart", "ssd"),
        ("link_lost", "ssd"),
        ("connected", "dram"),
        ("restart", "dram"),
        ("reattach", "dram"),
        ("disconnect", "dram"),
        ("link_lost", "dram"),
    ],
    indirect=["pair"],
)
def test_pidfd_exit_releases_credit_and_pins_across_gpu_runs(pair, monkeypatch, after):
    store(pair)
    # The fake NIC lives in this process; the UDS and pidfd identify the child.
    agent = FakeTransport("child-reader")
    staging = read = None
    script = """
import json, sys
sys.path.insert(0, sys.argv[3])
from ms_node_helpers import RawWorker, PAGE
from maru_common.node_protocol import DetachRequest, NodeMessageType, ReadJoinRequest, RemoteStageRequest
from maru_common.remote_protocol import StageItem, StageEnd
from maru_common.storage_types import SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY, WORKER_RDMA_CAPABILITY, Key
from maru_handler.client.server_conn import ServerConn, WorkerIdentity
w = RawWorker(sys.argv[1])
caps = [WORKER_RDMA_CAPABILITY]
if sys.argv[4] == "ssd":
    caps.extend([SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY])
a = w.attach(capabilities=caps, instance="child-instance")
assert a.status.value == "OK"
assert w.request(NodeMessageType.READ_JOIN, ReadJoinRequest("child-reader", bytes.fromhex(sys.argv[2]))).status.value == "OK"
s = ServerConn(a.server, WorkerIdentity("raw", 0, 0, w.incarnation, "ns"), node_id=a.node_id, node_epoch=a.node_epoch, pid=a.pid, pid_start=a.pid_start, timeout_s=1)
s.open()
credit = w.credit(PAGE, s.session)
assert credit.status.value == "OK" and credit.credits
hit = s.lookup_and_pin(["kv"])[0].outcome(0)
assert hit.result.value == "HIT"
if stage := a.peers[0].stage:
    req = RemoteStageRequest(1, [StageItem(Key("ns", "kv"), hit.location)], stage.ssd_registration, 2000)
    assert w.request(NodeMessageType.REMOTE_STAGE, req).items[0].end == StageEnd.READY
print(json.dumps({"pin": hit.pin_id, "incarnation": w.incarnation}), flush=True)
command = sys.stdin.readline().strip()
if command == "detach":
    s.close()
    assert w.request(NodeMessageType.DETACH, DetachRequest(True)).status.value == "OK"
    print("detached", flush=True)
    sys.stdin.read()
elif command == "disconnect":
    w.close()
    sys.stdin.read()
elif command == "reattach":
    again = RawWorker(sys.argv[1], w.incarnation)
    assert again.attach(capabilities=caps, instance="child-instance").status.value == "OK"
    print("attached", flush=True)
    sys.stdin.read()
"""
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            script,
            pair.config.socket,
            agent.metadata().hex(),
            str(Path(__file__).resolve().parent),
            pair.memory.config.top.store,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        info = json.loads(child.stdout.readline())
        service = pair.catalog.server.ms_service
        assert service.pins.get(info["pin"]) is not None
        domain = pair.gpu.store.workers.domains["child-instance"]
        regions = pair.memory.staging_regions
        if regions:
            assert regions.stats()["read_held_bytes"]["gpu"] == PAGE
        if after == "restart":
            pin = service.pins.get(info["pin"])
            item = KeyLocation(pin.key, pin.location)
        if after == "restart" and not regions:
            (peer,) = pair.gpu.store.remote.peers
            pool = next(p for p in peer.pools if p.pool_id == pin.location.pool_id)
            staging, address = mapped(PAGE)
            agent.register(address, PAGE, "staging")
            agent.add_peer(peer.agent_metadata, peer=peer.agent_name)
            agent.stall()
            read = agent.post_nowait(
                "READ",
                peer.agent_name,
                [(address, pool.base + pin.location.offset, PAGE)],
            )
            assert read is not None and not read.completed
        if after in ("restart", "reattach"):
            pair.gpu.stop()
            pair.gpu = pair.start_gpu()
            assert info["incarnation"] in pair.gpu.role.orphans.pending
            assert service.pins.get(info["pin"]) is not None
        if after == "detach":
            child.stdin.write("detach\n")
            child.stdin.flush()
            assert child.stdout.readline().strip() == "detached"
            wait_until(lambda: pair.gpu.store.workers.get(info["incarnation"]) is None)
            assert regions.stats()["read_held_bytes"]["gpu"] == PAGE
        if after == "disconnect":
            child.stdin.write("disconnect\n")
            child.stdin.flush()
            wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
            registry = pair.gpu.store.workers
            with pause_call(monkeypatch, registry, "_worker_exited") as (
                entered,
                resume,
                finished,
            ):
                child.kill()
                child.wait(5)
                assert entered.wait(3)
                sibling = pair.client("child-instance", legacy=True)
                handle = sibling.alloc(PAGE)
                successor = handle.remote.agent.domain
                assert successor != domain
                resume.set()
                assert finished.wait(3)
            pair.gpu.store._control_tasks.submit(lambda: None).result(3)
            assert successor not in pair.memory.role.parts._closed_domains
            assert sibling.batch_store(["survives-exit"], [handle]) == [True]
        elif after == "reattach":
            child.stdin.write("reattach\n")
            child.stdin.flush()
            assert child.stdout.readline().strip() == "attached"
            worker_ops = pair.gpu.store
            orphan_reports = []
            monkeypatch.setattr(worker_ops, "_queue_exit", orphan_reports.append)
            with pause_call(monkeypatch, worker_ops.workers, "_grace_over") as (
                draining,
                resume,
                _,
            ):
                child.kill()
                child.wait(5)
                assert draining.wait(3)
                with worker_ops.orphans.lock:
                    assert info["incarnation"] not in worker_ops.orphans.pending
                    assert not orphan_reports
                assert service.pins.get(info["pin"]) is not None
                resume.set()
        elif after == "link_lost":
            server = pair.memory.role.parts.server
            dispatch, lost, delivered = server._dispatch, [], []

            def lossy(conn, decoded):
                if (
                    decoded.header.msg_type == RemoteMessageType.READER_EXIT
                    and decoded.request.worker == info["incarnation"]
                ):
                    if not lost:
                        lost.append(decoded)
                        return  # lost with the link, closed below
                    delivered.append(decoded)
                dispatch(conn, decoded)

            monkeypatch.setattr(server, "_dispatch", lossy)
            reported = threading.Event()
            metadata = pair.gpu.store.metadata
            worker_exit = metadata.worker_exit

            def exit_reported(refs, cause):
                reply = worker_exit(refs, cause)
                if reply.status == Status.OK and any(
                    r.incarnation == info["incarnation"] for r in refs
                ):
                    reported.set()
                return reply

            monkeypatch.setattr(metadata, "worker_exit", exit_reported)
            child.kill()
            child.wait(5)
            wait_until(lambda: lost)
            # MaruServer has the exit: the next run finds no orphan to report
            assert reported.wait(5)
            old = pair.gpu
            old.store.remote.connection.close()
            assert old.wait_finished(5)
            pair.gpu = pair.start_gpu()
            wait_until(lambda: delivered)
        elif after == "restart":
            resume = exit_before_orphan_drain(
                pair.gpu, child, info["incarnation"], monkeypatch
            )
            assert service.pins.get(info["pin"]) is not None
            assert pair.memory.server.retire([item]).items[0].result == ItemResult.KEPT
            if read is not None:
                assert agent.finish_stalled() == 1
                assert agent.poll_nowait(read) and read.completed
            resume()
        else:
            child.kill()
            child.wait(5)
        if regions:
            wait_until(lambda: regions.stats()["read_held_bytes"]["gpu"] == 0)
        wait_until(lambda: service.pins.get(info["pin"]) is None)
        if after == "restart":
            assert (
                pair.memory.server.retire([item]).items[0].result == ItemResult.RETIRED
            )
        wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
        assert pair.memory.pools.bytes_in(PageState.QUARANTINED) == 0
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(5)
        child.stdin.close()
        child.stdout.close()
        if read is not None and not read.finished:
            agent.fail_stalled()
            assert agent.poll_nowait(read)
        agent.close()
        if staging is not None:
            staging.close()


def request_ending_run(pair, worker, code, request):
    """Read the operation result even if teardown closes the worker socket first."""
    ledger = pair.gpu.store.ledger
    with patch.object(ledger, "finish", wraps=ledger.finish) as finish:
        worker.conn.submit(code, worker.stamp(request))
        assert pair.gpu.wait_finished(5)
    finish.assert_called_once()
    _, _, response = finish.call_args.args
    return response


def unknown_commit(items):
    raise ReplyError("COMMIT result unknown")


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
@pytest.mark.parametrize("order", ["unknown", "eof_after_reply", "never_sent"])
def test_write_done_result_is_settled_once_on_every_backend(pair, monkeypatch, order):
    worker, _ = pair.raw()
    grant = worker.credit(PAGE)
    remote = pair.gpu.store.remote
    if order == "unknown":
        monkeypatch.setattr(pair.memory.store.metadata, "commit", unknown_commit)
    else:
        call = remote.call

        def eof_after_reply(code, request, **kwargs):
            answer = call(code, request, **kwargs)
            if code == RemoteMessageType.WRITE_DONE:
                remote.connection.close()
            return answer

        monkeypatch.setattr(remote, "call", eof_after_reply)
    request = worker.stamp(
        WriteDoneRequest(
            PLACEHOLDER_OP,
            [
                WriteDoneItem(
                    Key("ns", "kv"), grant.credits[0], 8, grant.write_agent.domain
                )
            ],
        )
    )
    with pause_call(monkeypatch, pair.gpu, "_teardown") as (ending, _, _):
        if order == "never_sent":
            remote.connection.close()
        first = worker.request(NodeMessageType.WRITE_DONE, request)
        replay = worker.request(NodeMessageType.WRITE_DONE, request)
        assert ending.wait(5)
        assert not worker.lost
    assert replay == first
    if order == "unknown":
        assert first.status == Status.UNKNOWN and not first.items
    elif order == "never_sent":
        # The lost memory node never saw it: refused, not unknown
        assert first.status == Status.REJECTED and not first.items
    else:
        assert first.status == Status.OK
        assert first.items[0].result == ItemResult.ADDED
    assert pair.gpu.wait_finished(5)


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_worker_ends_an_unknown_store_without_resending(pair, monkeypatch):
    writer = pair.client()
    monkeypatch.setattr(pair.memory.store.metadata, "commit", unknown_commit)
    with pause_call(monkeypatch, pair.gpu, "_teardown") as (ending, _, _):
        assert writer.batch_store(["kv"], [writer.alloc(PAGE)]) == [False]
        assert ending.wait(5)
    assert writer.stats["write_done_unknown"] == 1
    assert "store_timeout" not in writer.stats
    assert pair.gpu.wait_finished(5)


def test_reserve_reply_loss_cancels_by_sequence_and_keeps_the_gpu_run_closed(
    pair, monkeypatch
):
    worker, _ = pair.raw()
    connection = pair.gpu.store.remote.connection
    real = connection.call
    submit = connection.submit
    seen, sent = [], []

    def record(code, request, callback, *, deadline):
        sent.append((code, request))
        return submit(code, request, callback, deadline=deadline)

    def lose(code, request, timeout):
        response = real(code, request, timeout)
        if code == RemoteMessageType.RESERVE:
            seen.append(request.op.seq)
            raise TimeoutError("lost reply")
        return response

    monkeypatch.setattr(connection, "call", lose)
    monkeypatch.setattr(connection, "submit", record)
    result = request_ending_run(
        pair,
        worker,
        NodeMessageType.CREDIT,
        CreditRequest(PLACEHOLDER_OP, "session", PAGE),
    )
    assert result.status == Status.BUSY and result.credits == []
    assert seen
    assert any(
        code == RemoteMessageType.CANCEL and request.reserve_seq == seen[0]
        for code, request in sent
    )
    assert not pair.gpu.store._credits
    wait_until(lambda: pair.memory.pools.bytes_in(PageState.CREDITED) == 0)


def test_failed_fence_keeps_quarantine_until_memory_process_restart(pair, monkeypatch):
    worker, _ = pair.raw()
    credit = worker.credit(PAGE)
    domain = credit.write_agent.domain

    def failed(domain):
        raise RuntimeError("revocation unknown")

    monkeypatch.setattr(pair.memory.role.parts, "fence", failed)
    pair.gpu.store.workers._worker_exited(worker.incarnation)
    wait_until(lambda: pair.gpu.wait_finished(0))
    assert pair.memory.pools.bytes_in(PageState.QUARANTINED) == PAGE
    assert domain in pair.memory.role.parts._writers


@contextmanager
def pause_call(monkeypatch, obj, name, *, when=lambda *args, **kwargs: True):
    """Hold the first matching call before it enters the method."""
    entered, resume, finished = threading.Event(), threading.Event(), threading.Event()
    method = getattr(obj, name)

    def paused(*args, **kwargs):
        if entered.is_set() or not when(*args, **kwargs):
            return method(*args, **kwargs)
        entered.set()
        try:
            assert resume.wait(10)
            return method(*args, **kwargs)
        finally:
            finished.set()

    with monkeypatch.context() as patch:
        patch.setattr(obj, name, paused)
        try:
            yield entered, resume, finished
        finally:
            resume.set()


def test_late_peer_withdrawal_keeps_reattached_workers_reads(pair, monkeypatch):
    store(pair)
    reader = pair.client("reader", load_only=True)
    old = reader._storage
    rdma = reader._rdma

    def read():
        [value] = reader.batch_retrieve(["kv"])
        assert value is not None and bytes(value.view) == b"a" * PAGE
        reader.release_retrieved([value])

    with pause_call(
        monkeypatch, rdma, "notify_peers", when=lambda peers, *a, **kw: not peers
    ) as (entered, resume, finished):
        pair.gpu.store.remote.connection.close()
        assert entered.wait(3)
        assert pair.gpu.wait_finished(5)
        pair.gpu = pair.start_gpu()
        wait_until(lambda: reader.storage_connected and reader._storage is not old)
        wait_until(lambda: reader._server.session_node_epoch == pair.gpu.node_epoch)
        read()
        resume.set()
        assert finished.wait(3)
    rdma.refresh_peers()
    read()


@pytest.mark.parametrize("source", ["store", "free", "retrieve"])
def test_staging_mapping_lifetime_follows_exported_tensor(pair, source):
    import weakref

    torch = pytest.importorskip("torch")
    worker = pair.client()
    mapping = weakref.ref(worker._rdma.staging._mapping)
    handle = worker.alloc(PAGE)
    if source != "retrieve":
        tensor = torch.frombuffer(handle.buf, dtype=torch.uint8)
    if source == "free":
        worker.free(handle)
    else:
        assert worker.batch_store(["staged"], [handle]) == [True]
    if source == "retrieve":
        (lease,) = worker.batch_retrieve(["staged"])
        tensor = torch.frombuffer(lease.view, dtype=torch.uint8)
        worker.release_retrieved([lease])
    worker.close()
    assert mapping() is not None and not mapping().closed
    del tensor
    assert mapping() is None


@pytest.mark.parametrize("pair", ["one_worker_budget"], indirect=True)
@pytest.mark.parametrize("failure", ["nixl", "cuda", "exported_view"])
def test_uncertain_staging_teardown_keeps_admission(pair, monkeypatch, failure):
    torch = pytest.importorskip("torch") if failure == "cuda" else None
    worker = pair.client(load_only=True)
    staging = worker._rdma.staging
    if failure == "nixl":

        def refuse(registration):
            raise RuntimeError("registration still active")

        monkeypatch.setattr(worker._rdma.transport, "deregister", refuse)
    elif failure == "cuda":
        staging.cuda_registered = True
        monkeypatch.setattr(
            torch.cuda,
            "cudart",
            lambda: SimpleNamespace(cudaHostUnregister=lambda _: 1),
        )
        monkeypatch.setattr(
            "maru_handler.memory.mapper._clear_cuda_sticky_error", lambda: None
        )
    else:
        view = staging.view(0)
    worker.close()
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.client(load_only=True)
    if failure == "cuda":
        assert staging.cuda_registered
    elif failure == "exported_view":
        view.release()


@pytest.mark.parametrize("pair", ["one_worker_budget"], indirect=True)
@pytest.mark.parametrize("mode", ["load_only", "idle", "handoff"])
def test_clean_close_reuses_budget(pair, monkeypatch, mode):
    client = pair.client(load_only=mode == "load_only")
    if mode == "handoff":
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            pause_call(monkeypatch, client, "_queue_store") as (entered, resume, _),
        ):
            future = client.store_async(["unposted"], [client.alloc(PAGE)])
            assert entered.wait(3)
            closing = pool.submit(client.close)
            wait_until(lambda: client._sender_ended)
            resume.set()
            closing.result(5)
        assert future.result(3) == [False]
    else:
        client.close()
    successor = pair.client()
    assert successor.batch_exists(["unposted"]) == [False]
    assert successor.batch_store(["next"], [successor.alloc(PAGE)]) == [True]
    again = RawWorker(pair.config.socket, client.identity.incarnation)
    try:
        with pytest.raises(AttachRefusedError, match="incarnation"):
            again.attach(capabilities=[WORKER_RDMA_CAPABILITY], instance="instance")
    finally:
        again.close()


def test_same_staging_and_legacy_workers_have_distinct_admissions(pair, monkeypatch):
    available = 32 * PAGE
    monkeypatch.setattr(
        "maru_storage_service.gpu.remote_workers._available_memory",
        lambda **kwargs: available,
    )
    registry = pair.gpu.store.workers
    a, _ = pair.raw(staging_id="shared")
    available -= a.response.staging.size
    b, _ = pair.raw(staging_id="shared")
    legacy, _ = pair.raw()
    available -= legacy.response.staging.size
    other, _ = pair.raw()
    available -= other.response.staging.size
    last, _ = pair.raw()
    available -= last.response.staging.size
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.raw()
    rec = registry.get(a.incarnation)
    assert (
        registry.detach(rec, registry.endpoint(b.incarnation), True).status
        == Status.REJECTED
    )
    assert a.request(NodeMessageType.DETACH, DetachRequest(True)).status == Status.OK
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.raw()
    assert b.request(NodeMessageType.DETACH, DetachRequest(True)).status == Status.OK
    available += b.response.staging.size
    assert pair.raw()[0].credit(PAGE).credits
    assert all(worker.credit(PAGE).credits for worker in (legacy, other, last))


def test_lost_credit_reply_disables_same_run_without_replay(pair, monkeypatch):
    from maru_storage_service.gpu.local_server import Connection

    grants = []
    respond = Connection.post_response

    def lose_credit(conn, header, response, *args):
        if header.msg_type == NodeMessageType.CREDIT and response.credits:
            grants.append(response)
            if len(grants) == 1:
                conn.close()
                return False
        return respond(conn, header, response, *args)

    monkeypatch.setattr(Connection, "post_response", lose_credit)
    worker = pair.client()
    assert worker.batch_store(["lost"], [worker.alloc(PAGE)]) == [False]
    wait_until(lambda: not worker.storage_connected)
    assert len(grants) == 1 and not worker.credits.unused_bytes
    wait_until(
        lambda: grants[0].write_agent.domain in pair.memory.role.parts._closed_domains
    )
    assert not worker._rdma._peers and not worker._stopped.is_set()
    assert worker.batch_retrieve(["missing"]) == [None]
    with pytest.raises(StorageUnavailableError):
        worker.alloc(PAGE)


@pytest.mark.parametrize("restart", [False, True])
def test_disconnect_retains_source_pin_and_gpu_consumer(pair, restart):
    store(pair)
    reader = pair.client("reader", load_only=True)
    rdma = reader._rdma
    old = reader._storage
    old_server = reader._server
    consumer = reader.batch_retrieve(["kv"])[0]
    rdma.transport.stall()
    pending = reader.start_retrieve(["kv"])
    request = pending._chunks[0].remote[0]
    pin = request.outcome.pin_id
    pins = pair.catalog.server.ms_service.pins
    assert request.flight.pending is not None
    if restart:
        pair.gpu.stop()
        pair.gpu = pair.start_gpu()
        wait_until(lambda: reader.storage_connected and reader._storage is not old)
        assert reader.off is None and old_server.session_node_epoch != reader.node_epoch
    else:
        pair.gpu.store.workers.endpoint(reader.identity.incarnation).close()
        wait_until(lambda: not reader.storage_connected)
    assert pending.result() == [None]
    assert reader._server is old_server and pins.get(pin) is not None
    assert rdma.snapshot()["free_slots"] == rdma.slot_count - 2
    assert bytes(consumer.view) == b"a" * PAGE
    assert rdma.transport.finish_stalled() == 1
    rdma.transport.stall(False)
    wait_until(lambda: pins.get(pin) is None)
    wait_until(lambda: rdma.snapshot().get("free_slots") == rdma.slot_count - 1)
    reader.release_retrieved([consumer])
    wait_until(lambda: rdma.snapshot().get("free_slots") == rdma.slot_count)
    if restart:
        wait_until(lambda: old_server.session_node_epoch == pair.gpu.node_epoch)
        [hit] = reader.batch_retrieve(["kv"])
        assert bytes(hit.view) == b"a" * PAGE
        reader.release_retrieved([hit])
    else:
        assert reader.batch_retrieve(["kv"]) == [None]
        assert not reader.off


@pytest.mark.parametrize("old_first", [False, True])
@pytest.mark.parametrize("fence_first", [False, True])
def test_sibling_writes_mixed_domains(pair, monkeypatch, old_first, fence_first):
    service = pair.gpu.store
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    first, _ = pair.raw()
    d1 = first.credit(PAGE).write_agent.domain
    sibling = pair.client(legacy=True)
    old = sibling.alloc(PAGE)
    assert old.remote.agent.domain == d1
    sibling._on_notify(
        Notify(NotifyKind.CREDIT_RETURN, bytes=3 * PAGE), sibling._storage
    )
    wait_until(lambda: len(service._credits) == 2)
    with pause_call(monkeypatch, service, "_end_worker") as (entered, resume, finished):
        first.close()
        assert entered.wait(3)
        assert d1 not in service.workers.domains.values()
        if fence_first:
            resume.set()
            assert finished.wait(3)
        assert sibling._refill_once()
        new = sibling.alloc(PAGE)
        d2 = new.remote.agent.domain
        assert d2 != d1 and new.location in service._credits
        assert (old.location in service._credits) == (not fence_first)
        resume.set()
        assert finished.wait(3)
    service.workers._worker_exited(first.incarnation)
    assert d2 in service.workers.domains.values()
    assert d2 not in pair.memory.role.parts._closed_domains
    handles = [old, new] if old_first else [new, old]
    keys = ["old", "new"] if old_first else ["new", "old"]
    results = [key == "new" for key in keys]
    assert sibling.store_async(keys, handles).result(5) == results
    assert sibling.batch_exists(keys) == results
    assert old.location not in service._credits and new.location not in service._credits


@pytest.mark.parametrize("failure", ["response", "timeout"])
def test_unknown_credit_waits_for_fence_success(pair, monkeypatch, failure):
    first, _ = pair.raw()
    service = pair.gpu.store
    grant = first.credit(4 * PAGE)
    credit = grant.credits[0]
    domain = grant.write_agent.domain
    called = []
    connection = service.remote.connection
    call = connection.call

    def unconfirmed(code, request, timeout):
        if code == RemoteMessageType.FENCE_DOMAIN:
            called.append((request.domain, set(service._credits)))
            if failure == "timeout":
                raise TimeoutError
            from maru_common.remote_protocol import FenceDomainResponse, FenceResult

            return FenceDomainResponse(Status.OK, result=FenceResult.FAILURE)
        return call(code, request, timeout)

    monkeypatch.setattr(connection, "call", unconfirmed)
    req = WriteDoneRequest(
        PLACEHOLDER_OP,
        [
            WriteDoneItem(
                Key("ns", "unknown"), credit, PAGE, domain, TransferEnd.UNKNOWN
            )
        ],
    )
    result = request_ending_run(pair, first, NodeMessageType.WRITE_DONE, req)
    assert result.items[0].result == ItemResult.OK
    assert called == [(domain, set(grant.credits))]
    assert set(service._credits) == set(grant.credits)


@pytest.mark.parametrize(
    "code",
    [
        NodeMessageType.CREDIT,
        NodeMessageType.READ_JOIN,
        NodeMessageType.WRITE_DONE,
        NodeMessageType.ABORT,
    ],
)
def test_dispatched_request_cannot_recreate_terminal_worker(pair, monkeypatch, code):
    worker, agent = pair.raw()
    service = pair.gpu.store
    rec = service.workers.get(worker.incarnation)
    request = {
        NodeMessageType.CREDIT: CreditRequest(PLACEHOLDER_OP, "session", PAGE),
        NodeMessageType.READ_JOIN: ReadJoinRequest(
            worker.incarnation, agent.metadata()
        ),
        NodeMessageType.WRITE_DONE: WriteDoneRequest(PLACEHOLDER_OP, []),
        NodeMessageType.ABORT: AbortRequest(PLACEHOLDER_OP, []),
    }[code]
    if code != NodeMessageType.READ_JOIN:
        request = worker.stamp(request)
    method = {
        NodeMessageType.CREDIT: "request_credit",
        NodeMessageType.WRITE_DONE: "_write_done",
    }.get(code, code.name.lower())
    replies = []
    # Every answer on a remote worker connection is posted
    endpoint = rec.conn
    send = endpoint.post_response

    def record(header, response):
        replies.append(response)
        return send(header, response)

    monkeypatch.setattr(endpoint, "post_response", record)
    with pause_call(monkeypatch, service, method) as (entered, resume, finished):
        worker.conn.submit(code, request)
        assert entered.wait(3)
        service.workers._worker_exited(worker.incarnation)
        assert service.workers.get(worker.incarnation) is None
        assert service.ledger.origins() == 0
        resume.set()
        assert finished.wait(3)
        wait_until(lambda: replies)
    assert replies[0].status == Status.REJECTED
    assert not service.ledger.origins()
    service._control_tasks.submit(lambda: None).result(3)
    assert worker.incarnation not in service._agents
    assert worker.incarnation not in pair.memory.role.parts._agents


@pytest.mark.parametrize("pause_at", ["notify_peers", "_on_notify"])
def test_closed_snapshot_cannot_post_before_loss_callback(pair, monkeypatch, pause_at):
    store(pair)
    reader = pair.client("reader", load_only=True, reconnect_s=30)
    old = reader._storage
    rdma = reader._rdma
    endpoint = pair.gpu.store.workers.endpoint(reader.identity.incarnation)
    posts = []
    post_locked = rdma.transport.post_locked

    def record(op, *args):
        posts.append(op)
        return post_locked(op, *args)

    monkeypatch.setattr(rdma.transport, "post_locked", record)
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pause_call(monkeypatch, rdma, "post_reads") as (reserved, post, _),
        pause_call(
            monkeypatch, rdma if pause_at == "notify_peers" else old, pause_at
        ) as (notice, deliver, delivered),
        pause_call(monkeypatch, old, "_on_lost") as (closed, _, _),
    ):
        result = pool.submit(reader.batch_retrieve, ["kv"])
        assert reserved.wait(3)
        endpoint.post_notify(Peers([]))
        assert notice.wait(3)
        endpoint.close()
        assert closed.wait(3)
        assert old.closed and reader._storage is old
        deliver.set()
        assert delivered.wait(3)
        post.set()
        assert result.result(3) == [None]
        assert not posts


@pytest.mark.parametrize(
    ("pair", "released"),
    [("one_worker_budget", True), ("dram", False)],
    indirect=["pair"],
)
def test_terminal_detach_cannot_rebind_or_release_successor(
    pair, monkeypatch, released
):
    worker, _ = pair.raw(staging_id="first")
    service = pair.gpu.store
    rec = service.workers.get(worker.incarnation)
    conn = rec.conn
    old = worker.credit(PAGE)
    with pause_call(monkeypatch, service, "_end_worker") as (entered, resume, finished):
        assert (
            worker.request(NodeMessageType.DETACH, DetachRequest(released)).status
            == Status.OK
        )
        assert entered.wait(3)
        again = RawWorker(pair.config.socket, worker.incarnation)
        try:
            with pytest.raises(AttachRefusedError, match="incarnation"):
                again.attach(
                    capabilities=[WORKER_RDMA_CAPABILITY],
                    instance="instance",
                    staging_id="first",
                )
        finally:
            again.close()
        successor, _ = pair.raw(staging_id="next")
        new = successor.credit(PAGE)
        assert old.write_agent.domain != new.write_agent.domain
        assert old.credits[0] in service._credits
        assert service.workers.detach(rec, conn, True).status == Status.REJECTED
        service.workers.connection_lost(rec, conn)
        resume.set()
        assert finished.wait(3)
    assert (service.workers.get(worker.incarnation) is None) == released
    assert old.credits[0] not in service._credits
    assert new.credits[0] in service._credits
    assert successor.credit(PAGE).credits


@pytest.mark.parametrize("pair", ["one_worker_budget"], indirect=True)
def test_close_with_posted_read_keeps_catalog_pin_and_staging(pair):
    store(pair).close()
    reader = pair.client(load_only=True)
    rdma = reader._rdma
    rdma.transport.stall()
    pending = reader.start_retrieve(["kv"])
    request = pending._chunks[0].remote[0]
    rec = pair.gpu.store.workers.get(reader.identity.incarnation)
    reader.close()
    wait_until(lambda: rec.detached)
    assert pending.result() == [None]
    assert pair.catalog.server.ms_service.pins.get(request.outcome.pin_id) is not None
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.client(load_only=True)


@pytest.mark.parametrize("join_timeout", [False, True])
def test_writer_recovers_on_new_run_with_same_staging(pair, monkeypatch, join_timeout):
    writer = pair.client()
    old = writer.alloc(PAGE)
    first = pair.gpu.store.workers.get(writer.identity.incarnation)
    staging = writer._rdma.staging
    pair.gpu.stop()
    if join_timeout:
        from maru_handler.client.storage_conn import StorageConn

        request = StorageConn.request
        waiting = threading.Event()
        failed_epoch = None

        def timeout(conn, code, *args, **kwargs):
            nonlocal failed_epoch
            if code == NodeMessageType.READ_JOIN:
                failed_epoch = conn.attach_response.node_epoch
                raise TimeoutError
            if (
                code == NodeMessageType.DETACH
                and conn.attach_response.node_epoch == failed_epoch
            ):
                waiting.set()
            return request(conn, code, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(StorageConn, "request", timeout)
            failed = pair.start_gpu()
            assert waiting.wait(5)
            assert not writer.off and not writer.storage_connected
            assert writer.batch_retrieve(["missing"]) == [None]
            failed.stop()
    pair.gpu = pair.start_gpu()
    wait_until(lambda: writer.node_epoch == pair.gpu.node_epoch)
    second = pair.gpu.store.workers.get(writer.identity.incarnation)
    assert second.staging_key == first.staging_key and writer._rdma.staging is staging
    assert not writer.off and not writer._rdma.owns_credit(old.location)
    assert writer.batch_store(["old"], [old]) == [False]
    new = writer.alloc(PAGE)
    assert writer.batch_store(["new"], [new]) == [True]
    assert new.remote.agent.domain.node_epoch == pair.gpu.node_epoch
    assert writer.batch_exists(["old", "new"]) == [False, True]


def test_domain_withdrawal_wakes_rank_with_partial_grant_in_flight(pair, monkeypatch):
    sibling, _ = pair.raw()
    assert sibling.credit(PAGE).credits
    writer = pair.client(rdma_load_reserve=0)
    other = pair.client("contender")
    with pause_call(
        monkeypatch,
        pair.memory.role.parts,
        "writer",
        when=lambda domain, deadline=None: domain.instance == "contender" and deadline,
    ) as (preparing, _, _):
        contending = other.store_async(["other"], [other.alloc(PAGE)])
        assert preparing.wait(5)
        with pause_call(
            monkeypatch,
            GrantTurns,
            "finish",
            when=lambda turns, demand, issued, **kw: (
                demand.group == "instance"
                and issued == 4
                and kw.get("ready") is not None
            ),
        ) as (partial, _, _):
            keys = [f"partial-{i}" for i in range(8)]
            pending = writer.store_async(keys, [writer.alloc(PAGE) for _ in keys])
            assert partial.wait(5)
            assert (
                sibling.request(NodeMessageType.DETACH, DetachRequest(True)).status
                == Status.OK
            )
        assert pending.result(5) == [False] * len(keys)
    assert contending.result(5) == [True]
    assert writer.batch_store(["next"], [writer.alloc(PAGE)]) == [True]


@pytest.mark.parametrize("busy_replies", [1, 2])
def test_withdrawn_partial_grant_leaves_other_gpu_run_writable(
    pair, monkeypatch, busy_replies
):
    independent = pair.start_gpu(
        dataclasses.replace(
            pair.config, node_id="gpu-b", socket=pair.config.socket + ".b"
        )
    )
    other = pair.client("other", path=independent.config.socket)
    sibling, _ = pair.raw()
    grant = sibling.credit(PAGE)
    writer = pair.client()
    busy, cancelled = [], threading.Event()
    cancel = pair.memory.role.ops.cancel

    def cancel_wait(origin, req, done):
        if req.worker == writer.identity.incarnation and req.progress_seq:
            if len(busy) < busy_replies:
                busy.append(req.progress_seq)
                done(CancelResponse(Status.BUSY, error=OP_WINDOW_FULL))
                return
            cancel(origin, req, done)
            cancelled.set()
        else:
            cancel(origin, req, done)

    monkeypatch.setattr(pair.memory.role.ops, "cancel", cancel_wait)
    pair.memory.pools.budgets.credit_total_max_bytes = 2 * PAGE
    with pause_call(
        monkeypatch,
        pair.gpu.store,
        "_reserve_reply",
        when=lambda rec, req, got, *args: got.waiting and got.credits,
    ) as (partial, _, _):
        stored = writer.store_async(
            ["x", "y"], [writer.alloc(PAGE), writer.alloc(PAGE)]
        )
        assert partial.wait(5)
        req = sibling.stamp(
            WriteDoneRequest(
                PLACEHOLDER_OP,
                [
                    WriteDoneItem(
                        Key("ns", "unknown"),
                        grant.credits[0],
                        8,
                        end=TransferEnd.UNKNOWN,
                        domain=grant.write_agent.domain,
                    )
                ],
            )
        )
        assert (
            sibling.request(NodeMessageType.WRITE_DONE, req).items[0].result
            == ItemResult.OK
        )
    assert stored.result(5) == [False, False]
    if busy_replies == 1:
        assert cancelled.wait(5)
        assert sibling.credit(PAGE).credits
    else:
        # Never confirmed: the GPU run ends and the memory node's loss
        # cleanup ends the wait
        assert pair.gpu.wait_finished(5) and not cancelled.is_set()
    assert other.batch_store(["live"], [other.alloc(PAGE)]) == [True]


@pytest.mark.parametrize("return_credit", [False, True])
def test_reserve_finishing_after_exit_never_grants_or_fences_siblings_domain(
    pair, monkeypatch, return_credit
):
    service = pair.gpu.store
    sibling, _ = pair.raw()
    grant = sibling.credit(PAGE)
    if return_credit:
        returned = sibling.request(
            NodeMessageType.CREDIT_RETURN, CreditReturnRequest(grant.credits)
        )
        assert returned.items[0].result == ItemResult.OK
    worker, _ = pair.raw()
    with pause_call(
        monkeypatch,
        service.remote,
        "call",
        when=lambda code, *args, **kwargs: code == RemoteMessageType.RESERVE,
    ) as (entered, resume, _):
        req = worker.stamp(CreditRequest(PLACEHOLDER_OP, "session", PAGE))
        worker.conn.submit(NodeMessageType.CREDIT, req)
        assert entered.wait(3)
        rec = service.workers.get(worker.incarnation)
        assert not rec.issued
        service.workers._worker_exited(worker.incarnation)
        resume.set()
    wait_until(lambda: worker.incarnation not in service._agents)
    assert set(service._credits) == (set() if return_credit else set(grant.credits))
    assert service.workers.domains["instance"] == grant.write_agent.domain
    assert grant.write_agent.domain not in pair.memory.role.parts._closed_domains
    assert sibling.credit(PAGE).credits


def test_disconnect_waits_for_the_batch_post(pair, monkeypatch):
    writer = store(pair)
    assert writer.batch_store(["second"], [writer.alloc(PAGE)]) == [True]
    reader = pair.client(load_only=True, reconnect_s=30)
    old, rdma = reader._storage, reader._rdma
    endpoint = pair.gpu.store.workers.endpoint(reader.identity.incarnation)
    second = pair.catalog.server.ms_service.catalog.locations(Key("ns", "second"))[
        0
    ].location
    posts = []
    post = rdma.transport.post_locked

    def record(op, peer, pairs):
        posts.append((op, len(pairs)))
        return post(op, peer, pairs)

    monkeypatch.setattr(rdma.transport, "post_locked", record)
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pause_call(
            monkeypatch, rdma, "_valid", when=lambda f: f.location == second
        ) as (checking, resume, _),
        pause_call(monkeypatch, rdma, "connection_lost") as (loss, revoke, revoked),
    ):
        pending = pool.submit(reader.start_retrieve, ["kv", "second"])
        assert checking.wait(3)
        endpoint.close()
        assert loss.wait(3)
        revoke.set()
        assert old.closed and reader._storage is old
        assert not revoked.is_set()
        resume.set()
        requests = pending.result(3)
        assert revoked.wait(3)
    assert posts == [("READ", 2)]
    assert requests.result() == [None, None]


def test_disconnect_waits_for_the_hit_handoff(pair, monkeypatch):
    store(pair)
    reader = pair.client(load_only=True, reconnect_s=30)
    old, rdma = reader._storage, reader._rdma
    endpoint = pair.gpu.store.workers.endpoint(reader.identity.incarnation)
    pending = reader.start_retrieve(["kv", "kv"])
    first, second = pending._chunks[0].remote.values()
    assert first.ready.wait(3) and second.ready.wait(3)
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pause_call(monkeypatch, rdma.staging, "view") as (handoff, resume, _),
        pause_call(monkeypatch, rdma, "connection_lost") as (loss, revoke, revoked),
    ):
        result = pool.submit(first.result)
        assert handoff.wait(3)
        endpoint.close()
        assert loss.wait(3)
        revoke.set()
        assert old.closed and reader._storage is old
        assert not revoked.is_set()
        resume.set()
        hit = result.result(3)
        assert revoked.wait(3)
    assert second.result() is None
    assert hit in first.flight.consumers and bytes(hit.view) == b"a" * PAGE
    reader.release_retrieved([hit])
    wait_until(lambda: rdma.capacity() == rdma.slot_count)


def test_disconnect_before_batch_post_discards_the_snapshot(pair, monkeypatch):
    store(pair)
    reader = pair.client(load_only=True, reconnect_s=30)
    rdma = reader._rdma
    endpoint = pair.gpu.store.workers.endpoint(reader.identity.incarnation)
    posts = []
    monkeypatch.setattr(rdma.transport, "post_locked", lambda *args: posts.append(args))
    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pause_call(monkeypatch, rdma, "post_reads") as (reserved, resume, _),
    ):
        result = pool.submit(reader.batch_retrieve, ["kv"])
        assert reserved.wait(3)
        endpoint.close()
        wait_until(lambda: reader._storage is None)
        resume.set()
        assert result.result(3) == [None]
    assert not posts


@pytest.mark.parametrize("end", ["refused", "close", "timeout"])
def test_empty_reserve_leaves_writer_capacity_for_the_next_instance(
    pair, monkeypatch, end
):
    pools = pair.memory.pools
    held = pools.credit("other-gpu", 8 * PAGE)
    assert held and pools.credit_room("empty") == 0
    parts = pair.memory.role.parts
    monkeypatch.setattr(parts, "domains_max", 1)
    if end != "refused":
        attach = MaruClient._attach_request

        def legacy_attach(client):
            req = attach(client)
            req.capabilities.remove(GRANT_PROGRESS_CAPABILITY)
            return req

        monkeypatch.setattr(MaruClient, "_attach_request", legacy_attach)
    first = pair.client("empty")
    clock = WorkerClock(monkeypatch)
    waiting = first.store_async(["waiting"], [first.alloc(PAGE)])
    if end == "refused":
        assert waiting.result(3) == [False]
        assert first.stats["store_skipped_grant_node_cap"]
    else:
        wait_until(lambda: first.stats["store_grant_space_limited"])
    assert not parts._writers
    if end == "timeout":
        clock.advance(first.config.store_timeout_s + 1)
        assert waiting.result(3) == [False]
        assert first.stats["store_skipped_grant_timeout"]
    first.close()
    assert waiting.result(3) == [False]
    pair.gpu.store._control_tasks.submit(lambda: None).result(3)
    for credit in held:
        assert pools.abort("other-gpu", credit)[0]
    later = pair.client("next")
    assert later.batch_store(["next"], [later.alloc(PAGE)]) == [True]


def test_refill_after_the_only_writer_slot_is_released(pair, monkeypatch):
    parts = pair.memory.role.parts
    parts.domains_max = 1
    first = pair.client("a")
    assert first.batch_store(["first"], [first.alloc(PAGE)]) == [True]
    second = pair.client("b")
    assert second.batch_store(["refused"], [second.alloc(PAGE)]) == [False]
    domain = pair.gpu.store.workers.domains["b"]
    assert domain not in parts._closed_domains
    first.close()
    wait_until(lambda: not parts._writers)
    assert second.batch_store(["b"], [second.alloc(PAGE)]) == [True]


def test_refill_after_the_first_writer_registration_fails(pair, monkeypatch):
    parts = pair.memory.role.parts
    parts.domains_max = 1
    register = parts.writer

    def fail(domain, deadline):
        register(domain, deadline)
        raise RuntimeError("writer metadata unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(parts, "writer", fail)
        worker = pair.client()
        assert worker.batch_store(["refused"], [worker.alloc(PAGE)]) == [False]
    (closed,) = parts._closed_domains
    assert not parts._writers
    handle = worker.alloc(PAGE)
    assert worker.batch_store(["after"], [handle]) == [True]
    assert handle.remote.agent.domain != closed


@pytest.mark.parametrize("fence_fails", [False, True])
def test_registration_failure_on_an_issued_domain(pair, monkeypatch, fence_fails):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    worker = pair.client(legacy=True)
    old = worker.alloc(PAGE)
    domain = old.remote.agent.domain
    service = pair.gpu.store
    worker._on_notify(Notify(NotifyKind.CREDIT_RETURN, bytes=3 * PAGE), worker._storage)
    wait_until(lambda: set(service._credits) == {old.location})
    sibling, _ = pair.raw()
    parts = pair.memory.role.parts
    reserves = dict(service._reserves)

    def fail(requested):
        assert requested == domain
        raise RuntimeError("registration error")

    with monkeypatch.context() as patch:
        patch.setattr(parts, "writer", fail)
        if fence_fails:
            patch.setattr(parts, "fence", fail)
        assert sibling.credit(PAGE).status == Status.REJECTED
    if fence_fails:
        assert service.workers.domains[domain.instance] == domain
        assert old.location in service._credits and service._reserves == reserves
        assert pair.memory.pools.bytes_in(PageState.QUARANTINED) == 2 * PAGE
        worker.free(old)
    else:
        assert not service._credits and not service._reserves
        assert worker._refill_once()
        new = worker.alloc(PAGE)
        assert new.remote.agent.domain != domain
        assert worker.batch_store(["old", "new"], [old, new]) == [False, True]
        assert worker.batch_exists(["old", "new"]) == [False, True]


def test_restarted_readers_share_one_pidfd_with_their_orphan_pins(pair, monkeypatch):
    store(pair)
    readers = [pair.client(load_only=True) for _ in range(2)]
    requests = []
    for reader in readers:
        reader._rdma.transport.stall()
        pending = reader.start_retrieve(["kv"])
        request = pending._chunks[0].remote[0]
        assert request.flight.pending is not None
        requests.append(request)
    pins = pair.catalog.server.ms_service.pins
    pair.gpu.stop()
    opened = []
    pidfd_open = os.pidfd_open

    def record(pid):
        fd = pidfd_open(pid)
        if pid == os.getpid():
            opened.append(fd)
        return fd

    monkeypatch.setattr(os, "pidfd_open", record)
    pair.gpu = pair.start_gpu()
    wait_until(lambda: all(r.node_epoch == pair.gpu.node_epoch for r in readers))
    orphans = pair.gpu.role.orphans
    for reader, request in zip(readers, requests, strict=True):
        assert reader.identity.incarnation in orphans.pending
        assert pins.get(request.outcome.pin_id) is not None
        assert request.result() is None
        assert pins.get(request.outcome.pin_id) is not None
        assert reader._rdma.transport.finish_stalled() == 1
        wait_until(lambda pin=request.outcome.pin_id: pins.get(pin) is None)
    assert len(opened) == 1


def test_rejected_second_read_join_preserves_the_registered_agent(pair):
    worker, agent = pair.raw()
    service = pair.gpu.store
    name = worker.incarnation
    parts = pair.memory.role.parts
    answer = worker.request(
        NodeMessageType.READ_JOIN, ReadJoinRequest(name, b"changed")
    )
    assert answer.status == Status.REJECTED
    assert parts._agents[name][1] == agent.metadata()
    assert service._agents[name] == name
    worker.close()
    wait_until(lambda: service.workers.endpoint(name) is None)
    service._control_tasks.submit(lambda: None).result(3)
    assert name not in service._agents and name not in parts._agents


@pytest.mark.parametrize("fence_fails", [True, False])
def test_mixed_write_done_keeps_rejected_credit_until_fenced(
    pair, monkeypatch, fence_fails
):
    service = pair.gpu.store
    worker, _ = pair.raw()
    grant = worker.credit(4 * PAGE)
    domain = grant.write_agent.domain
    parts = pair.memory.role.parts
    fence = parts.fence
    calls = []

    def revoke(target):
        calls.append(target)
        if len(calls) == 1 or fence_fails:
            raise RuntimeError("registration still active")
        fence(target)

    monkeypatch.setattr(parts, "fence", revoke)
    before = []
    call = service.remote.call

    def observe(code, req, **kwargs):
        if code == RemoteMessageType.FENCE_DOMAIN:
            before.append(
                (
                    set(service._credits),
                    pair.memory.pools.bytes_in(PageState.QUARANTINED),
                )
            )
        return call(code, req, **kwargs)

    monkeypatch.setattr(service.remote, "call", observe)
    items = [
        WriteDoneItem(
            Key("ns", "unknown"), grant.credits[0], PAGE, domain, TransferEnd.UNKNOWN
        ),
        WriteDoneItem(
            Key("ns", "invalid"), grant.credits[1], 0, domain, TransferEnd.DONE
        ),
    ]
    expected = [ItemResult.OK, ItemResult.REJECTED]
    retained = set(grant.credits)
    if not fence_fails:
        items.append(
            WriteDoneItem(
                Key("ns", "known"), grant.credits[2], PAGE, domain, TransferEnd.DONE
            )
        )
        expected.append(ItemResult.ADDED)
        retained.remove(grant.credits[2])
    request = WriteDoneRequest(PLACEHOLDER_OP, items)
    if fence_fails:
        result = request_ending_run(pair, worker, NodeMessageType.WRITE_DONE, request)
    else:
        result = worker.request(NodeMessageType.WRITE_DONE, worker.stamp(request))
    assert [outcome.result for outcome in result.items] == expected
    assert before == [(retained, len(retained) * PAGE)]
    assert set(service._credits) == (retained if fence_fails else set())
    assert pair.memory.pools.bytes_in(PageState.QUARANTINED) == (
        len(retained) * PAGE if fence_fails else 0
    )


def test_exit_before_first_grant_releases_writer_capacity(pair, monkeypatch):
    service = pair.gpu.store
    parts = pair.memory.role.parts
    monkeypatch.setattr(parts, "domains_max", 1)
    reserved, resume = threading.Event(), threading.Event()
    call = service.remote.call

    def hold_reply(code, request, **kwargs):
        answer = call(code, request, **kwargs)
        if (
            code == RemoteMessageType.RESERVE
            and answer.credits
            and not reserved.is_set()
        ):
            assert len(answer.credits) == 4
            reserved.set()
            assert resume.wait(10)
        return answer

    monkeypatch.setattr(service.remote, "call", hold_reply)
    script = """
import json, sys
from types import SimpleNamespace
from maru_common.config import MaruConfig
from maru_handler.client import worker_rdma
from maru_handler.client.maru_client import MaruClient

def transport(config, name):
    print(json.dumps([name, client.identity.incarnation]), flush=True)
    metadata = bytes.fromhex(input())
    return SimpleNamespace(
        register=lambda *args: None, metadata=lambda: metadata,
        add_peer=lambda metadata, *, peer: peer,
    )

worker_rdma._transport = transport
config = MaruConfig(
    maru_node=sys.argv[1], instance_id="child", engine_id="child",
    cache_namespace="ns", chunk_size_bytes=int(sys.argv[2]), pin_pools=False,
    auto_connect=False,
)
client = MaruClient(config, rpc_timeout_s=10)
client.connect()
client.batch_store(["child"] * 4, [client.alloc(int(sys.argv[2])) for _ in range(4)])
"""
    with subprocess.Popen(
        [sys.executable, "-c", script, pair.config.socket, str(PAGE)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as child:
        try:
            assert select.select([child.stdout], [], [], 10)[0]
            name, incarnation = json.loads(child.stdout.readline())
            # The fake NIC resolves metadata within one process.
            agent = FakeTransport(name)
            try:
                child.stdin.write(agent.metadata().hex() + "\n")
                child.stdin.flush()
                assert reserved.wait(5)
                (domain,) = parts._writers
                rec = service.workers.get(incarnation)
                child.kill()
                child.wait(5)
                wait_until(lambda: rec.exited)
                resume.set()
                wait_until(lambda: incarnation not in service._agents)
            finally:
                agent.close()
        finally:
            resume.set()
            if child.poll() is None:
                child.kill()
    wait_until(lambda: domain in parts._closed_domains)
    assert not service._credits
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0
    assert domain in parts._closed_domains and not parts._writers
    later = pair.client("next")
    assert later.batch_store(["next"], [later.alloc(PAGE)]) == [True]


def stage_with_contended_lock(pair, raw, req, monkeypatch, where):
    contended = threading.Event()
    control = pair.gpu.manager.remote
    pools = pair.memory.pools
    lock = control.connection._send_lock if where == "relay_lock" else pools.io_lock
    caller = pair.gpu.manager.workers.endpoint(raw.incarnation)._reader

    class ObservedLock:
        def acquire(self, blocking=True, timeout=-1):
            if lock.acquire(False):
                return True
            if where == "io_lock" or threading.current_thread() is caller:
                contended.set()
            return blocking and lock.acquire(timeout=timeout)

        __enter__ = acquire
        release = lock.release

        def __exit__(self, *exc):
            lock.release()

    with monkeypatch.context() as patch:
        observed = ObservedLock()
        if where == "relay_lock":
            patch.setattr(control.connection, "_send_lock", observed)
        else:
            patch.setattr(type(pools), "io_lock", property(lambda _: observed))
        with lock:
            pending = raw.conn.submit(NodeMessageType.REMOTE_STAGE, req)
            assert contended.wait(2)
        return pending.result(2)


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
@pytest.mark.parametrize("case", ["held", "next_load", "relay_lock", "io_lock"])
def test_stage_relay_accepts_reads_while_credit_is_blocked(pair, monkeypatch, case):
    from maru_common.node_protocol import RemoteStageRequest
    from maru_common.remote_protocol import StageEnd, StageItem, Unstaged, UnstageEnd

    store(pair)
    raw, _ = pair.raw()
    stage = raw.response.peers[0].stage
    key = Key("ns", "kv")
    location = pair.catalog.server.ms_service.catalog.locations(key)[0].location
    req = RemoteStageRequest(
        1, [StageItem(key, location)], stage.ssd_registration, 5000
    )
    with pause_call(monkeypatch, pair.memory.role.ops, "reserve") as (entered, _, _):
        credit = raw.conn.submit(
            NodeMessageType.CREDIT, raw.stamp(CreditRequest(PLACEHOLDER_OP, "s", PAGE))
        )
        assert entered.wait(2)
        if case in ("relay_lock", "io_lock"):
            ready = stage_with_contended_lock(pair, raw, req, monkeypatch, case)
        else:
            ready = raw.request(NodeMessageType.REMOTE_STAGE, req, 2)
        assert ready.known and ready.items[0].end == StageEnd.READY
        if case == "next_load":
            control = pair.gpu.manager.remote
            lease = ready.items[0]
            evidence = Unstaged(
                raw.response.peers[0].node_epoch,
                lease.lease,
                lease.offset,
                UnstageEnd.DONE,
            )
            with pause_call(
                monkeypatch,
                control.connection,
                "try_submit",
                when=lambda code, *args, **kw: code == RemoteMessageType.UNSTAGE,
            ) as (sending, resume, _):
                unstaged = raw.conn.submit(
                    NodeMessageType.UNSTAGE, UnstageRequest([evidence])
                )
                assert sending.wait(2)
                # The next STAGE carries the return the relay still queues
                reply = raw.request(
                    NodeMessageType.REMOTE_STAGE, dataclasses.replace(req, seq=2), 2
                )
                assert (
                    reply.status == Status.OK and reply.items[0].end == StageEnd.READY
                )
                assert not unstaged.done()
                resume.set()
                assert unstaged.result(3).status == Status.OK
        elif case == "held":
            busy = raw.request(
                NodeMessageType.REMOTE_STAGE, dataclasses.replace(req, seq=2), 2
            )
            assert busy.known and busy.status == Status.BUSY
            assert busy.items[0].end == StageEnd.CANCELLED
    assert credit.result(3).status == Status.OK


@pytest.mark.parametrize("pair", ["dram", "stage_support_memory"], indirect=True)
@pytest.mark.parametrize("legacy", [False, True])
def test_direct_rows_pick_the_read_path_whatever_stage_support_says(pair, legacy):
    from maru_common.storage_types import SSD_REMOTE_CAPABILITY

    writer = pair.client(legacy=legacy)
    assert SSD_REMOTE_CAPABILITY in writer.attach_info.capabilities
    assert not writer.attach_info.remote_stage
    check_remote_round_trip(pair, writer)


def background_config():
    config = MaruConfig(
        maru_node=None,
        engine_id="background",
        cache_namespace="ns",
        instance_id="instance",
        chunk_size_bytes=PAGE,
        pin_pools=False,
        auto_connect=False,
    )
    return config


def test_background_attach_retries_after_the_memory_link_ends_at_read_join(
    pair, monkeypatch
):
    config = dataclasses.replace(background_config(), maru_node=pair.config.socket)
    worker = MaruClient(config, rpc_timeout_s=1, reconnect_s=0.02)
    setup = worker._install_attach
    failures = []

    def memory_link_ends(conn, *args):
        if not failures:
            # After the ATTACH answer, before READ_JOIN reaches the memory node
            pair.gpu.store.remote.connection.close()
        try:
            return setup(conn, *args)
        except Exception as e:
            failures.append(e)
            raise

    monkeypatch.setattr(worker, "_install_attach", memory_link_ends)
    try:
        with pause_call(monkeypatch, pair.gpu, "_teardown") as (ending, resume, _):
            worker.connect_background()
            wait_until(lambda: failures)
            assert ending.wait(5)
            resume.set()
        assert pair.gpu.wait_finished(5)
        pair.gpu = pair.start_gpu()
        wait_until(lambda: worker.connected)
        assert worker.refused is None
    finally:
        worker.close()


def test_a_local_staging_failure_stops_the_background_attach(pair, monkeypatch):
    class NoStaging(FakeTransport):
        def register(self, address, size, name):
            raise OSError("the NIC refused the staging region")

    monkeypatch.setattr(
        "maru_handler.client.worker_rdma._transport",
        lambda config, name: NoStaging(name),
    )
    config = dataclasses.replace(background_config(), maru_node=pair.config.socket)
    worker = MaruClient(config, rpc_timeout_s=1, reconnect_s=0.02)
    try:
        worker.connect_background()
        wait_until(lambda: worker.refused is not None)
        assert worker.refused.permanent and not worker.connected
    finally:
        worker.close()


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
@pytest.mark.parametrize(
    "failure", ["busy", "lost_after_attach", "eof_after_read_join"]
)
def test_background_attach_retries_a_refusal_for_now(pair, monkeypatch, failure):
    config = MaruConfig(
        maru_node=pair.config.socket,
        engine_id="background",
        cache_namespace="ns",
        instance_id="instance",
        chunk_size_bytes=PAGE,
        pin_pools=False,
        auto_connect=False,
    )
    worker = MaruClient(config, rpc_timeout_s=1, reconnect_s=0.02)
    refused = []
    if failure == "busy":
        install = worker._install_connection

        def busy_once(**kwargs):
            if not refused:
                refused.append(True)
                raise AttachRefusedError("ATTACH refused: BUSY", permanent=False)
            return install(**kwargs)

        monkeypatch.setattr(worker, "_install_connection", busy_once)
    else:
        setup = worker._install_attach

        def lost_once(conn, *args):
            if not refused:
                refused.append(True)
                if failure == "lost_after_attach":
                    # The connection ends between the ATTACH answer and READ_JOIN
                    conn.close()
                else:
                    request = conn.request

                    def joined_then_eof(code, req, timeout=None):
                        reply = request(code, req, timeout)
                        if code == NodeMessageType.READ_JOIN:
                            conn.close()  # READ_JOIN OK, then EOF before install
                        return reply

                    conn.request = joined_then_eof
            return setup(conn, *args)

        monkeypatch.setattr(worker, "_install_attach", lost_once)
    try:
        worker.connect_background()
        if failure != "busy":
            # Its incarnation stays with that run: the next run takes it
            wait_until(lambda: refused)
            pair.gpu.stop()
            pair.gpu = pair.start_gpu()
        wait_until(lambda: worker.connected)
        assert refused and worker.refused is None
    finally:
        worker.close()


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
@pytest.mark.parametrize("fault", ["unmatched_response", "outbox_full"])
def test_remote_worker_stream_breaks_the_same_way_on_every_backend(
    pair, monkeypatch, fault
):
    from maru_common.protocol import MessageHeader

    raw, _ = pair.raw()
    endpoint = pair.gpu.manager.workers.endpoint(raw.incarnation)
    if fault == "unmatched_response":
        endpoint.post_response(
            MessageHeader(msg_type=NodeMessageType.CREDIT_RETURN, sequence=1 << 30),
            CreditReturnResponse(Status.OK),
        )
    else:
        monkeypatch.setattr(
            "maru_storage_service.gpu.local_server.OUTBOX_MAX_FRAMES", 0
        )
        with pytest.raises(StorageUnavailableError):
            raw.request(NodeMessageType.CREDIT_RETURN, CreditReturnRequest([]), 3)
    wait_until(lambda: raw.lost and endpoint.closed)


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
@pytest.mark.parametrize(
    "case", ["worker_lost", "outbox_full", "relay_full", "link_lost"]
)
def test_leases_of_a_stage_answer_that_never_went_out_are_returned(
    pair, monkeypatch, case
):
    from maru_common import remote_protocol as wire
    from maru_common.node_protocol import RemoteStageRequest
    from maru_storage_service.drivers import ssd_extents

    store(pair)
    raw, _ = pair.raw()
    key = Key("ns", "kv")
    loc = pair.catalog.server.ms_service.catalog.locations(key)[0].location
    peer = raw.response.peers[0]
    request = RemoteStageRequest(
        1, [wire.StageItem(key, loc)], peer.stage.ssd_registration, 5000
    )
    old, regions = pair.gpu, pair.memory.staging_regions
    endpoint = old.manager.workers.endpoint(raw.incarnation)
    server = pair.memory.role.parts.server
    dispatch, lost = server._dispatch, threading.Event()

    def lossy(conn, decoded):
        code = decoded.header.msg_type
        if code == RemoteMessageType.UNSTAGE and case == "link_lost":
            if not lost.is_set():
                lost.set()
                return  # lost with the link, closed below
        dispatch(conn, decoded)

    monkeypatch.setattr(server, "_dispatch", lossy)
    if case == "relay_full":
        monkeypatch.setattr("maru_storage_service.gpu.remote_stage.RELAY_MAX_FRAMES", 0)
    with pause_call(monkeypatch, ssd_extents, "transfer") as (entered, _, _):
        pending = raw.conn.submit(NodeMessageType.REMOTE_STAGE, request)
        assert entered.wait(2)
        if case == "outbox_full":
            monkeypatch.setattr(
                "maru_storage_service.gpu.local_server.OUTBOX_MAX_FRAMES", 0
            )
        else:
            raw.close()
            wait_until(lambda: endpoint.closed)
    with pytest.raises(StorageUnavailableError):
        pending.result(3)
    if case == "link_lost":
        assert lost.wait(3)
        assert regions.stats()["read_held_bytes"]["gpu"] == PAGE
        old.store.remote.connection.close()
        assert old.wait_finished(5)
        pair.gpu = pair.start_gpu()
    wait_until(lambda: not regions.stats()["read_held_bytes"]["gpu"])


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
@pytest.mark.parametrize("ended", ["memory_link", "gpu_service"])
def test_a_worker_returns_a_stage_whose_answer_was_lost(pair, monkeypatch, ended):
    from maru_common.node_protocol import RemoteStageResponse
    from maru_common.remote_protocol import StageResponse
    from maru_storage_service import remote_server
    from maru_storage_service.gpu import local_server

    writer = store(pair)
    old, regions = pair.gpu, pair.memory.staging_regions
    if ended == "memory_link":
        owner, answer = remote_server._Connection, StageResponse
    else:
        owner, answer = local_server.Connection, RemoteStageResponse
    post, held = owner.post_response, []

    def lossy(conn, header, response, *args, **kwargs):
        if not held and isinstance(response, answer):
            held.append(regions.stats()["read_held_bytes"]["gpu"])
            # Written to the socket, never read by the other end
            threading.Thread(target=end).start()
            return
        post(conn, header, response, *args, **kwargs)

    def end():
        if ended == "memory_link":
            old.store.remote.connection.close()
        else:
            old.store.end_run("GPU service killed")

    monkeypatch.setattr(owner, "post_response", lossy)
    assert read_value(writer, "kv", offthread=True) is None
    assert held == [PAGE]
    assert old.wait_finished(5)
    assert regions.stats()["read_held_bytes"]["gpu"] == PAGE
    pair.lease_releases.clear()  # a new GPU process knows of no lease
    pair.gpu = pair.start_gpu()
    wait_until(lambda: not regions.stats()["read_held_bytes"]["gpu"])
    wait_until(lambda: read_value(writer, "kv", offthread=True) == b"a" * PAGE)


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
@pytest.mark.parametrize("lost_at", ["queued", "sent"])
def test_unstage_lost_with_the_link_is_sent_again(pair, monkeypatch, lost_at):
    writer = store(pair)
    regions = pair.memory.staging_regions
    server = pair.memory.role.parts.server
    dispatch, lost = server._dispatch, []

    def lossy(conn, decoded):
        code = decoded.header.msg_type
        if code == RemoteMessageType.UNSTAGE and lost_at == "sent" and not lost:
            lost.append(decoded)
            return  # lost with the link, closed below
        dispatch(conn, decoded)

    monkeypatch.setattr(server, "_dispatch", lossy)
    old = pair.gpu
    link = old.store.remote.connection
    with pause_call(
        monkeypatch,
        link,
        "try_submit",
        when=lambda code, *args, **kw: (
            lost_at == "queued" and code == RemoteMessageType.UNSTAGE
        ),
    ) as (queued, resume, _):
        wait_until(lambda: read_value(writer, "kv", offthread=True) == b"a" * PAGE)
        if lost_at == "queued":
            assert queued.wait(2)
        else:
            wait_until(lambda: lost)
        wait_until(lambda: regions.stats()["read_held_bytes"].get("gpu") == PAGE)
        link.close()
        resume.set()
    assert old.wait_finished(5)
    pair.gpu = pair.start_gpu()
    # The worker keeps the return until the memory node takes it
    wait_until(lambda: not regions.stats()["read_held_bytes"].get("gpu"))
    wait_until(lambda: read_value(writer, "kv", offthread=True) == b"a" * PAGE)
