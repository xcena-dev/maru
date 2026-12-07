# SPDX-License-Identifier: Apache-2.0
"""Worker staging through GPU control, memory COMMIT and Catalog pins."""

import dataclasses
import errno
import json
import mmap
import os
import select
import socket
import subprocess
import sys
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
    DetachRequest,
    NodeMessageType,
    Notify,
    Peers,
    ReadJoinRequest,
    WriteDoneItem,
    WriteDoneRequest,
)
from maru_common.protocol import NodeHeartbeatRequest
from maru_common.remote_protocol import RemoteMessageType, TransferEnd
from maru_common.storage_types import (
    WORKER_RDMA_CAPABILITY,
    ItemResult,
    Key,
    KeyLocation,
    NotifyKind,
    Status,
    StorageUnavailableError,
)
from maru_handler import MaruHandler
from maru_handler.client import AttachRefusedError
from maru_handler.client.maru_client import MaruClient
from maru_remote.auth import write_key
from maru_storage_service.cli import config_to_dict
from maru_storage_service.config import RemoteServerConfig, parse_node_config
from maru_storage_service.pool_manager import PageState
from maru_storage_service.ports import ServerStopped
from maru_storage_service.service import Node, StorageService
from tests.unit.ms_node_helpers import (
    PAGE,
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
    catalog = MetadataServer()
    key = f"{directory}/maru.key"
    write_key(key)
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
            budgets={"credit_total_max_bytes": 32 * PAGE} if store_batches else None,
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
    if profile == "local_cxl":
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
    memory = StorageService(
        memory_config,
        make_transport=lambda name, device: FakeTransport(name),
        rpc_timeout_s=0.3,
        evict_interval_s=100,
        **options,
    )
    memory.start()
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
                    "staging_size": (32 if store_batches else 8) * PAGE,
                    **(
                        {}
                        if profile == "default_staging_budget"
                        else {"staging_max_bytes": 32 * PAGE}
                    ),
                    "quarantine_max": 2 * PAGE,
                    "timeout_s": 0.5,
                    **(
                        {"writer_setup_timeout_s": 4}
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

    def start_gpu(config=gpu_config):
        node = StorageService(
            config, rpc_timeout_s=0.3, gpu_drain_grace_s=0.01, evict_interval_s=100
        )
        nodes.append(node)
        node.start()
        return node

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
        **kwargs,
    ):
        config = MaruConfig(
            maru_node=path,
            engine_id=engine_id or f"engine-{len(clients)}",
            cache_namespace="ns",
            instance_id=instance,
            chunk_size_bytes=PAGE,
            pin_pools=False,
            auto_connect=False,
            **kwargs,
        )
        worker = MaruClient(config, rpc_timeout_s=1, reconnect_s=reconnect_s)
        clients.append(worker)
        assert worker.connect()
        return worker

    def raw(**overrides):
        worker = RawWorker(gpu_config.socket)
        clients.append(worker)
        caps = [WORKER_RDMA_CAPABILITY]
        if profile == "ssd":
            from maru_common.storage_types import SSD_REMOTE_CAPABILITY

            caps.append(SSD_REMOTE_CAPABILITY)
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
        catalog=catalog,
        client=client,
        raw=raw,
        nodes=nodes,
        start_gpu=start_gpu,
        config=gpu_config,
    )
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
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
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


def check_remote_round_trip(pair, writer):
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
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
    "mismatch, reason",
    [
        ("key", "key proof failed"),
        ("version", "version"),
        ("relaxed_order", "relaxed ordering"),
    ],
)
def test_remote_open_rejects_incompatible_peers(pair, monkeypatch, mismatch, reason):
    from maru_remote.checked import UncheckedTransportError
    from maru_storage_service.gpu import remote

    pair.gpu.stop()
    if mismatch == "key":
        monkeypatch.setattr(remote, "load_key", lambda path: b"wrong key")
    elif mismatch == "relaxed_order":
        monkeypatch.setenv("UCX_IB_PCI_RELAXED_ORDERING", "yes")
    else:
        monkeypatch.setattr(
            remote, "REMOTE_WIRE_VERSION", remote.REMOTE_WIRE_VERSION + 1
        )
    with pytest.raises((ConnectionError, UncheckedTransportError), match=reason):
        pair.start_gpu()
    failed = pair.nodes[-1]
    assert failed.wait_finished(5) and not failed.new_run


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_worker_writer_commits_and_another_worker_reads_without_a_copy_cache(
    pair, monkeypatch
):
    writer = store(pair)
    reader = pair.client("reader", load_only=True)
    assert writer.attach_info.pools == []
    assert writer._rdma.staging.nbytes == pair.config.top.options["staging_size"]
    assert writer._rdma.kept_limit == 2
    staged = reader.attach_info.peers[0].stage is not None
    handler = MaruHandler(reader.config)
    handler._cpu = reader
    returned = threading.Event()
    if staged:
        assert handler.ssd_load_timeout == pair.config.top.options["timeout_s"]
        assert (
            handler.ssd_staging_pages == pair.config.top.options["staging_size"] // PAGE
        )
        assert (
            handler.ssd_max_frame_items
            == reader.attach_info.peers[0].stage.max_frame_items
        )
        assert handler.batch_retrieve(["kv"]) == [None]
        assert handler.last_retrieve_misses() == {"sync_unsupported": 1}
        closing = threading.Event()
        close = reader._rdma.stages.close
        submit = reader._storage.submit

        def drain():
            closing.set()
            close()

        def hold_first_ack(code, req, **kwargs):
            future = submit(code, req, **kwargs)
            if code == NodeMessageType.UNSTAGE:
                monkeypatch.setattr(reader._storage, "submit", submit)
                result = future.result

                def after_close_starts(timeout):
                    ack = result(timeout)
                    assert closing.wait(5)
                    return ack

                future.result = after_close_starts
            return future

        monkeypatch.setattr(reader._rdma.stages, "close", drain)
        monkeypatch.setattr(reader._storage, "submit", hold_first_ack)
        regions = pair.memory.staging_regions
        unstage = regions.unstage

        def released(node, request):
            unstage(node, request)
            returned.set()

        monkeypatch.setattr(regions, "unstage", released)
    first = handler.start_retrieve(["kv"], offthread=staged).result()[0]
    assert first is not None and bytes(first.view) == b"a" * PAGE
    posts = len(reader._rdma.transport.agent.released)
    handler.release_retrieved([first])
    if staged:
        assert returned.wait(2)
        returned.clear()
    second = handler.batch_retrieve(["kv"], offthread=staged)[0]
    assert second is not None and bytes(second.view) == b"a" * PAGE
    assert len(reader._rdma.transport.agent.released) > posts
    handler.release_retrieved([second])
    if staged:
        reader.close()
        assert returned.wait(2)
        assert regions.stats()["read_held_bytes"]["gpu"] == 0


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
    grants = []
    reserve = pair.memory.role.ops.reserve

    def record_reserve(origin, request, done):
        def granted(response):
            grants.append(len(response.credits))
            done(response)

        reserve(origin, request, granted)

    monkeypatch.setattr(pair.memory.role.ops, "reserve", record_reserve)
    writer = pair.client()
    assert grants == [16]
    assert writer.config.credit_wait_s == 0
    for step in range(12):
        keys = [f"{step}-{i}" for i in range(4)]
        writer.want_credit(len(keys))
        handles = [writer.alloc(PAGE) for _ in keys]
        assert writer.batch_store(keys, handles) == [True] * len(keys)
    assert writer.stats["store_skipped_no_credit"] == 0
    assert sum(grants) >= 48
    assert max(grants[1:]) >= 4
    assert pair.memory.pools.bytes_in(PageState.READY) == 48 * PAGE


@pytest.mark.parametrize("pair", ["store_batches"], indirect=True)
def test_worker_can_use_its_last_step_of_credit_while_reserve_is_in_flight(
    pair, monkeypatch
):
    writer = pair.client()
    handles = [writer.alloc(PAGE) for _ in range(8)]
    assert writer.batch_store([f"first-{i}" for i in range(8)], handles) == [True] * 8

    started, release = threading.Event(), threading.Event()
    reserve = pair.memory.role.ops.reserve

    def hold_reserve(origin, request, done):
        started.set()
        assert release.wait(5)
        reserve(origin, request, done)

    monkeypatch.setattr(pair.memory.role.ops, "reserve", hold_reserve)
    try:
        handles = [writer.alloc(PAGE) for _ in range(4)]
        assert started.wait(5)
        handles.extend(writer.alloc(PAGE) for _ in range(4))
    finally:
        release.set()
    assert writer.batch_store([f"next-{i}" for i in range(8)], handles) == [True] * 8


@pytest.mark.parametrize("pair", ["slow_writer"], indirect=True)
@pytest.mark.parametrize("delay", ["attach", "worker_metadata"])
def test_first_reserve_waits_for_writer_setup_before_granting_credit(
    pair, monkeypatch, delay
):
    remote = pair.gpu.store.remote
    ordinary = remote.options["timeout_s"]
    entered, release = threading.Event(), threading.Event()
    parts = pair.memory.role.parts
    from maru_remote.exporter import NixlExporter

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

    if delay == "attach":
        attach = NixlExporter.attach

        def delayed_attach(exporter, pool_id, mapping):
            pause_first()
            return attach(exporter, pool_id, mapping)

        monkeypatch.setattr(NixlExporter, "attach", delayed_attach)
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
        connecting = pool.submit(pair.client, engine_id="tp")
        try:
            assert entered.wait(5)
            readers = [
                pair.client(engine_id="tp", tp_rank=rank, load_only=True)
                for rank in (1, 2)
            ]
            assert all(reader._rdma.name in parts._agents for reader in readers)
            other_writer = pair.client("other", path=other.config.socket)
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
    assert remote.staging.timeout_s == ordinary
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


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_catalog_publication_waits_for_memory_commit(pair, monkeypatch):
    writer = pair.client()
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
    held, release = threading.Event(), threading.Event()
    real = pair.memory.store.metadata.commit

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
        assert writer.batch_exists(["kv"]) == [False]
    finally:
        release.set()
    assert pending.result(5) == [True]
    assert writer.batch_exists(["kv"]) == [True]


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


@pytest.mark.parametrize("pair", ["dram", "ssd"], indirect=True)
def test_rejected_catalog_commits_release_the_worker_credit_budget(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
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
    assert not pair.gpu.store._credits
    assert writer._refill_once()
    assert writer.credits.unused_bytes == 4 * PAGE
    assert writer.batch_store(["next"], [writer.alloc(PAGE)]) == [True]


def test_failed_write_agent_load_returns_the_full_grant(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    load = FakeTransport.add_peer
    failed = []

    def fail_once(transport, metadata, *, peer=None):
        if peer and "-write-" in peer and not failed:
            failed.append(peer)
            raise RuntimeError("write agent unavailable")
        return load(transport, metadata, peer=peer)

    monkeypatch.setattr(FakeTransport, "add_peer", fail_once)
    worker = pair.client()
    wait_until(lambda: worker.stats["credit_bad_domain"] == 1)
    assert len(failed) == 1 and worker.credits.unused_bytes == 0
    wait_until(lambda: not pair.gpu.store._credits, what="unused grant returned")
    worker._refill_once()
    wait_until(lambda: worker.credits.unused_bytes == 4 * PAGE)
    handle = worker.alloc(PAGE)
    assert worker.batch_store(["after-bind-failure"], [handle]) == [True]


def test_returning_remote_credit_releases_128_worker_bindings(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    worker = pair.client()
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
    writer = pair.client()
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
    wait_until(lambda: len(pair.gpu.store._credits) >= 2)
    domain = pair.gpu.store.workers.domains["first"]
    other = pair.gpu.store.workers.domains["second"]
    pair.gpu.store.workers._worker_exited(first.identity.incarnation)
    wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
    assert other not in pair.memory.role.parts._closed_domains
    assert second.connected


def test_cuda_stop_fences_writes_and_keeps_worker_ownership(pair):
    writer = pair.client()
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
    handle = writer.alloc(PAGE)
    domain = pair.gpu.store.workers.domains["instance"]
    writer.stop()
    wait_until(lambda: domain in pair.memory.role.parts._closed_domains)
    assert handle in writer._handles and handle.state == "writing"
    assert writer.identity.incarnation in next(
        iter(pair.gpu.store.workers.admissions.values())
    )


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
        hit = server.lookup_and_pin([Key("ns", "kv")])[0][0]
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
        miss = reader._server.lookup_and_pin(keys)[0][0]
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
    domain = handle.remote.agent.domain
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
    assert after.remote.agent.domain == domain
    assert writer.batch_store(["after-join"], [after]) == [True]
    reads = writer.batch_retrieve(["kv", "during-join"])
    assert [bytes(r.view) for r in reads] == [b"a" * PAGE, b"b" * PAGE]
    writer.release_retrieved(reads)


@pytest.mark.parametrize("restart", ["stop", "rollback_failure"])
def test_memory_restart_uses_new_pool_registrations(pair, monkeypatch, restart):
    writer = store(pair)
    before = writer.attach_info.peers[0]
    if restart == "rollback_failure":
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
        pair.memory.config,
        make_transport=lambda name, device: FakeTransport(name),
        rpc_timeout_s=0.3,
        evict_interval_s=100,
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
    assert reader.batch_retrieve(["kv"]) == [None]
    wait_until(lambda: writer.node_epoch == pair.gpu.node_epoch)
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
    assert writer.batch_store(["after"], [writer.alloc(PAGE)]) == [True]


def test_staging_budget_rejects_a_fifth_worker(pair):
    for i in range(4):
        pair.client(str(i), load_only=True)
    with pytest.raises(AttachRefusedError, match="staging budget"):
        pair.client("extra", load_only=True)


@pytest.mark.parametrize("pair", ["local_cxl"], indirect=True)
def test_read_agent_metadata_covers_every_memory_pool(pair):
    writer = pair.client()
    for index in range(5):
        wait_until(lambda: writer.credits.unused_bytes >= PAGE)
        handle = writer.alloc(PAGE)
        handle.buf[:] = bytes([index]) * PAGE
        assert writer.batch_store([f"k{index}"], [handle]) == [True]
    reader = pair.client("reader", load_only=True)
    reads = reader.batch_retrieve([f"k{i}" for i in range(5)])
    assert all(r is not None for r in reads)
    assert len({r.location.pool_id for r in reads}) > 1
    for i, read in enumerate(reads):
        assert bytes(read.view) == bytes([i]) * PAGE
    reader.release_retrieved(reads)


@pytest.mark.parametrize(
    "after,pair",
    [
        ("connected", "ssd"),
        ("detach", "ssd"),
        ("connected", "dram"),
        ("restart", "dram"),
        ("reattach", "dram"),
        ("disconnect", "dram"),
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
from maru_common.storage_types import SSD_REMOTE_CAPABILITY, WORKER_RDMA_CAPABILITY, Key
from maru_handler.client.server_conn import ServerConn, WorkerIdentity
w = RawWorker(sys.argv[1])
a = w.attach(capabilities=[WORKER_RDMA_CAPABILITY, SSD_REMOTE_CAPABILITY], instance="child-instance")
assert a.status.value == "OK"
assert w.request(NodeMessageType.READ_JOIN, ReadJoinRequest("child-reader", bytes.fromhex(sys.argv[2]))).status.value == "OK"
s = ServerConn(a.server, WorkerIdentity("raw", 0, 0, w.incarnation, "ns"), node_id=a.node_id, node_epoch=a.node_epoch, pid=a.pid, pid_start=a.pid_start, timeout_s=1)
s.open()
credit = w.credit(PAGE, s.session)
assert credit.status.value == "OK" and credit.credits
hit = s.lookup_and_pin([Key("ns", "kv")])[0][0]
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
    assert again.attach(capabilities=[WORKER_RDMA_CAPABILITY, SSD_REMOTE_CAPABILITY], instance="child-instance").status.value == "OK"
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
            exited = threading.Event()
            reader_exit = regions.reader_exit

            def verify_exit(node, worker):
                reader_exit(node, worker)
                if worker == info["incarnation"]:
                    exited.set()

            monkeypatch.setattr(regions, "reader_exit", verify_exit)
        if after == "restart":
            pin = service.pins.get(info["pin"])
            item = KeyLocation(pin.key, pin.location)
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
                sibling = pair.client("child-instance")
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
        elif after == "restart":
            resume = exit_before_orphan_drain(
                pair.gpu, child, info["incarnation"], monkeypatch
            )
            assert service.pins.get(info["pin"]) is not None
            assert pair.memory.server.retire([item]).items[0].result == ItemResult.KEPT
            assert agent.finish_stalled() == 1
            assert agent.poll_nowait(read) and read.completed
            resume()
        else:
            child.kill()
            child.wait(5)
        if regions:
            assert exited.wait(3)
            assert regions.stats()["read_held_bytes"]["gpu"] == 0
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
    assert result.credits == []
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


@pytest.mark.parametrize("pair", ["default_staging_budget"], indirect=True)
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
    incarnation = worker.identity.incarnation
    service = pair.gpu.store
    assert {incarnation} in service.workers.admissions.values()
    assert service.workers.get(incarnation).detached
    assert len(service.watcher._fds) == 1
    if failure == "cuda":
        assert staging.cuda_registered
    elif failure == "exported_view":
        view.release()


@pytest.mark.parametrize("pair", ["dram", "default_staging_budget"], indirect=True)
@pytest.mark.parametrize("load_only", [False, True])
def test_clean_close_reuses_budget_and_keeps_one_process_watch(pair, load_only):
    service = pair.gpu.store
    workers = service.workers
    for _ in range(5):
        client = pair.client(load_only=load_only)
        rec = workers.get(client.identity.incarnation)
        assert rec.staging_key == (
            rec.ident.pid,
            rec.ident.pid_start,
            client._staging_id,
        )
        assert len(service.watcher._fds) == 1
        client.close()
        assert not workers.admissions
        wait_until(lambda: not workers._workers)
        assert not service._agents and not service._reserves and not service._credits
        assert not workers._settles_at and service.ledger.origins() == 0
        again = RawWorker(pair.config.socket, rec.incarnation)
        try:
            with pytest.raises(AttachRefusedError, match="incarnation"):
                again.attach(capabilities=[WORKER_RDMA_CAPABILITY], instance="instance")
        finally:
            again.close()
    assert len(service.watcher._fds) == 1


def test_same_staging_and_legacy_workers_have_distinct_admissions(pair):
    registry = pair.gpu.store.workers
    a, _ = pair.raw(staging_id="shared")
    b, _ = pair.raw(staging_id="shared")
    legacy, _ = pair.raw()
    other, _ = pair.raw()
    assert len(registry.admissions) == 3
    assert {a.incarnation, b.incarnation} in registry.admissions.values()
    assert {legacy.incarnation} in registry.admissions.values()
    assert {other.incarnation} in registry.admissions.values()
    rec = registry.get(a.incarnation)
    assert (
        registry.detach(rec, registry.endpoint(b.incarnation), True).status
        == Status.REJECTED
    )
    assert a.request(NodeMessageType.DETACH, DetachRequest(True)).status == Status.OK
    assert {b.incarnation} in registry.admissions.values()
    assert len(pair.gpu.store.watcher._fds) == 1


def test_lost_credit_reply_disables_same_run_without_replay(pair, monkeypatch):
    from maru_handler.client import CreditUnavailableError
    from maru_storage_service.gpu.local_server import Connection

    grants = []
    respond = Connection.respond

    def lose_credit(conn, header, response, *args):
        if header.msg_type == NodeMessageType.CREDIT and response.credits:
            grants.append(response)
            if len(grants) == 1:
                conn.close()
                return False
        return respond(conn, header, response, *args)

    monkeypatch.setattr(Connection, "respond", lose_credit)
    worker = pair.client()
    wait_until(lambda: worker.off or worker.credits.unused_bytes)
    assert "incarnation" in str(worker.off)
    assert len(grants) == 1 and not worker.credits.unused_bytes
    wait_until(
        lambda: grants[0].write_agent.domain in pair.memory.role.parts._closed_domains
    )
    assert not worker._rdma._peers and not worker._stopped.is_set()
    assert worker.batch_retrieve(["missing"]) == [None]
    with pytest.raises(CreditUnavailableError):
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
        wait_until(lambda: reader.off)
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
        wait_until(lambda: reader._server is None)


@pytest.mark.parametrize("old_first", [False, True])
@pytest.mark.parametrize("fence_first", [False, True])
def test_sibling_writes_mixed_domains(pair, monkeypatch, old_first, fence_first):
    service = pair.gpu.store
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    first, _ = pair.raw()
    d1 = first.credit(PAGE).write_agent.domain
    sibling = pair.client()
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
    method = "_write_done" if code == NodeMessageType.WRITE_DONE else code.name.lower()
    replies = []
    send_name = "post_response" if code == NodeMessageType.WRITE_DONE else "respond"
    endpoint = rec.conn
    send = getattr(endpoint, send_name)

    def record(header, response):
        replies.append(response)
        return send(header, response)

    monkeypatch.setattr(endpoint, send_name, record)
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
    post_nowait = rdma.transport.post_nowait

    def record(op, *args):
        posts.append(op)
        return post_nowait(op, *args)

    monkeypatch.setattr(rdma.transport, "post_nowait", record)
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
    [("default_staging_budget", True), ("dram", False)],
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
    assert {successor.incarnation} in service.workers.admissions.values()
    assert successor.credit(PAGE).credits


def test_close_with_posted_read_keeps_catalog_pin_and_staging(pair):
    store(pair)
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
    assert request.flight in rdma._flights
    assert rec.staging_key in pair.gpu.store.workers.admissions


def test_writer_recovers_on_new_run_with_same_staging(pair):
    writer = pair.client()
    old = writer.alloc(PAGE)
    first = pair.gpu.store.workers.get(writer.identity.incarnation)
    staging = writer._rdma.staging
    pair.gpu.stop()
    pair.gpu = pair.start_gpu()
    wait_until(lambda: writer.node_epoch == pair.gpu.node_epoch)
    second = pair.gpu.store.workers.get(writer.identity.incarnation)
    assert second.staging_key == first.staging_key and writer._rdma.staging is staging
    assert not writer.off and not writer._rdma.owns_credit(old.location)
    assert writer.batch_store(["old"], [old]) == [False]
    wait_until(lambda: writer.credits.unused_bytes >= PAGE)
    new = writer.alloc(PAGE)
    assert new.remote.agent.domain.node_epoch == pair.gpu.node_epoch
    assert writer.batch_store(["new"], [new]) == [True]
    assert writer.batch_exists(["old", "new"]) == [False, True]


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
    post = rdma.transport.post_nowait

    def record(op, peer, pairs):
        posts.append((op, len(pairs)))
        return post(op, peer, pairs)

    monkeypatch.setattr(rdma.transport, "post_nowait", record)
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
    monkeypatch.setattr(rdma.transport, "post_nowait", lambda *args: posts.append(args))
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


def test_empty_reserve_leaves_writer_capacity_for_the_next_instance(pair, monkeypatch):
    pools = pair.memory.pools
    held = pools.credit("other-gpu", 8 * PAGE)
    assert held and pools.credit_room("empty") == 0
    parts = pair.memory.role.parts
    monkeypatch.setattr(parts, "domains_max", 1)
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    first = pair.client("empty")
    assert not first.credits.unused_bytes
    assert not parts._writers
    first.close()
    pair.gpu.store._control_tasks.submit(lambda: None).result(3)
    for credit in held:
        assert pools.abort("other-gpu", credit)[0]
    later = pair.client("next")
    assert later.credits.unused_bytes == 4 * PAGE
    assert later.batch_store(["next"], [later.alloc(PAGE)]) == [True]


def test_refill_after_the_only_writer_slot_is_released(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    parts = pair.memory.role.parts
    parts.domains_max = 1
    first = pair.client("a")
    assert first.credits.unused_bytes == 4 * PAGE
    second = pair.client("b")
    assert second.credits.unused_bytes == 0
    domain = pair.gpu.store.workers.domains["b"]
    assert domain not in parts._closed_domains
    first.close()
    wait_until(lambda: not parts._writers)
    assert second._refill_once()
    assert second.credits.unused_bytes == 4 * PAGE
    assert domain in parts._writers
    assert second.batch_store(["b"], [second.alloc(PAGE)]) == [True]


def test_refill_after_the_first_writer_registration_fails(pair, monkeypatch):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    parts = pair.memory.role.parts
    parts.domains_max = 1
    register = parts.writer

    def fail(domain, deadline):
        register(domain, deadline)
        raise RuntimeError("writer metadata unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(parts, "writer", fail)
        worker = pair.client()
    assert worker.credits.unused_bytes == 0
    (closed,) = parts._closed_domains
    assert not parts._writers
    assert worker._refill_once()
    handle = worker.alloc(PAGE)
    assert handle.remote.agent.domain != closed
    assert worker.batch_store(["after"], [handle]) == [True]


@pytest.mark.parametrize("fence_fails", [False, True])
def test_registration_failure_on_an_issued_domain(pair, monkeypatch, fence_fails):
    monkeypatch.setattr(MaruClient, "_refill_loop", lambda self: None)
    worker = pair.client()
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
    wait_until(lambda: all(pins.get(r.outcome.pin_id) is None for r in requests))
    assert len(opened) == 1
    assert list(pair.gpu.store.watcher._fds.values()) == opened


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
    cancelled = []

    def hold_reply(code, request, **kwargs):
        answer = call(code, request, **kwargs)
        if code == RemoteMessageType.RESERVE and not reserved.is_set():
            assert len(answer.credits) == 4
            reserved.set()
            assert resume.wait(10)
        if code == RemoteMessageType.CANCEL:
            assert answer.freed == len(request.locations)
            cancelled.extend(request.locations)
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
    assert len(set(cancelled)) == 4
    assert not service._credits
    assert pair.memory.pools.bytes_in(PageState.CREDITED) == 0
    assert domain in parts._closed_domains and not parts._writers
    later = pair.client("next")
    assert later.credits.unused_bytes == 4 * PAGE
    assert later.batch_store(["next"], [later.alloc(PAGE)]) == [True]


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
def test_stage_relay_accepts_reads_while_credit_is_blocked(pair, monkeypatch):
    from maru_common.node_protocol import RemoteStageRequest
    from maru_common.remote_protocol import StageEnd, StageItem
    from tests.unit.ssd_harness import pause_call

    store(pair)
    raw, _ = pair.raw()
    stage = raw.response.peers[0].stage
    assert raw.response.transfer_defaults.async_load
    key = Key("ns", "kv")
    location = pair.catalog.server.ms_service.catalog.locations(key)[0].location
    req = RemoteStageRequest(
        1, [StageItem(key, location)], stage.ssd_registration, 5000
    )
    entered, resume = pause_call(monkeypatch, pair.memory.role.ops, "reserve")
    credit = raw.conn.submit(
        NodeMessageType.CREDIT, raw.stamp(CreditRequest(PLACEHOLDER_OP, "s", PAGE))
    )
    try:
        assert entered.wait(2)
        ready = raw.request(NodeMessageType.REMOTE_STAGE, req, 2)
        assert ready.known and ready.items[0].end == StageEnd.READY
        pools = pair.memory.pools
        staging_lock = pair.memory.staging_regions.lock
        for seq, lock in enumerate(
            (pair.gpu.store.remote.connection._send_lock, pools.io_lock, staging_lock),
            2,
        ):
            with lock:
                busy = raw.request(
                    NodeMessageType.REMOTE_STAGE, dataclasses.replace(req, seq=seq), 2
                )
                assert busy.known and busy.status == Status.BUSY
                assert busy.items[0].end == StageEnd.CANCELLED

        acquiring, proceed = pause_call(monkeypatch, pools, "acquire_io")
        answer = raw.conn.submit(
            NodeMessageType.REMOTE_STAGE, dataclasses.replace(req, seq=5)
        )
        try:
            assert acquiring.wait(2)
            with staging_lock:
                proceed.set()
                busy = answer.result(2)
            assert busy.known and busy.status == Status.BUSY
            assert busy.items[0].end == StageEnd.CANCELLED
            assert pools.io_ref_count == 0
        finally:
            proceed.set()
    finally:
        resume.set()
    assert credit.result(3).status == Status.OK


@pytest.mark.parametrize("pair", ["ssd"], indirect=True)
@pytest.mark.parametrize("closed_before_post", [True, False])
def test_proxy_releases_only_ready_undeliverable_before_post(
    pair, monkeypatch, closed_before_post
):
    from maru_common import remote_protocol as wire
    from maru_common.node_protocol import RemoteStageRequest
    from maru_storage_service.drivers import ssd_extents
    from tests.unit.ssd_harness import pause_call

    store(pair)
    raw, _ = pair.raw()
    key = Key("ns", "kv")
    loc = pair.catalog.server.ms_service.catalog.locations(key)[0].location
    peer = raw.response.peers[0]
    request = RemoteStageRequest(
        1, [wire.StageItem(key, loc)], peer.stage.ssd_registration, 5000
    )
    endpoint = pair.gpu.manager.workers.endpoint(raw.incarnation)
    regions = pair.memory.staging_regions
    posted, released = threading.Event(), threading.Event()
    unstage = regions.unstage

    def release(node, req):
        unstage(node, req)
        if req.worker == raw.incarnation:
            assert all(i.end == wire.UnstageEnd.NOT_POSTED for i in req.items)
            released.set()

    monkeypatch.setattr(regions, "unstage", release)

    post_response = endpoint.post_response

    def post(header, answer):
        assert answer.items[0].end == wire.StageEnd.READY
        with monkeypatch.context() as patch:
            patch.setattr("maru_storage_service.gpu.local_server.OUTBOX_MAX_FRAMES", 0)
            post_response(header, answer)
        posted.set()

    monkeypatch.setattr(endpoint, "post_response", post)
    entered, resume = pause_call(monkeypatch, ssd_extents, "transfer")
    raw.conn.submit(NodeMessageType.REMOTE_STAGE, request)
    try:
        assert entered.wait(2)
        if closed_before_post:
            endpoint.close()
    finally:
        resume.set()
    if closed_before_post:
        assert released.wait(2)
        assert not posted.is_set()
        assert regions.stats()["read_held_bytes"]["gpu"] == 0
    else:
        assert posted.wait(2)
        assert pair.gpu.manager.stats()["remote_stage"]["outbox_overflow"] > 0
        control = pair.gpu.manager.remote
        control.connection.call(wire.RemoteMessageType.PING, wire.PingRequest(), 2)
        # A marker on the notice lane follows all releases from this reply.
        barrier = threading.Event()

        def marker(node, req):
            release(node, req)
            if req.worker == "marker":
                barrier.set()

        monkeypatch.setattr(regions, "unstage", marker)
        control.relay.unstage("marker", [])
        assert barrier.wait(2)
        assert regions.stats()["read_held_bytes"]["gpu"] == PAGE
