# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruShmClient node ownership against a private RM on fake devices.

Uses the CMake test-only daemon (maru_rm_process_test_daemon), which redirects
/dev and /sys into a temporary fixture, so no DAX device is opened. Run with:

    MARU_RM_TEST_DAEMON=<build>/maru_rm_process_test_daemon \\
        pytest tests/integration/test_rm_node_ownership.py -m integration
"""

import dataclasses
import os
import re
import shutil
import socket
import statistics
import subprocess
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from functools import partial
from pathlib import Path

import pytest

from maru_shm import client as client_module
from maru_shm.client import (
    MaruShmClient,
    NodeHostConflictError,
    NodeLeaseExpiredError,
    StaleNodeEpochError,
)
from maru_shm.types import RegionHolder

pytestmark = pytest.mark.integration

ALIGN = 2 << 20
SIZE = 160 << 20  # Sparse: room for 64 regions
LEASE_S = 2


@contextmanager
def running_rm(root, *, fd_regions=False):
    daemon = os.environ.get("MARU_RM_TEST_DAEMON")
    if not daemon or Path(daemon).name != "maru_rm_process_test_daemon":
        pytest.skip("set MARU_RM_TEST_DAEMON to the CMake test-only daemon")
    (root / ".rm-test-fixture").touch()
    (root / "state").mkdir(mode=0o700)
    log = root / "daemon.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith("MARU_TEST_")}
    env["MARU_TEST_DAX_ROOT"] = str(root)
    if fd_regions:
        for name in ("lib", "lib/maru", "lib/maru/allocator-plugins"):
            (root / name).mkdir(mode=0o755)
        plugins = root / name
        plugin = plugins / "memfd_allocator_plugin.so"
        shutil.copyfile(Path(daemon).with_name(plugin.name), plugin)
        plugin.chmod(0o644)
        env["MARU_TEST_ALLOCATOR_PLUGIN"] = plugin.stem
        env["MARU_TEST_ALLOCATOR_PLUGIN_CONFIG"] = "capacity=2"
    else:
        env.update(MARU_TEST_NODE_LEASE=str(LEASE_S), MARU_TEST_HOLD_GRACE="1")
        (root / "sys/class/block").mkdir(parents=True)
        sysfs = root / "sys/bus/dax/devices/dax0.0"
        sysfs.mkdir(parents=True)
        (sysfs / "driver").symlink_to("/sys/bus/dax/drivers/device_dax")
        (sysfs / "size").write_text(str(SIZE))
        (sysfs / "align").write_text(str(ALIGN))
        (root / "sys/class/dax/dax0.0").mkdir(parents=True)
        (root / "sys/class/dax/dax0.0/size").write_text(str(SIZE))
        (root / "dev").mkdir()
        with (root / "dev/dax0.0").open("wb") as stream:
            stream.truncate(SIZE)
    with log.open("wb") as out:
        proc = subprocess.Popen([daemon], env=env, stdout=out, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 30
        while "ready — listening" not in log.read_text():
            assert proc.poll() is None, log.read_text()
            assert time.monotonic() < deadline, log.read_text()
            time.sleep(0.05)
        if fd_regions:
            yield f"unix:{root / 'state/rm.sock'}"
        else:
            yield f"127.0.0.1:{int((root / 'port').read_text())}"
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                raise


@pytest.fixture
def rm_address():
    with tempfile.TemporaryDirectory(prefix="maru-rm-", dir="/tmp") as root:
        with running_rm(Path(root)) as address:
            yield address


@pytest.fixture(params=["explicit", "auto"])
def fd_node_config(request, monkeypatch):
    from tests.unit.ms_node_helpers import MetadataServer, node_config

    with tempfile.TemporaryDirectory(prefix="maru-fd-", dir="/tmp") as directory:
        root = Path(directory)
        with (
            running_rm(root, fd_regions=True) as address,
            closing(MetadataServer()) as metadata,
        ):
            if request.param == "auto":
                tcp = f"127.0.0.1:{int((root / 'port').read_text())}"
                monkeypatch.setattr(
                    client_module,
                    "select_local_rm",
                    partial(
                        client_module.select_local_rm, tcp, str(root / "state/rm.sock")
                    ),
                )

            def config(role):
                socket_path = root / "node" / "worker.sock"
                socket_path.parent.mkdir(exist_ok=True)
                options = node_config(
                    metadata.address,
                    str(socket_path),
                    role=role,
                    cxl_pages=16,
                    region_pages=16,
                )
                if request.param == "auto":
                    assert options.top.rm is None
                    return options
                return dataclasses.replace(
                    options, tiers=[dataclasses.replace(options.top, rm=address)]
                )

            yield address, config


def test_fd_region_worker_maps_twice_and_reads_adopted_data(fd_node_config):
    from maru_common.config import MaruConfig
    from maru_handler import MaruHandler
    from maru_handler.client.pool_maps import _HOLDS, CxlRegionMapping, RegionHolder
    from maru_shm.types import AccessType
    from tests.unit.ms_node_helpers import PAGE, start_node, wait_until

    address, config = fd_node_config
    options = config("gpu")
    worker_options = MaruConfig(
        maru_node=options.socket,
        engine_id="worker",
        cache_namespace="ns",
        chunk_size_bytes=PAGE,
        pool_size=PAGE,
        pin_pools=False,
        auto_connect=False,
        store_timeout_s=10,
    )

    def region_holders(rm, run):
        regions = rm.node_holds(options.node_id, run.node_epoch)
        if not regions:
            return None
        (region,) = regions
        assert region.access_type == AccessType.FD and region.dax_path == ""
        return sorted(holder.holder for holder in region.holders)

    with ExitStack() as cleanup, closing(MaruShmClient(address=address)) as rm:
        first = start_node(options)
        cleanup.callback(first.stop)
        wait_until(
            lambda: region_holders(rm, first) == [first.own_holder],
            what="the node to map its FD region before worker attach",
        )
        with closing(MaruHandler(worker_options)) as worker:
            worker.connect()
            client = worker._cpu
            assert not client.attach_info.pools
            handle = worker.alloc(5, wait_s=10)
            assert handle.location is not None
            pool_id = handle.location.pool_id
            mapped = client.pools.get(pool_id)
            assert mapped is not None
            mapping = mapped.mapping
            assert isinstance(mapping, CxlRegionMapping)
            dax = mapping._dax
            assert dax.rm_address == address
            who = RegionHolder.this_process(client.identity.incarnation)
            expected_holds = sorted(
                (first.own_holder, f"{who.holder}@{first.node_epoch}")
            )
            assert region_holders(rm, first) == expected_holds
            with closing(CxlRegionMapping(mapped.info, dax, who)) as second_map:
                with second_map.view(0, 4) as view:
                    view[:] = b"same"
                with mapping.view(0, 4) as view:
                    assert bytes(view) == b"same"
                assert region_holders(rm, first) == expected_holds
            assert _HOLDS.unholds.flush(5)
            assert region_holders(rm, first) == expected_holds
            handle.buf[:] = b"value"
            assert worker.store("key", handle)
            del handle
        assert _HOLDS.unholds.flush(5)
        assert region_holders(rm, first) == [first.own_holder]
        first.stop()
        assert region_holders(rm, first) == []

        restarted = start_node(options)
        cleanup.callback(restarted.stop)
        assert restarted.node_epoch != first.node_epoch
        assert restarted.adopted == [pool_id]
        with closing(MaruHandler(worker_options)) as worker:
            worker.connect()
            wait_until(
                lambda: worker._cpu.pools.get(pool_id) is not None,
                what="worker to map the adopted FD pool",
            )
            assert worker._cpu.pools.get(pool_id).mapping._dax.rm_address == address
            read = worker.retrieve("key")
            assert read is not None
            with read:
                assert bytes(read.view) == b"value"
        assert _HOLDS.unholds.flush(5)
        assert region_holders(rm, restarted) == [restarted.own_holder]


def test_fd_region_memory_node_registers_again_after_adopt(fd_node_config, tmp_path):
    from maru_common.storage_types import ItemResult
    from maru_remote.auth import write_key
    from maru_remote.transport import buffer_address
    from maru_storage_service.config import RemoteServerConfig
    from tests.unit.ms_node_helpers import PAGE, publish, start_node, wait_until
    from tests.unit.remote_transport_fakes import FakeTransport

    address, config = fd_node_config
    options = config("memory")
    key_path = str(tmp_path / "remote.key")
    write_key(key_path)
    options = dataclasses.replace(
        options, remote_server=RemoteServerConfig("127.0.0.1:0", key_path, 2 * PAGE)
    )

    def assert_registered(run):
        parts = run.role.parts
        (export,) = parts.exporter.exports()
        mapping = parts._maps[export.pool_id]
        assert export.base == buffer_address(mapping)
        assert export.nbytes == len(mapping) == 16 * PAGE
        assert [pool.pool_id for pool in parts.remote_pools()] == [export.pool_id]
        (region,) = rm.node_holds(options.node_id, run.node_epoch)
        assert [holder.holder for holder in region.holders] == [run.own_holder]
        return export.pool_id, mapping

    def make_transport(name, _device):
        return FakeTransport(name)

    with ExitStack() as cleanup, closing(MaruShmClient(address=address)) as rm:
        first = start_node(options, make_transport=make_transport)
        cleanup.callback(first.stop)
        (prepared,) = wait_until(
            first.role.parts.exporter.exports, what="FD region registered for READ"
        )
        assert not first.role.parts.remote_pools()
        assert first.pool_set.request(PAGE, 1)
        wait_until(
            lambda: first.pools.grade_room("local_cxl", PAGE) > 0,
            what="FD pool published after registration",
        )
        pool_id, mapping = assert_registered(first)
        assert pool_id == prepared.pool_id
        mapping[:4] = b"keep"
        assert publish(first, "key").result is ItemResult.ADDED
        first.stop()
        assert mapping.closed and not first.role.parts.exporter.exports()
        (region,) = rm.node_holds(options.node_id, first.node_epoch)
        assert not region.holders

        restarted = start_node(options, make_transport=make_transport)
        cleanup.callback(restarted.stop)
        assert restarted.adopted == [pool_id]
        _, new_mapping = assert_registered(restarted)
        assert new_mapping[:4] == b"keep"


def _client(address, client_id=None):
    client = MaruShmClient(address=address)
    if client_id:
        client._client_id = client_id
    return client


def test_claim_takeover_and_release(rm_address):
    first = _client(rm_address)
    claim = first.node_claim("n01", "e1")
    assert re.fullmatch(r"[0-9a-f]{32}", claim.rm_domain)
    assert (claim.lease_s, claim.regions) == (LEASE_S, [])
    region = first.node_alloc("n01", "e1", ALIGN, "/dev/dax0.0")
    assert (region.dax_path, region.requested_size) == ("/dev/dax0.0", ALIGN)
    assert len(region.device_uuid) == 36
    assert first.get_access(region.handle).dax_path == "/dev/dax0.0"
    first.close()

    # The next run of the node, from another process on this host.
    second = _client(rm_address)
    again = second.node_claim("n01", "e2")
    assert (again.rm_domain, again.regions) == (claim.rm_domain, [region])
    with pytest.raises(StaleNodeEpochError) as info:
        second.node_renew("n01", "e1")
    assert not isinstance(info.value, NodeLeaseExpiredError)  # e2 claimed it
    with pytest.raises(StaleNodeEpochError):
        second.node_free("n01", "e1", region.handle)
    with pytest.raises(NodeHostConflictError):
        _client(rm_address, "other-host:1").node_claim("n01", "e3")
    assert second.node_renew("n01", "e2") == LEASE_S
    assert second.node_release("n01", "e2") == 1
    with pytest.raises(NodeLeaseExpiredError):
        second.node_renew("n01", "e2")
    assert second.stats()[0].free_size == SIZE - ALIGN
    second.close()


def test_lease_expiry_frees_and_forgets(rm_address):
    client = _client(rm_address)
    client.node_claim("n01", "e1")
    client.node_alloc("n01", "e1", ALIGN)
    assert client.stats()[0].free_size == SIZE - 2 * ALIGN
    deadline = time.monotonic() + 30
    while client.stats()[0].free_size != SIZE - ALIGN:
        assert time.monotonic() < deadline
        time.sleep(0.2)
    with pytest.raises(NodeLeaseExpiredError):
        client.node_renew("n01", "e1")
    with pytest.raises(StaleNodeEpochError):
        client.node_holds("n01", "e1")
    # Forgotten: any host may claim the node now.
    other = _client(rm_address, "other-host:1")
    assert other.node_claim("n01", "e2").regions == []
    other.close()
    client.close()


def test_a_resend_of_a_run_taken_over_is_refused(rm_address, monkeypatch):
    """A renewal sent again with its request id after another run claimed the
    node is refused, not answered with the reply cached for it."""
    first = _client(rm_address)
    first.node_claim("n01", "e1")
    monkeypatch.setattr(client_module, "_next_request_id", lambda: 4242)
    assert first.node_renew("n01", "e1") == LEASE_S
    monkeypatch.undo()
    second = _client(rm_address)
    second.node_claim("n01", "e2")
    monkeypatch.setattr(client_module, "_next_request_id", lambda: 4242)
    with pytest.raises(StaleNodeEpochError) as info:
        first.node_renew("n01", "e1")
    assert not isinstance(info.value, NodeLeaseExpiredError)
    monkeypatch.undo()
    assert second.node_renew("n01", "e2") == LEASE_S
    first.close()
    second.close()


def test_restarted_run_reusing_ids_is_not_answered_from_cache(rm_address, monkeypatch):
    # Two runs of the node with the same hostname:pid (PID 1 in a container)
    # whose request IDs start at the same value.
    monkeypatch.setattr(client_module, "_request_id_counter", 0)
    first = _client(rm_address, "h:7")
    first.node_claim("n1", "e1")
    region = first.node_alloc("n1", "e1", ALIGN)
    first.close()
    monkeypatch.setattr(client_module, "_request_id_counter", 0)
    second = _client(rm_address, "h:7")
    assert second.node_claim("n1", "e2").regions == [region]
    other = second.node_alloc("n1", "e2", ALIGN)
    assert other.handle.region_id != region.handle.region_id
    with pytest.raises(StaleNodeEpochError):
        _client(rm_address, "h:8").node_renew("n1", "e1")
    assert second.node_renew("n1", "e2") == LEASE_S
    second.close()


def _identity(pid=None):
    """This host's boot and pid namespace; by default a process that is gone."""
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    ns = os.stat("/proc/self/ns/pid").st_ino
    if pid is None:
        return {"boot_id": boot, "pid": 2147483647, "pid_start": 1, "pid_ns": ns}
    stat = Path(f"/proc/{pid}/stat").read_text()
    start = int(stat[stat.rindex(")") + 2 :].split()[19])
    return {"boot_id": boot, "pid": pid, "pid_start": start, "pid_ns": ns}


def test_worker_holds_are_listed_fenced_and_reaped(rm_address):
    run = _client(rm_address)
    run.node_claim("n01", "e1")
    region = run.node_alloc("n01", "e1", ALIGN)
    me = _identity(os.getpid())
    access = run.node_hold("n01", "e1", region.handle, "w1", **me)
    assert (access.dax_path, access.offset) == ("/dev/dax0.0", region.handle.offset)
    run.node_hold("n01", "e1", region.handle, "gone", **_identity())

    second = _client(rm_address)
    claim = second.node_claim("n01", "e2")
    host = socket.gethostname()
    assert sorted(claim.regions[0].holders, key=lambda h: h.holder) == [
        RegionHolder("gone", "e1", host, me["boot_id"], 2147483647, 1, me["pid_ns"]),
        RegionHolder("w1", "e1", host, *me.values()),
    ]
    with pytest.raises(StaleNodeEpochError):
        run.node_hold("n01", "e1", region.handle, "late", **me)

    # Freed while held: out of use until w1 unholds and the RM drops "gone"
    # (its process is gone, after the grace).
    second.node_free("n01", "e2", region.handle)
    run.unhold(region.handle, "w1", "w1")
    run.unhold(region.handle, "w1", "w1")  # Twice is harmless.
    assert run.stats()[0].free_size == SIZE - 2 * ALIGN
    deadline = time.monotonic() + 30
    while run.stats()[0].free_size != SIZE - ALIGN:
        assert time.monotonic() < deadline
        time.sleep(0.1)
    run.unhold(region.handle, "gone", "gone")  # After the reaper: a no-op.
    run.close()
    second.close()


def test_node_holds_lists_the_holds_now(rm_address):
    run = _client(rm_address)
    run.node_claim("n01", "e1")
    region = run.node_alloc("n01", "e1", ALIGN)
    me = _identity(os.getpid())
    run.node_hold("n01", "e1", region.handle, "w1@e1", **me)
    second = _client(rm_address)
    second.node_claim("n01", "e2")
    second.node_hold("n01", "e2", region.handle, "w1@e2", **me)
    (listed,) = second.node_holds("n01", "e2")
    assert listed.handle == region.handle and listed.dax_path == "/dev/dax0.0"
    assert sorted((h.holder, h.node_epoch) for h in listed.holders) == [
        ("w1@e1", "e1"),
        ("w1@e2", "e2"),
    ]
    run.unhold(region.handle, "w1@e1", "w1@e1")
    (listed,) = second.node_holds("n01", "e2")
    assert [h.holder for h in listed.holders] == ["w1@e2"]
    with pytest.raises(StaleNodeEpochError):
        run.node_holds("n01", "e1")
    run.close()
    second.close()


def test_node_hold_timing(rm_address):
    """64 sequential NODE_HOLDs, each made durable before its reply."""
    client = _client(rm_address)
    client.node_claim("n01", "e1")
    handles = [client.node_alloc("n01", "e1", ALIGN).handle for _ in range(64)]
    me = _identity(os.getpid())
    for label in ("new", "again"):  # again: already held, nothing to write
        times = []
        for i, handle in enumerate(handles):
            t0 = time.perf_counter()
            client.node_hold("n01", "e1", handle, f"w{i}", **me)
            times.append((time.perf_counter() - t0) * 1000)
        times.sort()
        print(
            f"NODE_HOLD x64 ({label}): total {sum(times):.1f} ms, "
            f"median {statistics.median(times):.2f} ms, "
            f"p95 {times[60]:.2f} ms, max {times[-1]:.2f} ms"
        )
    client.close()
