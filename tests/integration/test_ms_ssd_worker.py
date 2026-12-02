# SPDX-License-Identifier: Apache-2.0
"""CPU SSD service and worker processes against a private Catalog."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import pytest

if __name__ != "__main__":
    from tests.integration.test_ms_s2_real_server import RealMaruServer
    from tests.unit.ms_node_helpers import PAGE, Agent, listening, wait_until

pytestmark = pytest.mark.integration


def serve(config, fault):
    from maru_common.ms_rpc import MsRpcClient
    from maru_common.protocol import MessageType
    from maru_common.serializer import Serializer
    from maru_storage_service.cli import main
    from maru_storage_service.drivers import ssd
    from maru_storage_service.gpu import ssd_ops
    from maru_storage_service.ports import ReplyError
    from maru_storage_service.server_client import ServerClient

    ssd.check_filesystem = lambda fd: None
    path = Path(config).parent
    if fault == "capture":
        call = MsRpcClient.call

        def capture(self, code, request, *args, **kwargs):
            if code in (MessageType.NODE_OPEN, MessageType.COMMIT):
                (path / code.name).write_bytes(Serializer().encode(code, request))
            return call(self, code, request, *args, **kwargs)

        MsRpcClient.call = capture
    if fault == "unknown":
        commit = ServerClient.commit

        def uncertain(self, items):
            result = commit(self, items)
            if not (path / "entered").exists():
                (path / "entered").touch()
                raise ReplyError("lost COMMIT answer")
            return result

        ServerClient.commit = uncertain
    if fault == "partial":
        transfer = ssd_ops.transfer

        def partial(fd, offset, view, alignment, *, write, deadline):
            marker = path / "partial"
            if write and not marker.exists():
                marker.touch()
                n = alignment.offset
                assert n < len(view)
                transfer(fd, offset, view[:n], alignment, write=True, deadline=deadline)
                raise OSError("short extent followed by EIO")
            return transfer(fd, offset, view, alignment, write=write, deadline=deadline)

        ssd_ops.transfer = partial
    if fault == "syscall":
        from threading import get_native_id

        transfer = ssd_ops.transfer

        def announced(fd, offset, *args, write, **kwargs):
            if write:
                (path / "executor.tmp").write_text(
                    json.dumps([get_native_id(), fd, offset])
                )
                (path / "executor.tmp").rename(path / "executor")
                limit = time.monotonic() + 5
                while not (path / "resume").exists():
                    assert time.monotonic() < limit
                    time.sleep(0.001)
            return transfer(fd, offset, *args, write=write, **kwargs)

        ssd_ops.transfer = announced
    if fault in ("read", "write"):
        transfer = ssd_ops.transfer

        def paused(*args, write, **kw):
            if write == (fault == "write"):
                (path / "entered").touch()
                limit = time.monotonic() + 45
                while not (path / "resume").exists():
                    assert time.monotonic() < limit
                    time.sleep(0.01)
                try:
                    return transfer(*args, write=write, **kw)
                finally:
                    (path / "ended").touch()
            return transfer(*args, write=write, **kw)

        ssd_ops.transfer = paused
    return main(["--role", "gpu", "--config", config])


def start(config, socket, stack, fault=""):
    fs = subprocess.check_output(
        ["findmnt", "-n", "-o", "FSTYPE", "--target", config.parent], text=True
    ).strip()
    if fs not in ("ext4", "xfs"):
        pytest.skip(
            f"SSD process test requires a local ext4 or XFS directory, got {fs}"
        )
    log = stack.enter_context(open(config.with_suffix(".log"), "ab"))
    proc = subprocess.Popen(
        [sys.executable, __file__, str(config), fault], stdout=log, stderr=log
    )

    def stop():
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)

    stack.callback(stop)
    wait_until(
        lambda: proc.poll() is not None or listening(socket), what="SSD listener"
    )
    assert proc.poll() is None, config.with_suffix(".log").read_text()
    return proc


@pytest.fixture
def cluster(tmp_path):
    with (
        tempfile.TemporaryDirectory(prefix="ms-", dir="/tmp") as ipc,
        ExitStack() as stack,
    ):
        socket = f"{ipc}/node.sock"
        catalog = RealMaruServer(str(tmp_path), 30, 0.1)
        stack.callback(catalog.close)
        config = tmp_path / "node.json"
        config.write_text(
            json.dumps(
                {
                    "node_id": "ssd-test",
                    "server": catalog.url,
                    "state_dir": ipc,
                    "socket": socket,
                    "page_size": PAGE,
                    "tiers": [
                        {
                            "store": "ssd",
                            "path": str(tmp_path / "ssd"),
                            "size": 32 * PAGE,
                            "staging_size": 4 * PAGE,
                            "io_threads": 2,
                        }
                    ],
                }
            )
        )

        def worker(name, chunk=PAGE):
            agent = Agent(socket, engine=name, chunk=chunk, log_dir=ipc)
            stack.callback(agent.stop)
            return agent, agent.connect()["node_epoch"]

        yield (
            catalog,
            stack,
            worker,
            lambda fault="": start(config, socket, stack, fault),
        )


@pytest.mark.parametrize("restart", ["service", "catalog", "file"])
def test_committed_bytes_across_workers_and_restart(tmp_path, cluster, restart):
    catalog, stack, worker, start_service = cluster
    svc = start_service()
    writer, run = worker("writer")
    writer.call("wait_credit", bytes=PAGE)
    value = bytes(range(251)).hex()
    assert writer.call("store", key="k", value=value)
    assert writer.call("ssd_fork")
    reader, _ = worker("reader")
    assert reader.call("retrieve", key="k", hold=False) == value
    assert writer.call("retrieve", key="k", hold=False) == value
    svc.terminate()
    svc.wait(10)
    if restart == "catalog":
        catalog.kill()
        new = RealMaruServer(str(tmp_path), 30, 0.1, port=catalog.port)
        stack.callback(new.close)
    if restart == "file":
        pool = tmp_path / "ssd" / "pool.data"
        pool.rename(pool.with_suffix(".old"))
    start_service()
    fresh, next_run = worker("fresh")
    assert next_run != run
    assert fresh.call("retrieve", key="k", hold=False) == (
        value if restart == "service" else None
    )


@pytest.mark.parametrize("fault", ["write", "read", "unknown"])
def test_worker_exit_and_unknown_commit(tmp_path, cluster, fault):
    _, _, worker, start_service = cluster
    start_service(fault)
    writer, run = worker("writer")
    writer.call("wait_credit", bytes=PAGE)
    value = "123456"
    if fault == "unknown":
        assert not writer.call("store", key="k", value=value)
        assert (tmp_path / "entered").exists()
        wait_until(
            lambda: (
                (s := writer.call("state"))["storage_connected"]
                and s["node_epoch"] != run
                and s["node_epoch"] == s["session_node_epoch"]
            ),
            timeout=20,
        )
        assert writer.call("retrieve", key="k", hold=False) == value
        return
    reader, _ = worker("reader")
    if fault == "read":
        assert writer.call("store", key="k", value=value)
    with ThreadPoolExecutor(1) as executor:
        dying = reader if fault == "read" else writer
        if fault == "read":
            rpc = executor.submit(reader.call, "retrieve", key="k")
        else:
            rpc = executor.submit(writer.call, "store", key="k", value=value)
        try:
            wait_until((tmp_path / "entered").exists, timeout=5)
            dying.kill()
        finally:
            (tmp_path / "resume").touch()
        wait_until((tmp_path / "ended").exists, timeout=5)
        # A read deadline may have answered the caller before the kill.
        if rpc.exception() is None:
            assert rpc.result() is None
    survivor = writer if fault == "read" else reader
    wait_until(lambda: survivor.call("exists", keys=["k"]) == [True])
    assert survivor.call("retrieve", key="k", hold=False) == value


@pytest.mark.parametrize("where", ["recv", "madvise"])
def test_fork_cannot_enter_attach_fd_window(cluster, where):
    _, _, worker, start_service = cluster
    start_service()
    rank, _ = worker("parent")
    assert rank.call("ssd_fork_window", where=where)
    wait_until(lambda: rank.call("state")["storage_connected"])
    rank.call("wait_credit", bytes=PAGE)
    assert rank.call("store", key="after-fork", value="cd")


def test_fork_survivor_releases_parents_inode_and_reattaches(cluster, tmp_path):
    _, _, worker, start_service = cluster
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    tier = data["tiers"][0]
    tier["staging_max_bytes"] = tier["staging_size"]
    cfg.write_text(json.dumps(data))
    svc = start_service()
    parent, _ = worker("parent")
    parent.call("wait_credit", bytes=PAGE)
    assert parent.call("store", key="fork-key", value="feed")
    staging = parent.call("state")["staging"]
    child = parent.call("ssd_fork_survivor", directory=str(tmp_path))
    parent.kill()
    try:
        assert staging not in Path(f"/proc/{child}/maps").read_text()
        assert all(
            staging not in os.readlink(fd) for fd in Path(f"/proc/{child}/fd").iterdir()
        )
        wait_until(lambda: staging not in Path(f"/proc/{svc.pid}/maps").read_text())
    finally:
        (tmp_path / "parent-ended").touch()
    result = tmp_path / "child-result"
    wait_until(result.exists, timeout=15)
    assert result.read_text() == "feed"


def test_delayed_commit_and_node_open_do_not_replace_new_run(cluster, tmp_path):
    from dataclasses import replace

    from maru_common.ms_rpc import MsRpcClient
    from maru_common.protocol import MessageType
    from maru_common.serializer import Serializer
    from maru_common.storage_types import Status

    catalog, stack, worker, start_service = cluster
    svc = start_service("capture")
    parent, old_run = worker("writer")
    parent.call("wait_credit", bytes=PAGE)
    assert parent.call("store", key="preserved", value="ab12")
    wire = Serializer()
    _, opened = wire.decode_request((tmp_path / "NODE_OPEN").read_bytes())
    _, committed = wire.decode_request((tmp_path / "COMMIT").read_bytes())
    rpc = MsRpcClient(catalog.url)
    stack.callback(rpc.close)
    assert rpc.call(MessageType.COMMIT, committed).status == Status.OK
    svc.kill()
    svc.wait(10)
    start_service()
    fresh, current = worker("reader")
    assert current != old_run
    assert rpc.call(MessageType.COMMIT, committed).status == Status.EPOCH
    for delayed in (
        opened,
        replace(opened, node_epoch="never-opened"),
        replace(opened, renew=True, expected_node_epoch=old_run),
    ):
        assert rpc.call(MessageType.NODE_OPEN, delayed).status != Status.OK
    assert fresh.call("state")["node_epoch"] == current
    assert fresh.call("retrieve", key="preserved", hold=False) == "ab12"


def test_reconnect_at_full_staging_budget(cluster, tmp_path):
    _, _, worker, start_service = cluster
    config = tmp_path / "node.json"
    data = json.loads(config.read_text())
    share = data["tiers"][0]["staging_size"]
    data["tiers"][0]["staging_max_bytes"] = 8 * share
    config.write_text(json.dumps(data))
    svc = start_service()
    ranks = [worker(str(i))[0] for i in range(8)]
    ranks[0].call("wait_credit", bytes=PAGE)
    assert ranks[0].call("store", key="k", value="cafe")
    before = [r.call("state")["staging"] for r in ranks]
    assert len(set(before)) == 8

    def mappings():
        ids = set()
        for pid in [svc.pid, *(r.pid for r in ranks)]:
            for line in Path(f"/proc/{pid}/maps").read_text().splitlines():
                if "/memfd:maru-staging-" in line:
                    ids.add(line.split()[4])
        return ids

    assert len(mappings()) == 8
    rank = ranks[0]
    assert rank.call("retrieve", key="k", hold=True) == "cafe"
    assert rank.call("ssd_reconnect") == before[0]
    assert not rank.call("state")["storage_connected"]
    assert rank.call("held", key="k") == "cafe" and len(mappings()) == 8
    rank.call("release", key="k")
    wait_until(lambda: rank.call("state")["storage_connected"])
    after = [r.call("state")["staging"] for r in ranks]
    assert before[1:] == after[1:] and after[0] not in before
    assert len(mappings()) == 8
    for r in ranks:
        assert r.call("retrieve", key="k", hold=False) == "cafe"


def test_cuda_stop_retains_handles_and_reads(cluster):
    _, _, worker, start_service = cluster
    start_service()
    rank, _ = worker("stopped")
    rank.call("wait_credit", bytes=PAGE)
    assert rank.call("store", key="k", value="01")
    assert rank.call("retrieve", key="k") == "01"
    rank.call("wait_credit", bytes=PAGE)
    rank.call("alloc_hold", name="held", size=10)
    assert rank.call("ssd_stop") == [1, 1, False]
    other, _ = worker("other")
    assert other.call("retrieve", key="k", hold=False) == "01"


def test_full_ssd_skips_store_at_consumption(cluster, tmp_path):
    from tests.unit.ms_node_helpers import AgentError

    _, _, worker, start_service = cluster
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    data["tiers"][0]["size"] = 2 * PAGE
    cfg.write_text(json.dumps(data))
    start_service()
    owner, _ = worker("owner")
    owner.call("wait_credit", bytes=PAGE)
    assert owner.call("store", key="published", value="01")
    assert owner.call("ssd_pin", key="published")
    owner.call("wait_credit", bytes=PAGE)
    owner.call("alloc_hold", name="reserved", size=1)
    fresh, _ = worker("fresh")
    with pytest.raises(AgentError, match="credit"):
        fresh.call("store", key="unwritten", value="ab")
    assert fresh.call("exists", keys=["unwritten"]) == [False]


def test_partial_direct_write_never_commits(cluster, tmp_path):
    _, _, worker, start_service = cluster
    start_service("partial")
    rank, _ = worker("writer")
    rank.call("wait_credit", bytes=PAGE)
    value = bytes(range(256)) * (PAGE // 256)
    assert not rank.call("store", key="partial", value=value.hex())
    assert (tmp_path / "partial").exists()
    assert rank.call("retrieve", key="partial", hold=False) is None
    rank.call("wait_credit", bytes=PAGE)
    assert rank.call("store", key="ok", value=value.hex())
    assert rank.call("retrieve", key="ok", hold=False) == value.hex()


def test_hugetlb_direct_io_when_reserved(cluster, tmp_path):
    mem = {
        line.split(":")[0]: int(line.split()[1])
        for line in Path("/proc/meminfo").read_text().splitlines()
    }
    if mem.get("HugePages_Free", 0) - mem.get("HugePages_Rsvd", 0) < 2:
        pytest.skip("no free reserved huge pages for two workers")
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    data["tiers"][0].update(hugepage=True, staging_size=mem["Hugepagesize"] * 1024)
    cfg.write_text(json.dumps(data))
    _, _, worker, start_service = cluster
    start_service()
    writer, _ = worker("writer")
    reader, _ = worker("reader")
    writer.call("wait_credit", bytes=PAGE)
    value = (bytes(range(256)) * (PAGE // 256)).hex()
    assert writer.call("store", key="direct", value=value)
    assert reader.call("retrieve", key="direct", hold=False) == value


def test_kill_during_service_pwritev_holds_file_lock(cluster, tmp_path):
    import fcntl
    import platform

    numbers = {"x86_64": {"296", "328"}, "aarch64": {"70", "287"}}.get(
        platform.machine()
    )
    if not numbers:
        pytest.skip("unknown pwritev syscall number")
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    page = 16 << 20
    data["page_size"] = page
    data["tiers"][0].update(size=4 * page, staging_size=2 * page)
    cfg.write_text(json.dumps(data))
    _, _, worker, start_service = cluster
    svc = start_service("syscall")
    rank, _ = worker("writer", chunk=page)
    rank.call("wait_credit", bytes=page)
    rank.call("alloc_hold", name="large", size=page)
    with (
        (tmp_path / "ssd/pool.data").open("rb") as probe,
        ThreadPoolExecutor(1) as executor,
    ):
        write = executor.submit(
            rank.call, "store_held", key="uncommitted", name="large"
        )
        wait_until((tmp_path / "executor").exists)
        tid, fd, offset = json.loads((tmp_path / "executor").read_text())
        syscall = Path(f"/proc/{svc.pid}/task/{tid}/syscall")

        def writing():
            try:
                fields = syscall.read_text().split()
            except OSError:
                return False
            return (
                len(fields) >= 5
                and fields[0] in numbers
                and int(fields[1], 0) == fd
                and int(fields[4], 0) == offset
            )

        (tmp_path / "resume").touch()
        until = time.monotonic() + 2
        while not writing():
            if write.done() or time.monotonic() >= until:
                pytest.skip("no executor pwritev sample on the local file")
        svc.kill()
        overlaps = 0
        until = time.monotonic() + 5
        while time.monotonic() < until:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                overlaps += writing()
        else:
            pytest.fail("exclusive pool lock still held")
        assert not writing()
        fcntl.flock(probe, fcntl.LOCK_UN)
        svc.wait(5)
        assert not write.result(5)
    start_service()
    fresh, _ = worker("fresh")
    assert fresh.call("retrieve", key="uncommitted", hold=False) is None
    (tmp_path / "flock-samples.json").write_text(
        json.dumps({"page_bytes": page, "overlap_refusals": overlaps})
    )
    if not overlaps:
        pytest.skip("no post-SIGKILL pwritev/flock overlap sample")


def test_two_catalog_restarts_while_write_is_undrained(cluster, tmp_path):
    catalog, stack, worker, start_service = cluster
    svc = start_service("write")
    rank, run = worker("writer")
    first = rank.call("state")["generation"]
    rank.call("wait_credit", bytes=PAGE)

    def restart(current):
        current.kill()
        next_catalog = RealMaruServer(str(tmp_path), 30, 0.1, port=current.port)
        stack.callback(next_catalog.close)
        wait_until(lambda: "opened node_epoch" in next_catalog.log(), timeout=20)
        return next_catalog

    with ThreadPoolExecutor(1) as executor:
        write = executor.submit(rank.call, "store", key="inflight", value="dd")
        try:
            wait_until((tmp_path / "entered").exists)
            for i in range(2):
                catalog = restart(catalog)
                probe, next_run = worker(f"empty-{i}")
                assert next_run != run
                run = next_run
                state = probe.call("state")
                assert state["generation"] is None and state["unused_credit"] == 0
                assert probe.call("retrieve", key="inflight", hold=False) is None
                assert svc.poll() is None
        finally:
            (tmp_path / "resume").touch()
        assert not write.result(5)
    wait_until((tmp_path / "ended").exists)
    restart(catalog)
    live, _ = worker("reopened")
    assert live.call("state")["generation"] == first + 1
    assert live.call("retrieve", key="inflight", hold=False) is None


@pytest.mark.parametrize("stopped", [False, True])
def test_restart_counts_reported_exports_and_stopped_worker_gap(
    cluster, tmp_path, stopped
):
    _, _, worker, start_service = cluster
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    share = data["tiers"][0]["staging_size"]
    data["tiers"][0]["staging_max_bytes"] = share
    cfg.write_text(json.dumps(data))
    svc = start_service()
    old, run = worker("old")
    old.call("wait_credit", bytes=PAGE)
    assert old.call("store", key="held", value="00ab")
    assert old.call("hold_export", key="held") == "00ab"
    before = old.call("state")

    def inodes(*pids):
        return {
            line.split()[4]
            for pid in pids
            for line in Path(f"/proc/{pid}/maps").read_text().splitlines()
            if "memfd:maru-staging-" in line
        }

    initial = inodes(old.pid, svc.pid)
    assert len(initial) == 1
    if stopped:
        os.kill(old.pid, signal.SIGSTOP)
    try:
        svc.kill()
        svc.wait(10)
        began = time.monotonic()
        svc = start_service()
        if stopped:
            fresh, _ = worker("fresh")
            physical = inodes(old.pid, fresh.pid, svc.pid)
            assert len(physical) == 2 and initial <= physical
            fresh.kill()
        else:
            observed = old.call("state")["report_seq"]
            wait_until(
                lambda: old.call("state")["report_seq"] >= observed + 2, timeout=15
            )
            physical = inodes(old.pid, svc.pid)
            assert physical == initial
        elapsed = time.monotonic() - began
    finally:
        if stopped:
            os.kill(old.pid, signal.SIGCONT)
    old.call("drop_export", key="held")
    wait_until(
        lambda: (
            (s := old.call("state"))["storage_connected"]
            and s["node_epoch"] != run
            and s["node_epoch"] == s["session_node_epoch"]
        ),
        timeout=15,
    )
    after = old.call("state")
    assert (
        after["staging"] != before["staging"]
        and after["generation"] == before["generation"] + 1
    )
    assert old.call("retrieve", key="held", hold=False) == "00ab"
    assert len(inodes(old.pid, svc.pid)) == 1
    (tmp_path / "memory-interval.json").write_text(
        json.dumps(
            {
                "stopped": stopped,
                "observed_bytes": len(physical) * share,
                "cap_bytes": share,
                "elapsed_s": elapsed,
                "old_inodes": sorted(initial),
                "observed_inodes": sorted(physical),
            }
        )
    )


def test_two_service_restarts_keep_exports_by_generation(cluster, tmp_path):
    _, _, worker, start_service = cluster
    cfg = tmp_path / "node.json"
    data = json.loads(cfg.read_text())
    tier = data["tiers"][0]
    share = tier["staging_max_bytes"] = tier["staging_size"]
    cfg.write_text(json.dumps(data))

    def mappings(*processes):
        sizes = {}
        for proc in processes:
            per_process = {}
            for line in Path(f"/proc/{proc.pid}/maps").read_text().splitlines():
                if "memfd:maru-staging-" in line:
                    span, _, _, device, inode, _ = line.split(maxsplit=5)
                    first, end = (int(v, 16) for v in span.split("-"))
                    key = (device, inode)
                    per_process[key] = per_process.get(key, 0) + end - first
            for key, size in per_process.items():
                assert sizes.setdefault(key, size) == size
        return sizes

    svc = start_service()
    ranks, inodes, generations, stopped = [], [], [], []
    try:
        for i in range(3):
            rank, _ = worker(f"rank-{i}")
            ranks.append(rank)
            generations.append(rank.call("state")["generation"])
            if i == 0:
                rank.call("wait_credit", bytes=PAGE)
                assert rank.call("store", key="held", value="ba11")
            assert rank.call("hold_export", key="held") == "ba11"
            (inode,) = mappings(rank)
            inodes.append(inode)
            assert len(set(inodes)) == i + 1
            assert mappings(svc, *ranks) == dict.fromkeys(inodes, share)
            if i < 2:
                os.kill(rank.pid, signal.SIGSTOP)
                stopped.append(rank)
                svc.kill()
                svc.wait(10)
                svc = start_service()
        assert generations == list(range(generations[0], generations[0] + 3))

        for i in range(2):
            rank = ranks[i]
            os.kill(rank.pid, signal.SIGCONT)
            stopped.remove(rank)
            assert rank.call("drop_export", key="held")
            remaining = dict.fromkeys(inodes[i + 1 :], share)
            wait_until(
                lambda remaining=remaining: mappings(svc, *ranks) == remaining,
                timeout=15,
            )
        assert ranks[-1].call("drop_export", key="held")
    finally:
        for rank in stopped:
            os.kill(rank.pid, signal.SIGCONT)


if __name__ == "__main__":
    sys.exit(serve(*sys.argv[1:]))
