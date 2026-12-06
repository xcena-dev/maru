# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""File metadata, scheduling and admission with CPU-only I/O doubles."""

import collections
import errno
import fcntl
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from maru_common.node_protocol import Budgets, process_start_time
from maru_common.storage_types import Key
from maru_storage_service.drivers import ssd, ssd_alignment, ssd_fs, ssd_io
from maru_storage_service.gpu import ssd_staging
from maru_storage_service.gpu.ssd_ops import Extent, InvalidBatchError, SsdOps
from maru_storage_service.gpu.ssd_staging import Owner, StagingBusyError, StagingLedger
from maru_storage_service.ownership import NodeOwnership
from maru_storage_service.page_table import PageState
from maru_storage_service.pool_manager import PoolManager
from tests.unit.ssd_harness import PAGE, STAGING


def manager():
    return PoolManager(Budgets(STAGING, 8 * STAGING, 0, PAGE, STAGING), PAGE)


@pytest.fixture
def pool_file(monkeypatch):
    # Exercise file creation and locking; CPU tests use buffered header I/O.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        orig = os.open
        seen = []

        def buffered(name, flags, *args, **kwargs):
            if name in ("pool.data", "pool.data.init"):
                seen.append((name, flags))
                assert flags & os.O_DIRECT and flags & os.O_NOFOLLOW
                flags &= ~os.O_DIRECT
            return orig(name, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", buffered)
        monkeypatch.setattr(ssd, "check_filesystem", lambda fd: None)
        monkeypatch.setattr(
            ssd, "direct_alignment", lambda fd: ssd_alignment.DioAlignment(512, 512)
        )
        ownership = NodeOwnership(directory, "n")
        file = ssd.SsdFile(ownership)
        yield file, root, ownership, seen
        file.close()
        ownership.close()


def new_drain():
    return ssd.SsdDrain(manager(), ssd_io.SsdExecutor(1, 4))


def test_file_identity_generation_and_flock(pool_file):
    file, path, _, flags = pool_file
    stale = path / "pool.data.init"
    stale.write_bytes(b"held by an old OFD")
    with stale.open("rb") as previous:
        run = new_drain()
        first = file.start_run(str(path), "n", 2 * PAGE + 1, PAGE, run)
        assert previous.read() == b"held by an old OFD"
        assert first.info.pool_generation == 1
        assert first.info.capacity == 2 * PAGE
        assert (path / "pool.data").stat().st_mode & 0o777 == 0o600
        assert not stale.exists()
        assert any(name == "pool.data.init" and f & os.O_EXCL for name, f in flags)
        header = (path / "pool.data").read_bytes()[: first.header_size]
        other = NodeOwnership(str(path / "other"), "n")
        try:
            with pytest.raises(ssd.SsdLockError):
                ssd.SsdFile(other).start_run(
                    str(path), "n", 2 * PAGE, PAGE, new_drain()
                )
            assert (path / "pool.data").read_bytes()[: first.header_size] == header
        finally:
            other.close()
        assert not file.close()
        run.executor.stop()
        second_run = new_drain()
        second = file.start_run(str(path), "n", 2 * PAGE, PAGE, second_run)
        assert second.fd == first.fd and second.info.pool_generation == 2
        second_run.executor.stop()
        assert file.close()
        reopened = new_drain()
        third = file.start_run(str(path), "n", 2 * PAGE, PAGE, reopened)
        assert (
            third.info.pool_generation == 3
            and first.info.device_id == third.info.device_id
        )
        reopened.executor.stop()


def test_failed_generation_update_skips_ssd_on_next_run(pool_file, monkeypatch):
    file, path, _, _ = pool_file
    run = new_drain()
    assert file.start_run(str(path), "n", 2 * PAGE, PAGE, run)
    run.executor.stop()

    def fail(*args):
        raise OSError(errno.EIO, "header write")

    monkeypatch.setattr(ssd, "_write_header", fail)
    with pytest.raises(OSError):
        file.start_run(str(path), "n", 2 * PAGE, PAGE, new_drain())
    assert file.start_run(str(path), "n", 2 * PAGE, PAGE, new_drain()) is None


@pytest.mark.parametrize(
    "damage", ["magic", "uuid", "owner", "geometry", "generation", "size", "symlink"]
)
def test_mismatch_preserves_existing_file(pool_file, damage):
    file, path, _, _ = pool_file
    run = new_drain()
    first = file.start_run(str(path), "n", PAGE, PAGE, run)
    run.executor.stop()
    assert file.close()
    target = path / "pool.data"
    if damage == "symlink":
        target.rename(path / "source")
        target.symlink_to(path / "source")
    elif damage == "size":
        with target.open("ab") as stream:
            stream.write(b"x")
    else:
        index = {"magic": 0, "uuid": 12, "owner": 68, "geometry": 28, "generation": 60}[
            damage
        ]
        with target.open("r+b") as stream:
            stream.seek(index)
            stream.write(
                bytes(16 if damage == "uuid" else 8) if damage != "owner" else b"x"
            )
    before = target.read_bytes()
    with pytest.raises((ValueError, OSError)):
        file.start_run(str(path), "n", PAGE, PAGE, new_drain())
    assert target.read_bytes() == before and first.info.pool_generation == 1


@pytest.mark.parametrize("write", [False, True])
@pytest.mark.parametrize(
    "pattern", ["eintr", "aligned", "unaligned", "eof", "stalled", "enospc", "eio"]
)
def test_partial_extent(monkeypatch, write, pattern):
    responses = {
        "eintr": [-errno.EINTR, 4096],
        "aligned": [1024, 3072],
        "unaligned": [1100, 3072],
        "eof": [0],
        "stalled": [1, 1, 1],
        "enospc": [-errno.ENOSPC],
        "eio": [-errno.EIO],
    }
    calls = []
    chunks = iter(responses[pattern])
    disk = bytearray(i % 251 for i in range(PAGE))
    with ssd_alignment.aligned_buffer(PAGE, 512) as buf:
        if write:
            buf[:] = bytes(reversed(disk))

        def syscall(fd, vector, off):
            calls.append(off)
            n = next(chunks)
            if n < 0:
                raise OSError(-n, "injected")
            if write:
                disk[off : off + n] = vector[0][:n]
            else:
                vector[0][:n] = disk[off : off + n]
            return n

        monkeypatch.setattr(os, "pwritev" if write else "preadv", syscall)

        def run():
            ssd_io.transfer(
                -1, 0, buf, ssd_alignment.DioAlignment(512, 512), write=write
            )

        if pattern in ("eof", "stalled", "enospc", "eio"):
            with pytest.raises(OSError) as raised:
                run()
            assert raised.value.errno == (
                errno.ENOSPC if pattern == "enospc" else errno.EIO
            )
        else:
            run()
            assert bytes(buf) == disk
            assert calls == ([0, 0] if pattern == "eintr" else [0, 1024])


def test_device_chain_and_alignment_fallback(tmp_path, monkeypatch):
    controller = tmp_path / "nvme0"
    namespace = controller / "nvme0n2"
    partition = namespace / "nvme0n2p1"
    partition.mkdir(parents=True)
    (partition / "partition").touch()
    (controller / "transport").write_text("pcie")
    subsystems = tmp_path / "subsystems"
    subsystem = subsystems / "nvme-subsys9"
    subsystem.mkdir(parents=True)
    (subsystem / "nvme0").symlink_to(controller)
    for path in (namespace, partition):
        ssd_fs.check_device(path, subsystems)
    (controller / "transport").write_text("tcp")
    with pytest.raises(ssd_fs.SsdFsError):
        ssd_fs.check_device(partition, subsystems)
    (controller / "transport").write_text("pcie")
    (subsystem / "nvme1").symlink_to(controller)
    with pytest.raises(ssd_fs.SsdFsError):
        ssd_fs.check_device(partition, subsystems)
    monkeypatch.setattr(ssd_alignment, "_mount_info", lambda _: ("ext4", set()))
    monkeypatch.setattr(
        ssd_alignment,
        "_statx_alignment",
        lambda _: ssd_alignment.DioAlignment(512, 512),
    )
    monkeypatch.setattr(fcntl, "ioctl", lambda *_: (0x800).to_bytes(8, "little"))
    with pytest.raises(ssd_alignment.SsdAlignmentError):
        ssd_alignment.direct_alignment(-1)


def test_scheduler_write_cap_and_progress():
    executor = ssd_io.SsdExecutor(4, 64)
    observed = collections.Counter()
    two = threading.Event()
    resume = threading.Event()
    drained = threading.Event()
    lock = threading.Lock()

    def work():
        with lock:
            observed["running"] += 1
            observed["high"] = max(observed["high"], observed["running"])
            if observed["running"] == 2:
                two.set()
        assert resume.wait(3)
        with lock:
            observed["running"] -= 1

    def finished(result):
        with lock:
            observed[result] += 1
            if observed[result] == 6:
                drained.set()

    executor.start()
    try:
        jobs = collections.deque(ssd_io.Job(work, finished) for _ in range(6))
        assert executor.submit_batch(jobs, write=True, publishing=lambda: None)
        assert two.wait(3)
        read_done = threading.Event()
        assert executor.submit_batch(
            collections.deque([ssd_io.Job(lambda: None, lambda _: read_done.set())]),
            write=False,
            publishing=lambda: None,
        )
        assert read_done.wait(3)
        resume.set()
        assert drained.wait(3) and observed["high"] == 2
    finally:
        resume.set()
        executor.stop()


def test_write_after_eight_reads_and_cancel_at_dequeue():
    executor = ssd_io.SsdExecutor(1, 32)
    executor.start()
    entered, resume, done = threading.Event(), threading.Event(), threading.Event()
    order = []

    def barrier():
        entered.set()
        assert resume.wait(3)

    def enqueue(fn, write, count):
        jobs = collections.deque(ssd_io.Job(fn, lambda _: None) for _ in range(count))
        assert executor.submit_batch(jobs, write=write, publishing=lambda: None)

    try:
        enqueue(barrier, False, 1)
        assert entered.wait(3)
        enqueue(lambda: order.append("W"), True, 1)
        enqueue(lambda: order.append("R"), False, 12)
        enqueue(done.set, False, 1)
        resume.set()
        assert done.wait(3)
        assert order == ["R"] * 8 + ["W"] + ["R"] * 4
    finally:
        resume.set()
        executor.stop()


def test_no_generation_bump_until_last_callback(pool_file):
    file, path, _, _ = pool_file
    drain = new_drain()

    def start(d):
        return file.start_run(str(path), "n", PAGE, PAGE, d)

    opened = start(drain)
    entered, resume, completed = threading.Event(), threading.Event(), threading.Event()

    def callback(result):
        entered.set()
        assert resume.wait(3)
        completed.set()

    drain.executor.start()
    try:
        assert drain.executor.submit_batch(
            collections.deque([ssd_io.Job(lambda: None, callback)]),
            write=True,
            publishing=lambda: None,
        )
        assert entered.wait(3)
        drain.executor.stop()
        for _ in range(2):
            assert start(new_drain()) is None and not file.close()
        assert opened.info.pool_generation == 1
    finally:
        resume.set()
    assert completed.wait(3)
    # Synchronize on the executor's actual callback completion.
    with drain.executor._cv:
        assert drain.executor._cv.wait_for(lambda: drain.executor.drained, 3)
    new = new_drain()
    assert start(new).info.pool_generation == 2
    new.executor.stop()


def test_staging_seals_owner_sequence_and_prior_bytes():
    pm = manager()
    ledger = StagingLedger()
    owner = Owner("w", os.getpid(), process_start_time(os.getpid()))

    def attach(seq, mapped, limit=2 * STAGING, identity=owner):
        return ledger.attach(
            pm,
            identity,
            os.getpid(),
            seq,
            mapped,
            size=STAGING,
            limit=limit,
            alignment=512,
        )

    try:
        first = attach(1, {"prior": STAGING})
        assert ledger.used == 2 * STAGING
        assert fcntl.fcntl(first.fd, fcntl.F_GET_SEALS) & 7 == 7
        with pytest.raises(OSError):
            os.ftruncate(first.fd, 1)
        first.sent()
        with pytest.raises(ValueError):
            attach(2, {}, identity=Owner("w", owner.pid, owner.start + 1))
        with pytest.raises(ValueError):
            attach(1, {})
        assert not first.retired and ledger.used == 2 * STAGING
        with pytest.raises(StagingBusyError):
            attach(2, {"prior": STAGING, first.id: STAGING})
        assert first.mapping.closed and ledger.used == 2 * STAGING
        second = attach(3, {})
        assert second.id != first.id and ledger.used == STAGING
        second.sent()
        second.retire()
    finally:
        ledger.close()


@pytest.mark.parametrize("shares", [1, 2])
def test_report_rechecks_sequence_after_allocation(monkeypatch, shares):
    pm, ledger = manager(), StagingLedger()
    owner = Owner("w", os.getpid(), process_start_time(os.getpid()))
    allocated, resume = threading.Event(), threading.Event()
    create = ledger._create

    def pause(*args):
        result = create(*args)
        if result.seq == 1:
            allocated.set()
            assert resume.wait(3)
        return result

    monkeypatch.setattr(ledger, "_create", pause)

    def attach(seq):
        return ledger.attach(
            pm,
            owner,
            owner.pid,
            seq,
            {},
            size=STAGING,
            limit=shares * STAGING,
            alignment=512,
        )

    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(attach, 1)
        assert allocated.wait(3)
        second = pool.submit(attach, 2)
        try:
            if shares == 1:
                with pytest.raises(StagingBusyError, match="limit"):
                    second.result(3)
            else:
                winner = second.result(3)
                assert ledger.used == 2 * STAGING
        finally:
            resume.set()
        with pytest.raises(ValueError, match="stale"):
            first.result(3)
        if shares == 1:
            winner = attach(3)
    try:
        assert not winner.retired and ledger.used == STAGING
        winner.sent()
        winner.retire()
    finally:
        ledger.close()


@pytest.mark.parametrize("service_first", [False, True])
def test_pidfd_watch_survives_detach(service_first):
    import subprocess
    import sys
    from unittest.mock import patch

    pm, ledger = manager(), StagingLedger()
    observed = threading.Event()
    exited = ledger._exited

    def notify(key):
        exited(key)
        observed.set()

    with subprocess.Popen(
        [sys.executable, "-c", "import sys;sys.stdin.buffer.read()"],
        stdin=subprocess.PIPE,
    ) as child:
        owner = Owner("w", child.pid, process_start_time(child.pid))
        try:
            with patch.object(ledger, "_exited", notify):
                st = ledger.attach(
                    pm,
                    owner,
                    child.pid,
                    1,
                    {},
                    size=STAGING,
                    limit=STAGING,
                    alignment=512,
                )
            st.sent()
            if not service_first:
                with pm.io_lock:
                    st.jobs += 1
            st.retire()
            assert ledger.used == STAGING
            child.stdin.close()
            assert child.wait(3) == 0 and observed.wait(3)
            assert ledger.used == (0 if service_first else STAGING)
            if not service_first:
                with pm.io_lock:
                    st.jobs -= 1
                st.release_if_idle()
            assert ledger.used == 0
        finally:
            if not child.stdin.closed:
                child.stdin.close()
            ledger.close()


def test_no_plain_write_publication_and_whole_batch_rejection(service_ops):
    from dataclasses import replace

    from maru_common.storage_types import Key
    from maru_storage_service.gpu.ssd_ops import Extent

    svc, st = service_ops
    credit = svc.pm.credit(st.owner.incarnation, PAGE)[0]
    ref, loc, reason = svc.pm.write_done(
        st.owner.incarnation, credit, Key("ns", "k"), 1
    )
    assert ref is loc is None and reason
    assert svc.pm.bytes_in(PageState.CREDITED) == PAGE
    good = Extent(Key("ns", "0"), svc.sources[0], 0, PAGE)
    for bad in (
        replace(good, key=Key("other", "0")),
        replace(good, key=Key("ns", "other")),
        replace(good, location=replace(good.location, generation=999)),
        replace(good, logical_bytes=1),
    ):
        assert (
            svc.ops.submit(
                st,
                "I",
                "ns",
                (good, replace(bad, staging_offset=PAGE)),
                write=False,
                deadline=1,
                done=lambda _: None,
            )
            == "REJECTED"
        )
        assert not svc.pm.io_ref_count and not st.pages
    svc.pm.quarantine_holder(st.owner.incarnation)
    assert not svc.pm.pages_in(svc.info.pool_id, PageState.CREDITED)


@pytest.fixture
def service_ops():
    from tests.unit.ssd_harness import Service

    with tempfile.TemporaryDirectory() as directory:
        svc = Service(Path(directory) / "s")
        owner = Owner("w", os.getpid(), process_start_time(os.getpid()))
        st = svc.ledger.attach(
            svc.pm, owner, owner.pid, 1, {}, size=STAGING, limit=STAGING, alignment=512
        )
        st.sent()
        try:
            yield svc, st
        finally:
            st.retire()
            svc.shutdown()


def test_queue_deadline_skips_io_and_limits_survive_completion(
    service_ops, monkeypatch
):
    from maru_common.storage_types import Key
    from maru_storage_service.gpu.ssd_ops import Extent

    svc, st = service_ops
    svc.ops.instance_max_bytes = PAGE
    ran = []
    monkeypatch.setattr(
        "maru_storage_service.gpu.ssd_ops.transfer", lambda *_args, **_kw: ran.append(1)
    )
    saved = []
    finished = threading.Event()

    def cb(batch):
        saved.append(batch)
        finished.set()

    def post():
        return svc.ops.submit(
            st,
            "I",
            "ns",
            [Extent(Key("ns", "0"), svc.sources[0], 0, PAGE)],
            write=False,
            deadline=0,
            done=cb,
        )

    assert post() == "OK" and finished.wait(3)
    assert not ran and saved[0].results == [ssd_io.Result.CANCELLED]
    assert post() == "BUSY"
    saved[0].release()
    finished.clear()
    assert post() == "OK" and finished.wait(3)
    saved[1].release()


@pytest.mark.parametrize("result", [errno.EIO, errno.ENOSPC, "drain"])
def test_pwritev_error_frees_only_unpublished_slot(service_ops, monkeypatch, result):
    svc, st = service_ops
    ready = svc.pm.pages_in(svc.info.pool_id, PageState.READY)
    free = svc.pm.bytes_in(PageState.FREE)
    loc = svc.pm.credit(st.owner.incarnation, PAGE)[0]
    received = []
    finished = threading.Event()
    resume = threading.Event()
    calls = []

    def fail(*_):
        calls.append(1)
        raise OSError(result, "injected")

    def done(batch):
        received.extend(batch.results)
        batch.release()
        finished.set()

    monkeypatch.setattr(os, "pwritev", fail)
    if result == "drain":
        running = threading.Barrier(3)

        def block():
            running.wait(3)
            assert resume.wait(3)

        jobs = collections.deque(ssd_io.Job(block, lambda _: None) for _ in range(2))
        assert svc.executor.submit_batch(jobs, write=True, publishing=lambda: None)
        running.wait(3)
    try:
        item = Extent(Key("ns", "new"), loc, 0, 1)
        assert (
            svc.ops.submit(st, "I", "ns", [item], write=True, deadline=None, done=done)
            == "OK"
        )
        if result == "drain":
            svc.ops.stop()
        assert finished.wait(3)
        assert received == ["CANCELLED" if result == "drain" else "ERR"]
        assert len(calls) == (0 if result == "drain" else 1)
        assert svc.pm.bytes_in(PageState.FREE) == free
        assert svc.pm.bytes_in(PageState.PENDING) == svc.pm.io_ref_count == 0
        assert svc.pm.pages_in(svc.info.pool_id, PageState.READY) == ready
    finally:
        resume.set()


@pytest.mark.parametrize("wrong", ["namespace", "holder"])
def test_ssd_write_checks_namespace_and_holder(service_ops, wrong):
    svc, st = service_ops
    holder = "other" if wrong == "holder" else st.owner.incarnation
    credit = svc.pm.credit(holder, PAGE)[0]
    key = Key("other" if wrong == "namespace" else "ns", "k")
    status = svc.ops.submit(
        st,
        "I",
        "ns",
        [Extent(key, credit, 0, 1)],
        write=True,
        deadline=None,
        done=lambda _: None,
    )
    assert status == "REJECTED"
    assert svc.pm.check_credit(holder, credit)[0] is not None
    assert not svc.pm.io_ref_count and not st.pages


def test_retire_and_accept_are_atomic(service_ops, monkeypatch):
    svc, st = service_ops
    lock = svc.pm.io_lock
    attempted = threading.Event()
    finished = threading.Event()
    retiring = threading.Thread(target=st.retire)

    @contextmanager
    def observed_lock(_):
        if threading.current_thread() is retiring:
            attempted.set()
        with lock:
            yield

    monkeypatch.setattr(PoolManager, "io_lock", property(observed_lock))
    item = Extent(Key("ns", "0"), svc.sources[0], 0, PAGE)

    def done(batch):
        batch.release()
        finished.set()

    def submit():
        return svc.ops.submit(st, "I", "ns", [item], write=False, deadline=0, done=done)

    with lock:
        retiring.start()
        assert attempted.wait(3)
        assert submit() == "OK"
    retiring.join(3)
    assert finished.wait(3) and not retiring.is_alive()
    with pytest.raises(InvalidBatchError, match="stale"):
        submit()


@pytest.mark.parametrize("wrong", ["pid", "start"])
def test_report_needs_identity_match_first(wrong):
    ledger = StagingLedger()
    pm, pid = manager(), os.getpid()
    owner = Owner("w", pid, process_start_time(pid) + (wrong == "start"))
    try:
        with pytest.raises(ValueError, match="identity"):
            ledger.attach(
                pm,
                owner,
                pid + (wrong == "pid"),
                1,
                {"prior": PAGE},
                size=STAGING,
                limit=2 * STAGING,
                alignment=512,
            )
        assert not ledger.used and not ledger._owners
    finally:
        ledger.close()


def test_caps_count_items_and_page_bytes_across_old_connections(
    service_ops, monkeypatch
):
    svc, st = service_ops
    credits = svc.pm.credit(st.owner.incarnation, STAGING)
    items = [
        Extent(Key("ns", str(i)), loc, i * PAGE, 1) for i, loc in enumerate(credits)
    ]
    entered, resume, finished = threading.Event(), threading.Event(), threading.Event()
    saved = []

    def block(*args, **kwargs):
        entered.set()
        assert resume.wait(3)

    def done(batch):
        saved.append(batch)
        finished.set()

    monkeypatch.setattr("maru_storage_service.gpu.ssd_ops.transfer", block)
    assert len(items) * PAGE == st.size
    assert (
        svc.ops.submit(st, "I", "ns", items, write=True, deadline=None, done=done)
        == "OK"
    )
    try:
        assert entered.wait(3)
        new = svc.ledger.attach(
            svc.pm,
            st.owner,
            st.owner.pid,
            2,
            {st.id: STAGING},
            size=STAGING,
            limit=2 * STAGING,
            alignment=512,
        )
        new.sent()
        read = Extent(Key("ns", "0"), svc.sources[0], 0, PAGE)

        def submit():
            return svc.ops.submit(
                new, "I", "ns", [read], write=False, deadline=0, done=done
            )

        try:
            assert st.retired and submit() == "BUSY"
            resume.set()
            assert finished.wait(3) and submit() == "BUSY"
            saved[0].release()
            finished.clear()
            assert submit() == "OK" and finished.wait(3)
            saved[1].release()
        finally:
            new.retire()
    finally:
        resume.set()


def test_hidden_cgroup_uses_memavailable(tmp_path, monkeypatch, caplog):
    pid, pm, ledger = os.getpid(), manager(), StagingLedger()
    owner = Owner("w", pid, process_start_time(pid))
    proc = tmp_path / "proc/self/cgroup"
    proc.parent.mkdir(parents=True)
    proc.write_text("0::/hidden/member\n")
    monkeypatch.setattr(ssd_staging, "Path", lambda p: tmp_path / p.lstrip("/"))
    available = {"MemAvailable": STAGING - 1}
    monkeypatch.setattr(ssd_staging, "_meminfo", lambda: available)
    ssd_staging._warn_missing_cgroup.cache_clear()

    def attach(seq):
        return ledger.attach(
            pm, owner, pid, seq, {}, size=STAGING, limit=STAGING, alignment=512
        )

    try:
        with pytest.raises(StagingBusyError, match="insufficient"):
            attach(1)
        available["MemAvailable"] = STAGING
        st = attach(2)
        assert ledger.used == STAGING
        st.sent()
        st.retire()
        assert caplog.text.count("using MemAvailable") == 1

        parent = tmp_path / "sys/fs/cgroup/hidden"
        (parent / "member").mkdir(parents=True)
        (parent / "memory.max").write_text(str(STAGING))
        (parent / "memory.current").write_text("1")
        with pytest.raises(StagingBusyError, match="insufficient"):
            attach(3)
    finally:
        ssd_staging._warn_missing_cgroup.cache_clear()
        ledger.close()


@pytest.mark.parametrize("override,limit", [(None, 8), (3, 3)])
def test_executor_admits_only_whole_batches_within_depth(override, limit):
    executor = ssd_io.SsdExecutor(2, override)
    executor.start()
    resume = threading.Event()
    job = ssd_io.Job(lambda: resume.wait(3), lambda _: None)
    try:
        assert executor.has_room(limit)
        assert executor.submit_batch(
            collections.deque([job] * (limit - 1)), write=False, publishing=lambda: None
        )
        assert executor.has_room(1) and not executor.has_room(2)
        refused = collections.deque([job] * 2)
        assert not executor.submit_batch(
            refused, write=False, publishing=lambda: pytest.fail("published")
        )
        assert len(refused) == 2 and executor.live == limit - 1
    finally:
        resume.set()
        executor.stop()


def test_writes_use_available_lanes_under_read_load():
    executor = ssd_io.SsdExecutor(4)
    executor.start()
    started = threading.Barrier(5)
    release_one, release_all = threading.Event(), threading.Event()
    first = []

    def block(gate):
        started.wait(3)
        assert gate.wait(3)

    def submit(callbacks, write=False):
        jobs = collections.deque(ssd_io.Job(fn, lambda _: None) for fn in callbacks)
        assert executor.submit_batch(jobs, write=write, publishing=lambda: None)

    chosen = threading.Event()

    def record(kind):
        first.append(kind)
        chosen.set()

    try:
        submit([lambda: block(release_one)] + [lambda: block(release_all)] * 3)
        started.wait(3)
        submit([lambda: record("read")])
        submit([lambda: record("write")], write=True)
        release_one.set()
        assert chosen.wait(3) and first[0] == "write"
    finally:
        release_all.set()
        release_one.set()
        executor.stop()


def test_submit_batch_is_single_append_marked_before():
    executor = ssd_io.SsdExecutor(1, 8)
    executor.start()
    entered, resume = threading.Event(), threading.Event()
    finished = threading.Semaphore(0)

    def block():
        entered.set()
        assert resume.wait(3)

    def submit(write):
        queue = executor._writes if write else executor._reads
        before = list(queue)
        jobs = collections.deque(
            ssd_io.Job(lambda: None, lambda _: finished.release()) for _ in range(3)
        )
        seen = []

        def publishing():
            queued = (*executor._reads, *executor._writes)
            seen.append(executor._cv._is_owned() and all(b is not jobs for b in queued))

        assert executor.submit_batch(jobs, write=write, publishing=publishing)
        assert seen == [True] and len(jobs) == 3
        assert len(queue) == len(before) + 1 and queue[-1] is jobs
        assert all(a is b for a, b in zip(before, list(queue)[:-1], strict=True))

    try:
        assert executor.submit_batch(
            collections.deque([ssd_io.Job(block, lambda _: None)]),
            write=False,
            publishing=lambda: None,
        )
        assert entered.wait(3)
        submit(write=False)
        submit(write=True)
    finally:
        resume.set()
    try:
        assert all(finished.acquire(timeout=3) for _ in range(6))
    finally:
        executor.stop()


class HeldLock:
    """An RLock; the next acquisition by a held thread name waits for its go event."""

    def __init__(self):
        self._lock = threading.RLock()
        self._holds = {}
        self.threads = {}
        self.idle = threading.Event()

    def hold(self, name):
        arrived, go = threading.Event(), threading.Event()
        self._holds[name] = (arrived, go)
        return arrived, go

    def _gate(self):
        thread = threading.current_thread()
        gate = self._holds.pop(thread.name, None)
        if gate:
            self.threads[thread.name] = thread
            gate[0].set()
            assert gate[1].wait(3)

    def acquire(self, blocking=True, timeout=-1):
        self._gate()
        return self._lock.acquire(blocking, timeout)

    __enter__ = acquire

    def release(self):
        self._lock.release()

    def __exit__(self, *exc):
        self._lock.release()

    def _is_owned(self):
        return self._lock._is_owned()

    def _release_save(self):
        if threading.current_thread().name.startswith("ssd-io-"):
            self.idle.set()
        return self._lock._release_save()

    def _acquire_restore(self, state):
        self._gate()
        self._lock._acquire_restore(state)


@pytest.mark.parametrize("first", ["cancel", "dequeue"])
def test_cancel_and_dequeue_are_exclusive(service_ops, monkeypatch, first):
    svc, st = service_ops
    executor = ssd_io.SsdExecutor(1, 4)
    lock = HeldLock()
    executor._cv = threading.Condition(lock)
    ops = SsdOps(svc.ops.file, ssd.SsdDrain(svc.pm, executor), 16 * PAGE)
    finish = Mock(wraps=ops._finish)
    monkeypatch.setattr(ops, "_finish", finish)
    running, resume, done = threading.Event(), threading.Event(), threading.Event()
    batches = []

    def transfer(*args, **kwargs):
        running.set()
        assert resume.wait(3)

    def answered(batch):
        batches.append(batch)
        batch.release()
        done.set()

    monkeypatch.setattr("maru_storage_service.gpu.ssd_ops.transfer", transfer)
    executor.start()
    assert lock.idle.wait(3)
    # The worker is woken for the job and waits at the executor lock.
    worker_arrived, worker_go = lock.hold("ssd-io-0")
    item = Extent(Key("ns", "0"), svc.sources[0], 0, PAGE)
    deadline = time.monotonic() + 30
    try:
        assert (
            ops.submit(
                st, "I", "ns", [item], write=False, deadline=deadline, done=answered
            )
            == "OK"
        )
        assert worker_arrived.wait(3)
        if first == "cancel":
            ops.stop()
            worker_go.set()
        else:
            stopper_arrived, stopper_go = lock.hold("stopper")
            stopper = threading.Thread(target=ops.stop, name="stopper")
            stopper.start()
            assert stopper_arrived.wait(3)
            worker_go.set()
            assert running.wait(3)
            stopper_go.set()
            stopper.join(3)
            assert not stopper.is_alive()
            resume.set()
        worker = lock.threads["ssd-io-0"]
        worker.join(3)
        assert running.is_set() == (first == "dequeue")
        assert not worker.is_alive() and done.wait(3)
    finally:
        worker_go.set()
        resume.set()
    expected = ssd_io.Result.CANCELLED if first == "cancel" else ssd_io.Result.DONE
    assert [c.args[-1] for c in finish.call_args_list] == [expected]
    assert [b.results for b in batches] == [[expected]] and executor.drained
    assert svc.pm.io_ref_count == 0 and not st.pages and not st.jobs
