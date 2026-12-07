# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""File metadata, scheduling and admission with CPU-only I/O doubles."""

import collections
import ctypes
import errno
import fcntl
import io
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import types
import uuid
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import Mock

import pytest

from maru_common.memfd import F_GET_SEALS, SIZE_SEALS
from maru_common.node_protocol import Budgets, process_start_time
from maru_common.storage_types import Key
from maru_storage_service.drivers import ssd, ssd_alignment, ssd_fs, ssd_io
from maru_storage_service.gpu import ssd_staging
from maru_storage_service.gpu.ssd_ops import Extent, InvalidBatchError, SsdOps
from maru_storage_service.gpu.ssd_staging import Owner, StagingBusyError, StagingLedger
from maru_storage_service.ownership import NodeOwnership
from maru_storage_service.page_table import PageState
from maru_storage_service.pool_manager import PoolManager
from tests.unit.ms_node_helpers import wait_until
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
    "pattern",
    ["eintr", "aligned", "unaligned", "eof", "stalled", "enospc", "eio", "part_eio"],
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
        "part_eio": [1024, -errno.EIO],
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

        if pattern in ("eof", "stalled", "enospc", "eio", "part_eio"):
            with pytest.raises(OSError) as raised:
                run()
            assert raised.value.errno == (
                errno.ENOSPC if pattern == "enospc" else errno.EIO
            )
            assert pattern != "part_eio" or calls == [0, 1024]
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


MAGIC = {"ext2": 0xEF53, "ext3": 0xEF53, "ext4": 0xEF53, "xfs": 0x58465342}


@pytest.fixture
def host(monkeypatch, tmp_path):
    """Fake /proc mounts, fstatfs, statx, inode ioctls and sysfs for any fd.

    statx: (mem, off) answers DIOALIGN, None omits it, an int fails with
    that errno. dioinfo: (mem, off, max) or an errno; None must not be asked.
    """
    state = types.SimpleNamespace(
        kind="ext4",
        options="rw,data=ordered",
        magic=None,
        statx=None,
        btime=None,
        flags=0,
        dioinfo=None,
        sys=tmp_path / "sysroot",
    )
    real_open = open

    def fake_open(path, *args, **kwargs):
        if str(path).startswith("/proc/self/fdinfo/"):
            return io.StringIO("pos:\t0\nflags:\t02100002\nmnt_id:\t42\n")
        if path == "/proc/self/mountinfo":
            lines = ["4 1 0:20 / /proc rw - proc proc rw\n"]
            if state.kind:
                lines.append(
                    f"42 4 259:1 / /mnt rw - {state.kind} /dev/nvme0n1p1 {state.options}\n"
                )
            return io.StringIO("".join(lines))
        return real_open(path, *args, **kwargs)

    def fstatfs(fd, buf):
        magic = MAGIC.get(state.kind, 0) if state.magic is None else state.magic
        ctypes.c_long.from_buffer(buf).value = magic
        return 0

    def statx(fd, path, flags, mask, buf):
        if isinstance(state.statx, int):
            ctypes.set_errno(state.statx)
            return -1
        got = 0
        if state.statx and mask & ssd_alignment._STATX_DIOALIGN:
            got |= ssd_alignment._STATX_DIOALIGN
            struct.pack_into("=II", buf, 0x98, *state.statx)
        if state.btime and mask & 0x800:
            got |= 0x800
            struct.pack_into("=qI", buf, 80, *state.btime)
        struct.pack_into("=I", buf, 0, got)
        return 0

    def ioctl(fd, request, arg):
        if request == ssd_alignment._FS_IOC_GETFLAGS:
            return struct.pack("=I", state.flags).ljust(len(arg), b"\0")
        assert request == ssd_alignment._XFS_IOC_DIOINFO and state.dioinfo
        if isinstance(state.dioinfo, int):
            raise OSError(state.dioinfo, os.strerror(state.dioinfo))
        return struct.pack("=III", *state.dioinfo)

    def sys_path(name):
        name = str(name)
        return Path(f"{state.sys}{name}" if name.startswith("/sys/") else name)

    state.libc = types.SimpleNamespace(fstatfs=fstatfs, statx=statx)
    monkeypatch.setattr(ssd_alignment, "open", fake_open, raising=False)
    monkeypatch.setattr(ssd_alignment, "_LIBC", state.libc)
    monkeypatch.setattr(ssd_fs, "_LIBC", state.libc)
    monkeypatch.setattr(ssd_fs, "Path", sys_path)
    monkeypatch.setattr(fcntl, "ioctl", ioctl)
    monkeypatch.setattr(os, "fstatvfs", lambda fd: types.SimpleNamespace(f_bsize=8192))
    return state


def nvme_sysfs(root, dev):
    """One partition of a single-controller PCIe NVMe subsystem."""
    controller = root / "sys/devices/pci0000:00/0000:00:01.0/nvme/nvme0"
    partition = controller / "nvme0n1/nvme0n1p1"
    partition.mkdir(parents=True)
    (partition / "partition").write_text("1\n")
    (controller / "transport").write_text("pcie\n")
    entry = root / f"sys/dev/block/{os.major(dev)}:{os.minor(dev)}"
    entry.parent.mkdir(parents=True)
    entry.symlink_to(partition)
    subsystem = root / "sys/class/nvme-subsystem/nvme-subsys0"
    subsystem.mkdir(parents=True)
    (subsystem / "nvme0").symlink_to(controller)
    return entry, controller, subsystem


@pytest.fixture
def dir_fd(host, tmp_path):
    """A directory fd whose device is a PCIe NVMe partition in the fake sysfs."""
    fd = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    nvme_sysfs(host.sys, os.fstat(fd).st_dev)
    yield fd
    os.close(fd)


XFS_LIMITS = (256, 4096, 1 << 20)


@pytest.mark.parametrize(
    "kind,statx,dioinfo,expected",
    [
        pytest.param("xfs", (512, 4096), None, (512, 4096), id="statx-xfs"),
        pytest.param("ext4", (4096, 512), None, (4096, 512), id="statx-ext4"),
        pytest.param("xfs", None, XFS_LIMITS, (256, 4096), id="no-dioalign-mask"),
        pytest.param("xfs", "absent", XFS_LIMITS, (256, 4096), id="no-statx"),
        pytest.param("xfs", errno.ENOSYS, XFS_LIMITS, (256, 4096), id="statx-enosys"),
        pytest.param("xfs", errno.EINVAL, XFS_LIMITS, (256, 4096), id="statx-einval"),
        pytest.param("ext4", None, errno.ENOTTY, (8192, 8192), id="ext4-block"),
        pytest.param(
            "ext4", None, errno.EOPNOTSUPP, (8192, 8192), id="ext4-eopnotsupp"
        ),
        pytest.param("xfs", None, errno.ENOTTY, "refused", id="enotty-not-ext4"),
        pytest.param("btrfs", None, errno.ENOTTY, "refused", id="enotty-btrfs"),
        pytest.param("ext4", None, errno.EIO, "refused", id="dioinfo-eio"),
        pytest.param("xfs", None, (512, 4096, 2048), "refused", id="max-below-offset"),
        pytest.param("xfs", (3000, 512), None, "refused", id="not-power-of-two"),
        pytest.param("xfs", None, (512, 2 << 20, 4 << 20), "refused", id="over-1mib"),
        pytest.param("xfs", errno.EIO, None, "error", id="statx-eio"),
    ],
)
def test_direct_alignment_detection(host, kind, statx, dioinfo, expected):
    host.kind, host.statx, host.dioinfo = kind, statx, dioinfo
    if statx == "absent":
        host.statx = None
        del host.libc.statx
    if expected == "refused":
        with pytest.raises(ssd_alignment.SsdAlignmentError):
            ssd_alignment.direct_alignment(-1)
    elif expected == "error":
        with pytest.raises(OSError) as raised:
            ssd_alignment.direct_alignment(-1)
        assert raised.value.errno == errno.EIO
    else:
        found = ssd_alignment.direct_alignment(-1)
        assert found == ssd_alignment.DioAlignment(*expected)


@pytest.mark.parametrize(
    "options,flags",
    [
        ("rw,relatime,data=journal", 0),
        ("rw", 0x00004000),  # journal data
        ("rw", 0x00100000),  # verity
        ("rw", 0x10000000),  # inline data
    ],
)
def test_ext4_buffered_files_refused_even_with_statx(host, options, flags):
    host.statx = (512, 4096)
    found = ssd_alignment.direct_alignment(-1)
    assert found == ssd_alignment.DioAlignment(512, 4096)
    host.options, host.flags = options, flags
    with pytest.raises(ssd_alignment.SsdAlignmentError, match="direct I/O"):
        ssd_alignment.direct_alignment(-1)


def test_ext2_ext3_rejected_by_mount_type(host, dir_fd):
    for kind in ("ext4", "xfs"):
        host.kind = kind
        ssd_fs.check_filesystem(dir_fd)
    for kind in ("ext2", "ext3"):
        host.kind = kind
        with pytest.raises(ssd_fs.SsdFsError, match=f"found {kind}"):
            ssd_fs.check_filesystem(dir_fd)


@pytest.mark.parametrize(
    "kind,magic",
    [
        ("nfs4", 0x6969),
        ("fuse.sshfs", 0x65735546),
        ("tmpfs", 0x01021994),
        ("overlay", 0x794C7630),
        ("btrfs", 0x9123683E),
        ("ext4", MAGIC["xfs"]),
        ("xfs", MAGIC["ext4"]),
        (None, MAGIC["ext4"]),  # no mount entry for the fd
    ],
)
def test_refuses_non_ext4_xfs(host, dir_fd, kind, magic):
    ssd_fs.check_filesystem(dir_fd)
    host.kind, host.magic = kind, magic
    with pytest.raises(ssd_fs.SsdFsError, match=f"found {kind}"):
        ssd_fs.check_filesystem(dir_fd)


@pytest.mark.parametrize(
    "chain",
    [
        "virtual/block/dm-0",
        "virtual/block/md0",
        "virtual/block/loop0",
        "pci0000:00/0000:00:17.0/ata1/host0/target0:0:0/0:0:0:0/block/sda",
        "pci0000:00/0000:00:17.0/ata1/host0/target0:0:0/0:0:0:0/block/sda/sda1",
        "pci0000:00/0000:00:04.0/virtio1/block/vda",
        "virtual/block/nbd0",
        "virtual/block/rbd0",
        "virtual/block/drbd0",
        "virtual/block/zram0",
    ],
)
def test_refuses_dm_md_loop_sd_vd_nbd_rbd(tmp_path, chain):
    entry, _, subsystem = nvme_sysfs(tmp_path, os.makedev(259, 1))
    ssd_fs.check_device(entry, subsystem.parent)
    block = tmp_path / "sys/devices" / chain
    block.mkdir(parents=True)
    if block.name == "sda1":
        (block / "partition").write_text("1\n")
    other = entry.with_name("8:1")
    other.symlink_to(block)
    name = block.parent.name if block.name == "sda1" else block.name
    with pytest.raises(ssd_fs.SsdFsError, match=f"/{name}: expected an NVMe namespace"):
        ssd_fs.check_device(other, subsystem.parent)


@pytest.mark.parametrize(
    "damage", [None, "device_entry", "transport", "dangling", "unreadable"]
)
def test_unreadable_sysfs_is_refused(pool_file, host, monkeypatch, damage):
    file, path, _, _ = pool_file
    monkeypatch.setattr(ssd, "check_filesystem", ssd_fs.check_filesystem)
    entry, controller, subsystem = nvme_sysfs(host.sys, path.stat().st_dev)
    if damage == "device_entry":
        entry.unlink()
    elif damage == "transport":
        (controller / "transport").unlink()
    elif damage == "dangling":
        (subsystem / "nvme0").unlink()
        (subsystem / "nvme0").symlink_to(controller.with_name("nvme9"))
    elif damage == "unreadable":
        iterdir = Path.iterdir

        def denied(self):
            if self == subsystem:
                raise PermissionError(errno.EACCES, "denied", str(self))
            return iterdir(self)

        monkeypatch.setattr(Path, "iterdir", denied)
    run = new_drain()
    if damage is None:
        assert file.start_run(str(path), "n", 2 * PAGE, PAGE, run)
        run.executor.stop()
        return
    with pytest.raises(OSError):
        file.start_run(str(path), "n", 2 * PAGE, PAGE, run)
    assert not (path / "pool.data").exists()
    assert not (path / "pool.data.init").exists()


def test_device_id_names_uuid_inode_and_birth_time(pool_file, host):
    file, path, _, _ = pool_file
    host.btime = (1_700_000_000, 123)
    target = path / "pool.data"

    def start():
        run = new_drain()
        opened = file.start_run(str(path), "n", 2 * PAGE, PAGE, run)
        run.executor.stop()
        st = target.stat()
        identity = uuid.UUID(bytes=target.read_bytes()[12:28])
        btime = 1_700_000_000_000_000_123
        assert identity.int
        assert opened.info.device_id == f"{identity}@{st.st_dev}:{st.st_ino}:{btime}"
        return opened.info.device_id

    first = start()
    assert file.close()
    shutil.copyfile(target, path / "copy")
    os.replace(path / "copy", target)
    second = start()
    assert second != first and second.split("@")[0] == first.split("@")[0]
    host.btime = None
    assert ssd_fs.birth_time(-1) == "-"
    host.statx = errno.EBADF
    assert ssd_fs.birth_time(-1) == "-"
    del host.libc.statx
    assert ssd_fs.birth_time(-1) == "-"


@pytest.mark.parametrize("memory,offset", [(8192, 512), (512, 8192)])
def test_page_size_must_be_multiple_of_dio_step(pool_file, monkeypatch, memory, offset):
    file, path, _, _ = pool_file
    alignment = ssd_alignment.DioAlignment(memory, offset)
    monkeypatch.setattr(ssd, "direct_alignment", lambda fd: alignment)
    with pytest.raises(ValueError, match="unaligned SSD page size"):
        file.start_run(str(path), "n", 4 * PAGE, PAGE, new_drain())
    assert not (path / "pool.data").exists()
    assert not (path / "pool.data.init").exists()
    run = new_drain()
    created = file.start_run(str(path), "n", 4 * PAGE, 2 * PAGE, run)
    assert created.header_size == 2 * PAGE
    run.executor.stop()


LOCK_PROBE = """
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print("free")
except BlockingIOError:
    print("held")
fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
"""


def probe_lock(target):
    """flock state seen by another process; its POSIX lock must succeed."""
    return subprocess.run(
        [sys.executable, "-c", LOCK_PROBE, str(target)],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    ).stdout.strip()


def test_lock_is_bsd_flock(pool_file):
    file, path, _, _ = pool_file
    run = new_drain()
    file.start_run(str(path), "n", 2 * PAGE, PAGE, run)
    target = path / "pool.data"
    # Closing another fd drops this process's POSIX locks, never its flock.
    with target.open("r+b") as other:
        fcntl.lockf(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert probe_lock(target) == "held"
    run.executor.stop()
    assert file.close()
    assert probe_lock(target) == "free"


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
        assert fcntl.fcntl(first.fd, F_GET_SEALS) & SIZE_SEALS == SIZE_SEALS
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


@pytest.mark.parametrize("result", [errno.EIO, errno.ENOSPC, "partial", "drain"])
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
        if result == "partial":
            # Part of the extent is written before the device fails.
            if len(calls) == 1:
                return 1024
            raise OSError(errno.EIO, "injected")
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
        item = Extent(Key("ns", "new"), loc, 0, PAGE if result == "partial" else 1)
        assert (
            svc.ops.submit(st, "I", "ns", [item], write=True, deadline=None, done=done)
            == "OK"
        )
        if result == "drain":
            svc.ops.stop()
        assert finished.wait(3)
        assert received == ["CANCELLED" if result == "drain" else "ERR"]
        assert len(calls) == {"drain": 0, "partial": 2}.get(result, 1)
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
    caplog.set_level("WARNING", logger="maru_storage_service.gpu.ssd_staging")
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

    def locked(self):  # read by threading.Condition from Python 3.14
        return self._lock.locked()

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


def test_ledger_counts_live_and_retired():
    pid, pm, ledger = os.getpid(), manager(), StagingLedger()
    owner = Owner("w", pid, process_start_time(pid))

    def attach(seq, mapped):
        return ledger.attach(
            pm, owner, pid, seq, mapped, size=STAGING, limit=3 * STAGING, alignment=512
        )

    def counts():
        stats = ledger.stats()
        parts = tuple(
            stats[f"ssd_staging_{name}_bytes"]
            for name in ("live", "retired", "prior_process")
        )
        assert sum(parts) == ledger.used
        return parts

    try:
        st = attach(1, {"prior": STAGING})
        assert counts() == (STAGING, 0, STAGING)
        st.sent()
        with pm.io_lock:
            st.jobs += 1
        st.retire()
        assert counts() == (0, STAGING, STAGING)
        with pm.io_lock:
            st.jobs -= 1
        st.release_if_idle()
        # The service released it; the worker still maps it until a report.
        assert st.mapping.closed and counts() == (0, STAGING, STAGING)
        second = attach(2, {"prior": STAGING})
        assert counts() == (STAGING, 0, STAGING)
        second.sent()
        third = attach(3, {})
        assert second.mapping.closed and counts() == (STAGING, 0, 0)
        third.sent()
        third.retire()
    finally:
        ledger.close()


@pytest.mark.parametrize("end", ["report", "exit"])
def test_no_time_based_return(monkeypatch, end):
    import subprocess
    import sys

    pm, ledger = manager(), StagingLedger()
    offset = [0.0]
    monotonic, wall = time.monotonic, time.time
    monkeypatch.setattr(time, "monotonic", lambda: monotonic() + offset[0])
    monkeypatch.setattr(time, "time", lambda: wall() + offset[0])

    with subprocess.Popen(
        [sys.executable, "-c", "import sys;sys.stdin.buffer.read()"],
        stdin=subprocess.PIPE,
    ) as child:
        owner = Owner("w", child.pid, process_start_time(child.pid))

        def attach(seq, mapped):
            return ledger.attach(
                pm,
                owner,
                child.pid,
                seq,
                mapped,
                size=STAGING,
                limit=STAGING,
                alignment=512,
            )

        try:
            st = attach(1, {})
            st.sent()
            with pm.io_lock:
                st.jobs += 1
            st.retire()
            exported = {st.id: STAGING}
            for seq in (2, 3):
                offset[0] += 3600  # far past any timeout_s
                with pytest.raises(StagingBusyError, match="retired_export"):
                    attach(seq, exported)
                assert ledger.used == STAGING
                if seq == 2:
                    with pm.io_lock:
                        st.jobs -= 1
                    st.release_if_idle()
                    assert st.mapping.closed
            offset[0] += 3600
            assert ledger.used == STAGING
            if end == "report":
                new = attach(4, {})
                assert new.id != st.id and ledger.used == STAGING
                new.sent()
                new.retire()
            else:
                child.stdin.close()
                assert child.wait(3) == 0
                wait_until(lambda: not ledger.used, timeout=3)
        finally:
            if not child.stdin.closed:
                child.stdin.close()
            ledger.close()


def test_allocations_are_serialized(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from maru_storage_service.gpu.ssd_staging import Staging

    pid, pm, ledger = os.getpid(), manager(), StagingLedger()
    available = [STAGING]  # room for one share
    monkeypatch.setattr(ssd_staging, "available_memory", lambda: available[0])
    entered, resume, waiting = threading.Event(), threading.Event(), threading.Event()
    fallocate = os.posix_fallocate

    def allocate(fd, offset, size):
        if not entered.is_set():
            entered.set()
            assert resume.wait(3)
        fallocate(fd, offset, size)
        available[0] -= size

    lock = ledger._allocate

    class Observed:
        def __enter__(self):
            if entered.is_set():
                waiting.set()
            lock.acquire()

        def __exit__(self, *exc):
            lock.release()

    monkeypatch.setattr(os, "posix_fallocate", allocate)
    monkeypatch.setattr(ledger, "_allocate", Observed())

    def attach(incarnation):
        owner = Owner(incarnation, pid, process_start_time(pid))
        return ledger.attach(
            pm, owner, pid, 1, {}, size=STAGING, limit=2 * STAGING, alignment=512
        )

    outcomes = []
    try:
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(attach, "a")
            assert entered.wait(3)
            second = pool.submit(attach, "b")
            try:
                wait_until(lambda: waiting.is_set() or second.done(), timeout=3)
            finally:
                resume.set()
            for future in (first, second):
                try:
                    outcomes.append(future.result(3))
                except StagingBusyError as exc:
                    outcomes.append(exc)
        (won,) = [o for o in outcomes if isinstance(o, Staging)]
        (lost,) = [o for o in outcomes if isinstance(o, StagingBusyError)]
        assert "insufficient" in str(lost) and ledger.used == STAGING
        won.sent()
        won.retire()
    finally:
        resume.set()
        ledger.close()


def test_stalled_write_stops_credit(service_ops, monkeypatch):
    from types import SimpleNamespace

    from maru_storage_service import pool_manager

    svc, st = service_ops
    now = [100.0]
    monkeypatch.setattr(pool_manager, "time", SimpleNamespace(monotonic=lambda: now[0]))
    loc = svc.pm.credit(st.owner.incarnation, PAGE)[0]
    entered, resume, finished = threading.Event(), threading.Event(), threading.Event()
    results = []

    def held(*args, **kwargs):
        entered.set()
        assert resume.wait(3)

    def done(batch):
        results.extend(batch.results)
        batch.release()
        finished.set()

    monkeypatch.setattr("maru_storage_service.gpu.ssd_ops.transfer", held)
    item = Extent(Key("ns", "new"), loc, 0, 1)
    try:
        assert (
            svc.ops.submit(st, "I", "ns", [item], write=True, deadline=None, done=done)
            == "OK"
        )
        assert entered.wait(3)
        now[0] += 29.9
        assert len(svc.pm.credit("other", PAGE)) == 1
        now[0] += 0.1
        assert svc.pm.credit("other", PAGE) == [] and svc.pm.credit_room("other") == 0
        assert svc.pm.credit_short["stalled"] == 1
        assert svc.pm.bytes_in(PageState.TRANSFER) == PAGE
    finally:
        resume.set()
    assert finished.wait(3) and results == [ssd_io.Result.DONE]
    assert len(svc.pm.credit("other", PAGE)) == 1
    assert svc.pm.credit_short["stalled"] == 1


def test_append_failure_keeps_refs_and_logs(service_ops, monkeypatch, caplog):
    caplog.set_level("WARNING", logger="maru_storage_service.gpu.ssd_ops")
    svc, st = service_ops

    def append_failed(jobs, *, write, publishing):
        publishing()
        raise MemoryError("append failed")

    monkeypatch.setattr(svc.executor, "submit_batch", append_failed)
    items = [Extent(Key("ns", str(i)), svc.sources[i], i * PAGE, PAGE) for i in (0, 1)]
    with pytest.raises(MemoryError):
        svc.ops.submit(
            st,
            "I",
            "ns",
            items,
            write=False,
            deadline=time.monotonic() + 30,
            done=lambda _: pytest.fail("answered"),
        )
    assert svc.ops.unpublished_refs == 2
    assert svc.pm.io_ref_count == 2 and st.jobs == 2 and st.pages == {0, PAGE}
    assert svc.ops._worker_bytes[st.owner.incarnation] == 2 * PAGE
    assert "SSD batch publication uncertain, retaining refs" in caplog.text
    svc.ops.stop()
    assert not svc.drain.drained
