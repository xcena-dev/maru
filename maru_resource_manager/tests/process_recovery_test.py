"""Production RM process/TCP recovery tests with linker-isolated fake devices.

Run through CTest, or: python process_recovery_test.py /path/to/test_daemon -v
The daemon must be the CMake test-only target, never an installed/live RM.
"""

import errno
import fcntl
import grp
import mmap
import multiprocessing
import os
import re
import resource
import select
import shutil
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import termios
import time
import unittest
import uuid
import zlib
from pathlib import Path

DAEMON = None
ALIGN = 2 << 20
MAX_ENDED_RUNS = 64  # kMaxEndedRuns
SIZE = 16 << 20
WIRE_HEADER = struct.Struct("<IHHI")
HANDLE = struct.Struct("<QQQQ")
META_HEADER = struct.Struct("<IIIIQQ")
EXTENT = struct.Struct("<QQ")
WAL_NAME = "maru-resource-manager.wal"
CTL = Path(__file__).resolve().parents[1] / "tools/maru_rm_ctl.py"
# Wall-clock limits on a shared CI runner, where every WAL append and
# checkpoint waits for fdatasync behind other jobs' writes. They only bound a
# hang (CTest's TIMEOUT ends the run); a passing test never waits them out.
START_S = 30
REQUEST_S = 30
STOP_S = 30
# Below the RM's 30 s socket timeouts, so that waiting one out is a failure.
STUCK_CLIENT_STOP_S = 15
UNREAD_REQUESTS = 4000


def local_client_id():
    client_id = f"{socket.gethostname()}:{os.getpid()}".encode()
    return struct.pack("<H", len(client_id)) + client_id


def map_as_another_process(path, handle, pipe):
    mapper = ProcessRecoveryTest()
    mapper.connection = None
    mapper.client_id = local_client_id()
    mapper.connect_unix(path)
    holder = b"mapper"
    with pipe, mapper.connection:
        try:
            view = mapper.fd_hold(handle, holder)
        except AssertionError as error:
            pipe.send(f"MAP_HOLD failed ({error})")
            return
        with view:
            pipe.send(view[:4])
            mapper.assertTrue(pipe.poll(REQUEST_S))
            mapper.assertEqual(pipe.recv(), "freed")
            mapper.assertEqual(view[:4], b"data")
        mapper.assertEqual(mapper.unhold(handle, holder, holder), 0)


class ProcessRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="maru-rm-process-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / ".rm-test-fixture").touch()
        self.state = self.root / "state"
        self.state.mkdir(mode=0o755)
        plugin_parent = self.root / "lib/maru"
        plugin_parent.parent.mkdir(mode=0o755)
        plugin_parent.mkdir(mode=0o755)
        self.plugins = plugin_parent / "allocator-plugins"
        self.sysfs = self.root / "sys/bus/dax/devices"
        self.sysfs.mkdir(parents=True)
        (self.root / "sys/class/block").mkdir(parents=True)
        (self.root / "dev").mkdir()
        self.process = None
        self.connection = None
        self.starts = 0
        self.addCleanup(self.cleanup_process)
        self.client_id = local_client_id()
        self.add_device(0)

    def add_device(self, pool):
        name = f"dax{pool}.0"
        device = self.root / "dev" / name
        # Ordinary sparse files; no /dev node is opened by the Python client.
        with device.open("wb") as stream:
            stream.truncate(SIZE)
        sysfs = self.sysfs / name
        sysfs.mkdir()
        (sysfs / "driver").symlink_to("/sys/bus/dax/drivers/device_dax")
        (sysfs / "size").write_text(str(SIZE))
        (sysfs / "align").write_text(str(ALIGN))
        class_path = self.root / "sys/class/dax" / name
        class_path.mkdir(parents=True)
        (class_path / "size").write_text(str(SIZE))
        return device

    def cleanup_process(self):
        if self.connection:
            self.connection.close()
            self.connection = None
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=STOP_S)

    def start(
        self,
        expected_failure=False,
        checkpoint_fault=None,
        grace_period=None,
        node_lease=None,
        hold_grace=None,
        socket_group=None,
        socket_name=None,
        socket_argument=None,
        relative_state_dir=False,
        deny_socket_probe=False,
        umask=-1,
        expect_tcp_bind=False,
        allocator_plugin=None,
        allocator_plugin_config=None,
        allocator_plugin_directory=None,
        send_timeout_divisor=None,
        small_send_buffer=False,
    ):
        self.assertTrue(self.process is None or self.process.poll() is not None)
        self.starts += 1
        self.log = self.root / f"daemon-{self.starts}.log"
        (self.root / "port").unlink(missing_ok=True)
        env = dict(os.environ, MARU_TEST_DAX_ROOT=str(self.root))
        env.pop("MARU_TEST_CHECKPOINT_FAILURE", None)
        env.pop("MARU_TEST_NODE_LEASE", None)
        env.pop("MARU_TEST_HOLD_GRACE", None)
        if checkpoint_fault is not None:
            env["MARU_TEST_CHECKPOINT_FAILURE"] = checkpoint_fault
        env.pop("MARU_TEST_GRACE_PERIOD", None)
        if grace_period is not None:
            env["MARU_TEST_GRACE_PERIOD"] = str(grace_period)
        if node_lease is not None:
            env["MARU_TEST_NODE_LEASE"] = str(node_lease)
        if hold_grace is not None:
            env["MARU_TEST_HOLD_GRACE"] = str(hold_grace)
        env.pop("MARU_TEST_SOCKET_GROUP", None)
        if socket_group is not None:
            env["MARU_TEST_SOCKET_GROUP"] = str(socket_group)
        env.pop("MARU_TEST_SOCKET_NAME", None)
        if socket_name is not None:
            env["MARU_TEST_SOCKET_NAME"] = socket_name
        env.pop("MARU_TEST_SOCKET_ARGUMENT", None)
        if socket_argument is not None:
            env["MARU_TEST_SOCKET_ARGUMENT"] = socket_argument
        env.pop("MARU_TEST_RELATIVE_STATE_DIR", None)
        if relative_state_dir:
            env["MARU_TEST_RELATIVE_STATE_DIR"] = "1"
        env.pop("MARU_TEST_DENY_SOCKET_PROBE", None)
        if deny_socket_probe:
            env["MARU_TEST_DENY_SOCKET_PROBE"] = "1"
        env.pop("MARU_TEST_ALLOCATOR_PLUGIN", None)
        env.pop("MARU_TEST_ALLOCATOR_PLUGIN_CONFIG", None)
        env.pop("MARU_TEST_ALLOCATOR_PLUGIN_DIRECTORY", None)
        if allocator_plugin is not None:
            env["MARU_TEST_ALLOCATOR_PLUGIN"] = str(allocator_plugin)
        if allocator_plugin_config is not None:
            env["MARU_TEST_ALLOCATOR_PLUGIN_CONFIG"] = allocator_plugin_config
        if allocator_plugin_directory is not None:
            env["MARU_TEST_ALLOCATOR_PLUGIN_DIRECTORY"] = allocator_plugin_directory
        env.pop("MARU_TEST_SEND_TIMEOUT_DIVISOR", None)
        if send_timeout_divisor is not None:
            env["MARU_TEST_SEND_TIMEOUT_DIVISOR"] = str(send_timeout_divisor)
        env.pop("MARU_TEST_SMALL_SEND_BUFFER", None)
        if small_send_buffer:
            env["MARU_TEST_SMALL_SEND_BUFFER"] = "1"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen(
                [str(DAEMON)],
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                umask=umask,
            )
        if expected_failure:
            self.assertEqual(self.process.wait(timeout=STOP_S), 1, self.log.read_text())
            self.assertNotIn("ready — listening", self.log.read_text())
            self.assertEqual((self.root / "port").exists(), expect_tcp_bind)
            return
        deadline = time.monotonic() + START_S
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                self.fail(f"Daemon exited: {self.log.read_text()}")
            if "ready — listening" in self.log.read_text():
                port = int((self.root / "port").read_text())
                self.connection = socket.create_connection(
                    ("127.0.0.1", port), timeout=REQUEST_S
                )
                return
            time.sleep(0.01)
        self.fail(f"Daemon did not become ready: {self.log.read_text()}")

    def stop(self, sig=signal.SIGTERM, expected_status=None):
        self.process.send_signal(sig)
        expected = (
            expected_status
            if expected_status is not None
            else 0
            if sig == signal.SIGTERM
            else -signal.SIGKILL
        )
        self.assertEqual(
            self.process.wait(timeout=STOP_S), expected, self.log.read_text()
        )
        self.connection.close()
        self.connection = None

    def receive(self, size, fds=None):
        data = bytearray()
        while len(data) < size:
            if fds is None:
                part = self.connection.recv(size - len(data))
            else:
                part, received, flags, _ = socket.recv_fds(
                    self.connection, size - len(data), 1
                )
                fds.extend(received)
                self.assertFalse(flags & socket.MSG_CTRUNC)
            self.assertTrue(part, "RM closed the connection before responding")
            data.extend(part)
        return bytes(data)

    def request(self, kind, payload=b"", expected_kind=None, fds=None):
        self.connection.sendall(
            WIRE_HEADER.pack(0x4D415255, 2, kind, len(payload)) + payload
        )
        magic, version, response_kind, size = WIRE_HEADER.unpack(
            self.receive(WIRE_HEADER.size, fds)
        )
        self.assertEqual((magic, version), (0x4D415255, 2))
        self.assertLess(size, 1 << 20)
        response = self.receive(size)
        self.assertEqual(response_kind, expected_kind or kind + 1, repr(response))
        return response

    def allocate(self, pool=0):
        path = f"/dev/dax{pool}.0".encode()
        payload = struct.pack("<QII", ALIGN, len(path), 0) + path + self.client_id
        response = self.request(1, payload)
        self.assertEqual(struct.unpack_from("<i", response)[0], 0)
        handle = HANDLE.unpack_from(response, 8)
        self.assertGreaterEqual(handle[1], ALIGN)
        self.assertEqual(handle[2], ALIGN)
        path_len = struct.unpack_from("<I", response, 48)[0]
        self.assertEqual(response[52 : 52 + path_len], path)
        return handle

    def free(self, handle, status=0):
        response = self.request(3, HANDLE.pack(*handle) + self.client_id)
        self.assertEqual(struct.unpack("<i", response)[0], status)

    def access(self, handle, pool=0):
        response = self.request(9, HANDLE.pack(*handle) + self.client_id)
        status, path_len = struct.unpack_from("<iI", response)
        self.assertEqual(status, 0)
        self.assertEqual(response[8 : 8 + path_len], f"/dev/dax{pool}.0".encode())
        self.assertEqual(struct.unpack_from("<QQ", response, 8 + path_len), handle[1:3])

    def stats(self):
        """Served pools by device path: (kind, total, free, alignment)."""
        response = self.request(5)
        offset, pools = 4, {}
        for _ in range(struct.unpack_from("<I", response)[0]):
            length, *fields = struct.unpack_from("<IIQQQ", response, offset)
            offset += 32
            pools[response[offset : offset + length].decode()] = tuple(fields)
            offset += length
        self.assertEqual(offset, len(response))
        return pools

    def check_stats(self, used=None):
        used = used or {}
        pools = self.stats()
        for path, (kind, total, free, alignment) in pools.items():
            self.assertEqual((kind, total, alignment), (0, SIZE - ALIGN, ALIGN))
            self.assertEqual(free, total - used.get(path, 0) * ALIGN)
        self.assertEqual(set(pools), {f"/dev/{p.name}" for p in self.sysfs.iterdir()})

    def identity(self):
        with (self.root / "dev/dax0.0").open("rb") as stream:
            header = stream.read(ALIGN)
        self.assertEqual(header[:8], b"MARUDEV\0")
        secret = (self.state / "secret").read_bytes()
        self.assertEqual(len(secret), 32)
        return header, secret

    def checkpoint(self, expected_count, next_id=None):
        data = (self.state / "global.meta").read_bytes()
        magic, version, crc, _, saved_next, count = META_HEADER.unpack_from(data)
        self.assertEqual((magic, version, count), (0x474C4F42, 2, expected_count))
        self.assertEqual(zlib.crc32(data[META_HEADER.size :]), crc)
        self.assertFalse((self.state / WAL_NAME).exists())
        if next_id is not None:
            self.assertEqual(saved_next, next_id)

    def test_sigterm_preserves_live_handle(self):
        self.start()
        handle = self.allocate()
        identity = self.identity()
        first_pid = self.process.pid
        self.stop()
        self.checkpoint(1, handle[0] + 1)
        self.start()
        self.assertNotEqual(self.process.pid, first_pid)
        self.assertEqual(self.identity(), identity)
        self.access(handle)
        self.check_stats({"/dev/dax0.0": 1})
        next_handle = self.allocate()
        self.assertGreater(next_handle[0], handle[0])
        self.assertGreaterEqual(next_handle[1], handle[1] + handle[2])
        self.free(handle)
        self.free(next_handle)
        self.stop()
        self.checkpoint(0, next_handle[0] + 1)
        self.start()
        self.check_stats()
        self.free(handle, -errno.ENOENT)
        reused = self.allocate()
        self.assertEqual(reused[1], ALIGN)
        self.assertGreater(reused[0], next_handle[0])
        self.free(reused)
        self.stop()

    def test_missing_secret_rejects_live_recovery(self):
        self.start()
        self.allocate()
        self.stop(signal.SIGKILL)
        (self.state / "secret").unlink()
        wal = (self.state / WAL_NAME).read_bytes()
        global_meta = (self.state / "global.meta").read_bytes()
        self.start(expected_failure=True)
        self.assertIn("loadPools failed", self.log.read_text())
        self.assertEqual((self.state / WAL_NAME).read_bytes(), wal)
        self.assertFalse((self.state / "secret").exists())
        self.assertEqual((self.state / "global.meta").read_bytes(), global_meta)

    def test_sigkill_replays_checkpoint_and_wal(self):
        self.start()
        old = self.allocate()
        identity = self.identity()
        self.stop()
        self.checkpoint(1, old[0] + 1)
        checkpoint = (self.state / "global.meta").read_bytes()
        self.start()
        live = self.allocate()
        freed = self.allocate()
        self.free(freed)
        self.free(old)
        wal = (self.state / WAL_NAME).read_bytes()
        self.assertTrue(wal)
        self.stop(signal.SIGKILL)
        self.assertEqual((self.state / "global.meta").read_bytes(), checkpoint)
        self.assertEqual((self.state / WAL_NAME).read_bytes(), wal)
        self.start()
        self.assertEqual(self.identity(), identity)
        self.access(live)
        self.free(old, -errno.ENOENT)
        self.free(freed, -errno.ENOENT)
        self.check_stats({"/dev/dax0.0": 1})
        reused = self.allocate()
        self.assertEqual(reused[1], old[1])
        self.assertGreater(reused[0], freed[0])
        self.free(live)
        self.free(reused)
        self.stop()
        self.checkpoint(0, reused[0] + 1)
        self.assertEqual(self.identity(), identity)

    def test_legacy_and_resized_checkpoints_start_without_repair(self):
        next_id = 335380
        self.add_device(1)
        self.add_device(2)
        headers = {}
        for pool in range(2):
            path = self.root / f"dev/dax{pool}.0"
            header = struct.pack("<8sI16sI", b"MARUDEV\0", 1, uuid.uuid4().bytes, 0)
            with path.open("r+b") as stream:
                stream.write(header)
            headers[pool] = header
            payload = EXTENT.pack(0, SIZE)
            # Cover both historical total sizes and the observed header-inclusive extent.
            total = SIZE if pool == 0 else SIZE - ALIGN
            (self.state / f"pool_{pool}.meta").write_bytes(
                META_HEADER.pack(0x4D455441, 6, pool, zlib.crc32(payload), total, 1)
                + payload
            )
        # dax2.0 was re-provisioned to four times its size and lost its
        # header; its checkpoint still describes the old device.
        small = SIZE // 4
        payload = EXTENT.pack(ALIGN, small - ALIGN)
        (self.state / "pool_2.meta").write_bytes(
            META_HEADER.pack(0x4D455441, 6, 2, zlib.crc32(payload), small - ALIGN, 1)
            + payload
        )
        (self.state / "global.meta").write_bytes(
            META_HEADER.pack(0x474C4F42, 2, 0, 0, next_id, 0)
        )
        (self.state / "secret").write_bytes(os.urandom(32))
        secret = (self.state / "secret").read_bytes()

        self.start()
        self.check_stats()
        self.assertIn("started over", self.log.read_text())
        with (self.root / "dev/dax2.0").open("rb") as stream:
            self.assertEqual(stream.read(8), b"MARUDEV\0")
        handles = [self.allocate(pool) for pool in range(3)]
        for pool, handle in enumerate(handles):
            self.assertEqual(handle[:3], (next_id + pool, ALIGN, ALIGN))
        self.stop()
        self.checkpoint(3, next_id + 3)
        for pool in range(3):  # Recorded as version 7 before being served.
            meta = (self.state / f"pool_{pool}.meta").read_bytes()
            self.assertEqual(struct.unpack_from("<II", meta), (0x4D455441, 7))
        self.start()
        self.check_stats({f"/dev/dax{i}.0": 1 for i in range(3)})
        for pool, handle in enumerate(handles):
            self.access(handle, pool)
            self.free(handle)
        self.stop()
        self.checkpoint(0, next_id + 3)
        self.start()
        self.check_stats()
        reused = self.allocate(2)
        self.assertEqual(reused[:3], (next_id + 3, ALIGN, ALIGN))
        self.free(reused)
        self.stop()
        for pool, header in headers.items():
            with (self.root / f"dev/dax{pool}.0").open("rb") as stream:
                self.assertEqual(stream.read(len(header)), header)
        self.assertEqual((self.state / "secret").read_bytes(), secret)

    def checkpoint_failure_round_trip(self, filename, operation, error):
        self.start()
        old = self.allocate()
        self.stop()
        self.checkpoint(1, old[0] + 1)
        before = (self.state / filename).read_bytes()
        identity = self.identity()

        # A write failure writes the header and part of the payload first;
        # an fsync failure comes after all bytes.
        fault = f"{filename}.tmp {operation} {error} 40"
        self.start(checkpoint_fault=fault)
        self.free(old)
        live = [self.allocate(), self.allocate(), self.allocate(1)]
        wal = (self.state / WAL_NAME).read_bytes()
        self.stop(expected_status=1)
        self.assertIn(f"Injected {operation} failure", self.log.read_text())
        log = self.log.read_text()
        self.assertIn("WAL retained", log)
        self.assertIn(f"rc={-error}", log)
        self.assertEqual((self.state / WAL_NAME).read_bytes(), wal)
        self.assertEqual((self.state / filename).read_bytes(), before)

        # The following fresh process must replay the preserved log even when
        # earlier pool files were already replaced before a later file failed.
        self.start()
        self.assertEqual(self.identity(), identity)
        self.free(old, -errno.ENOENT)
        self.check_stats({"/dev/dax0.0": 2, "/dev/dax1.0": 1})
        for index, handle in enumerate(live):
            self.access(handle, 1 if index == 2 else 0)
        next_handle = self.allocate()
        self.assertGreater(next_handle[0], max(h[0] for h in live))
        self.assertGreaterEqual(next_handle[1], live[1][1] + live[1][2])
        for handle in [*live, next_handle]:
            self.free(handle)
        self.stop()
        self.checkpoint(0, next_handle[0] + 1)
        self.assertFalse((self.state / f"{filename}.tmp").exists())

    def test_shutdown_checkpoint_failure_retains_wal(self):
        # CheckpointFailureTest covers every file and phase in process; this
        # runs the real shutdown once, failing the last file it writes.
        self.add_device(1)
        self.checkpoint_failure_round_trip("global.meta", "write", errno.ENOSPC)

    def ctl(self, *argv):
        result = subprocess.run(
            [sys.executable, str(CTL), "--state-dir", str(self.state), *argv],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return result.returncode, result.stdout + result.stderr

    def test_admin_exclude_and_include(self):
        self.add_device(1)
        self.start()
        handle = self.allocate(1)
        code, output = self.ctl("exclude", "/dev/dax1.0")
        self.assertEqual(code, 1, output)
        self.assertIn(f"region={handle[0]}", output)
        self.free(handle)
        code, output = self.ctl("wipe", "dax1.0", "--confirm")
        self.assertEqual(code, 1, output)  # Still used by the RM.
        code, output = self.ctl("exclude", "dax1.0")
        self.assertEqual(code, 0, output)
        self.assertEqual(set(self.stats()), {"/dev/dax0.0"})
        header = (self.root / "dev/dax1.0").read_bytes()[:64]

        # The decision survives a restart; the device is never touched.
        self.stop()
        self.start()
        self.assertEqual(set(self.stats()), {"/dev/dax0.0"})
        self.assertEqual((self.root / "dev/dax1.0").read_bytes()[:64], header)
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn("device=/dev/dax1.0 state=excluded", output)

        # Reset it for reuse: a wiped device comes back with a fresh header.
        code, output = self.ctl("wipe", "dax1.0")
        self.assertEqual(code, 1, output)  # Needs --confirm.
        code, output = self.ctl("wipe", "dax1.0", "--confirm")
        self.assertEqual(code, 0, output)
        with (self.root / "dev/dax1.0").open("rb") as stream:
            self.assertEqual(stream.read(4096), bytes(4096))
        code, output = self.ctl("include", "dax1.0")
        self.assertEqual(code, 0, output)
        self.assertEqual(set(self.stats()), {"/dev/dax0.0", "/dev/dax1.0"})
        with (self.root / "dev/dax1.0").open("rb") as stream:
            self.assertEqual(stream.read(8), b"MARUDEV\0")
        self.access(self.allocate(1), 1)
        self.stop()
        self.assertFalse((self.state / "admin.sock").exists())

        # dax1.0 loses its header (its memory was power-cycled) while this
        # process, a local owner, still holds an allocation on it: refused,
        # dax0.0 is served, and discard settles it.
        with (self.root / "dev/dax1.0").open("r+b") as stream:
            stream.write(bytes(32))
        self.start()
        self.assertEqual(set(self.stats()), {"/dev/dax0.0"})
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn("device=/dev/dax1.0 pool=1 state=refused", output)
        code, output = self.ctl("discard", "dax1.0", "--confirm")
        self.assertNotEqual(code, 0, output)  # The owner is running.
        code, output = self.ctl("discard", "dax1.0", "--confirm", "--force")
        self.assertEqual(code, 0, output)
        self.process.send_signal(signal.SIGHUP)  # Rescan now.
        deadline = time.monotonic() + START_S
        while set(self.stats()) != {"/dev/dax0.0", "/dev/dax1.0"}:
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.1)
        self.stop()

    def hold(self, handle, holder=b"node-a", instance=b"epoch-1", expected_kind=None):
        fixed = HANDLE.pack(*handle) + struct.pack("<II", len(holder), len(instance))
        return self.request(
            11, fixed + holder + instance + self.client_id, expected_kind
        )

    def unhold(self, handle, holder=b"node-a", instance=b"epoch-1", expected_kind=None):
        fixed = HANDLE.pack(*handle) + struct.pack("<II", len(holder), len(instance))
        response = self.request(
            13, fixed + holder + instance + self.client_id, expected_kind
        )
        if expected_kind:
            return response
        self.assertEqual(len(response), 4)
        return struct.unpack("<i", response)[0]

    def access_status(self, handle):
        response = self.request(9, HANDLE.pack(*handle) + self.client_id)
        return struct.unpack_from("<i", response)[0]

    def test_region_holds_over_tcp(self):
        self.start()
        handle = self.allocate()
        response = self.hold(handle)
        status, path_len = struct.unpack_from("<iI", response)
        self.assertEqual(status, 0)
        self.assertEqual(response[8 : 8 + path_len], b"/dev/dax0.0")
        self.assertEqual(struct.unpack_from("<QQ", response, 8 + path_len), handle[1:3])
        # A bad token is an error reply on a connection that stays open; a bad
        # name is the request's own status.
        bad = (*handle[:3], handle[3] ^ 1)
        response = self.hold(bad, expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", response)[0], -errno.EACCES)
        for holder, instance in ((b"node a", b"epoch-1"), (b"node-a", b"epoch\x001")):
            response = self.hold(handle, holder=holder, instance=instance)
            self.assertEqual(struct.unpack_from("<iI", response), (-errno.EINVAL, 0))
            self.assertEqual(self.unhold(handle, holder, instance), -errno.EINVAL)
        response = self.unhold(bad, expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", response)[0], -errno.EACCES)
        self.access(handle)  # The connection stays open.

        # Freed while held: freed for its owner, out of use for everyone.
        self.free(handle)
        self.assertEqual(self.access_status(handle), -errno.ENOENT)
        other = self.allocate()
        self.assertNotEqual(other[1], handle[1])
        self.stop()
        self.start()
        self.assertEqual(self.access_status(handle), -errno.ENOENT)
        self.check_stats({"/dev/dax0.0": 2})
        self.assertEqual(self.unhold(handle, instance=b"epoch-0"), 0)
        self.check_stats({"/dev/dax0.0": 2})
        self.assertEqual(self.unhold(handle), 0)
        self.assertEqual(self.unhold(handle), 0)  # No longer allocated.
        self.check_stats({"/dev/dax0.0": 1})
        reused = self.allocate()
        self.assertEqual(reused[1], handle[1])

        # A new agent instance drops what its predecessor held.
        self.assertEqual(struct.unpack_from("<i", self.hold(reused))[0], 0)
        self.free(reused)
        fixed = struct.pack("<II", 6, 7)
        response = self.request(15, fixed + b"node-a" + b"epoch-2" + self.client_id)
        self.assertEqual(struct.unpack("<iI", response), (0, 1))
        self.check_stats({"/dev/dax0.0": 1})
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn("holds=0 draining=0", output)

        # Truncated names close the connection; so does an unknown type, which
        # is how a client learns that an RM lacks a request (holds, nodes).
        truncated = HANDLE.pack(*other) + struct.pack("<II", 100, 1) + b"x"
        response = self.request(13, truncated, expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", response)[0], -errno.EPROTO)
        self.assertEqual(self.connection.recv(1), b"")
        self.connection.close()
        port = int((self.root / "port").read_text())
        self.connection = socket.create_connection(
            ("127.0.0.1", port), timeout=REQUEST_S
        )
        response = self.request(99, expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", response)[0], -errno.ENOSYS)
        self.assertEqual(self.connection.recv(1), b"")
        self.connection.close()
        self.connection = socket.create_connection(
            ("127.0.0.1", port), timeout=REQUEST_S
        )
        self.free(other)
        self.stop()
        self.checkpoint(0)

    def test_grace_period_waits_for_last_connection(self):
        # A process shares one client_id across its connections (#114). The
        # owner is named as a remote client, so only the grace period, not the
        # PID check of local clients, decides.
        client_id = b"another-host:4242"
        self.client_id = struct.pack("<H", len(client_id)) + client_id
        self.start(grace_period=1)
        port = int((self.root / "port").read_text())
        handle = self.allocate()
        first = self.connection

        # A second connection binds itself to the client_id and closes.
        self.connection = socket.create_connection(
            ("127.0.0.1", port), timeout=REQUEST_S
        )
        self.access(handle)
        self.connection.close()
        self.connection = first
        # Well past the grace period and the reaper's one-second pass.
        time.sleep(4)
        self.access(handle)
        self.assertNotIn("reaping disconnected client", self.log.read_text())
        self.check_stats({"/dev/dax0.0": 1})

        # Once the last connection closes, the grace period runs out.
        first.close()
        deadline = time.monotonic() + REQUEST_S
        while "reaping disconnected client" not in self.log.read_text():
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.1)
        self.connection = socket.create_connection(
            ("127.0.0.1", port), timeout=REQUEST_S
        )
        deadline = time.monotonic() + REQUEST_S
        while self.stats()["/dev/dax0.0"][2] != SIZE - ALIGN:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.1)
        self.free(handle, -errno.ENOENT)
        self.stop()

    def node_request(self, kind, node, epoch, request_id, head=b"", path=b""):
        """Fixed part (head, then the lengths), node ID, epoch, path, client_id
        and request id."""
        lengths = struct.pack("<II", len(node), len(epoch))
        if kind == 19:  # NodeAllocReq: the path's length and a reserved word
            lengths += struct.pack("<II", len(path), 0)
        payload = head + lengths + node + epoch + path + self.client_id
        return self.request(kind, payload + struct.pack("<Q", request_id))

    def node_claim(self, node, epoch, request_id):
        response = self.node_request(17, node, epoch, request_id)
        status, rm_id_len, lease_ms, count, _ = struct.unpack_from("<iIQII", response)
        offset = 24
        rm_id = response[offset : offset + rm_id_len].decode()
        offset += rm_id_len
        regions = []
        for _ in range(count):
            *handle, requested, path_len, uuid_len, holder_count, _ = (
                struct.unpack_from("<QQQQQIIII", response, offset)
            )
            offset += 56
            path = response[offset : offset + path_len].decode()
            offset += path_len
            uuid_text = response[offset : offset + uuid_len].decode()
            offset += uuid_len
            holders = []
            for _ in range(holder_count):
                *lengths, pid, _, start, ns = struct.unpack_from(
                    "<IIIIIIQQ", response, offset
                )
                offset += 40
                texts = []
                for length in lengths:
                    texts.append(response[offset : offset + length].decode())
                    offset += length
                holders.append((*texts, pid, start, ns))
            regions.append((tuple(handle), requested, path, uuid_text, holders))
        self.assertEqual(offset, len(response))
        return status, rm_id, lease_ms, regions

    def node_alloc(self, node, epoch, request_id, status=0, path=b"/dev/dax0.0"):
        response = self.node_request(
            19, node, epoch, request_id, struct.pack("<Q", ALIGN), path
        )
        self.assertEqual(struct.unpack_from("<i", response)[0], status)
        handle = HANDLE.unpack_from(response, 8)
        if status == 0:
            self.assertEqual(struct.unpack_from("<I", response, 4)[0], 0 if path else 2)
            path_len = struct.unpack_from("<I", response, 48)[0]
            self.assertEqual(response[52 : 52 + path_len], path)
        return handle

    def node_status(self, kind, node, epoch, request_id, head=b""):
        response = self.node_request(kind, node, epoch, request_id, head)
        return struct.unpack_from("<i", response)[0]

    def install_test_plugin(self, module="memfd_allocator_plugin.so", name=None):
        self.plugins.mkdir(mode=0o755, exist_ok=True)
        destination = self.plugins / (name or module)
        shutil.copyfile(DAEMON.with_name(module), destination)
        destination.chmod(0o644)
        return destination

    def assert_plugin_refused(self, message, **options):
        self.start(expected_failure=True, **options)
        self.assertIn(message, self.log.read_text())
        self.assertFalse((self.state / "rm.sock").exists())
        self.assertFalse((self.state / "admin.sock").exists())
        with (self.root / "dev/dax0.0").open("rb") as device:
            self.assertEqual(device.read(8), b"\0" * 8)

    def test_allocator_plugin_is_not_loaded_when_admin_bind_fails(self):
        self.install_test_plugin("memfd_allocator_plugin_bad_abi.so")
        admin = self.state / "admin.sock"
        admin.write_text("keep")
        self.start(expected_failure=True)
        self.assertIn("cannot create admin socket", self.log.read_text())
        self.assertEqual(admin.read_text(), "keep")

    def test_allocator_plugin_uses_main_admin_socket_with_separate_client_socket(self):
        self.install_test_plugin()
        self.state.chmod(0o775)
        self.start(socket_name="client.sock")
        admin = self.state / "admin.sock"
        self.assertTrue(admin.is_socket())
        self.assertEqual(stat.S_IMODE(admin.stat().st_mode), 0o600)
        self.assertTrue((self.root / "client.sock").is_socket())
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn("allocator_plugin=", output)
        self.stop()

    def test_allocator_plugin_refuses_admin_device_commands(self):
        self.install_test_plugin()
        devices = [self.root / "dev/dax0.0", self.add_device(1)]
        for device in devices:
            with device.open("r+b") as stream:
                stream.write(f"fixture {device.name}".encode())
        original = {device: device.read_bytes() for device in devices}
        excluded = self.state / "excluded_devices"
        excluded.write_text("dax0.0\n")
        self.start()

        for command in (
            "exclude dax1.0",
            "wipe dax0.0 --confirm",
            "include dax0.0 --reinit",
            "discard dax0.0 --confirm",
        ):
            with self.subTest(command=command):
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                    conn.settimeout(REQUEST_S)
                    conn.connect(str(self.state / "admin.sock"))
                    conn.sendall(command.encode() + b"\n")
                    with conn.makefile("rb") as reply:
                        status = reply.readline()
                        self.assertTrue(
                            status.startswith(f"ERR {errno.EOPNOTSUPP} ".encode()),
                            status,
                        )
                        self.assertEqual(
                            reply.readline(),
                            b"devices are managed by the allocator plugin\n",
                        )

        with self.subTest(file=excluded.name):
            self.assertEqual(excluded.read_text(), "dax0.0\n")
        for device, contents in original.items():
            with self.subTest(file=device.name):
                self.assertTrue(device.read_bytes() == contents)
        self.stop()

    def test_stats_access_type_is_opt_in_and_independent_of_backing(self):
        option = struct.pack("<I", 1)
        self.start()
        old = self.request(5)
        self.assertEqual(self.request(5, option), old + struct.pack("<I", 0))
        for bad in (b"\x01", option + b"\0", struct.pack("<I", 3)):
            reply = self.request(5, bad, expected_kind=255)
            self.assertEqual(struct.unpack_from("<i", reply)[0], -errno.EINVAL)
        self.stop()

        self.install_test_plugin()
        self.start(allocator_plugin_config=f"backing={self.root / 'absent'}")
        self.assertEqual(self.request(5), struct.pack("<I", 0))
        self.assertEqual(self.request(5, option), struct.pack("<II", 0, 2))
        self.assertIn("live_chunks=0\n", self.ctl("status")[1])
        self.stop()

    def test_stats_access_type_is_local_without_dax_pools(self):
        (self.sysfs / "dax0.0").rename(self.root / "hidden-device")
        self.start()
        self.assertEqual(self.request(5), struct.pack("<I", 0))
        self.assertEqual(
            self.request(5, struct.pack("<I", 1)), struct.pack("<II", 0, 0)
        )
        self.stop()

    def fd_alloc(self, request_id, status=0, flags=1, path=b""):
        payload = struct.pack("<QII", ALIGN, len(path), flags) + path + self.client_id
        fds = []
        try:
            reply = self.request(1, payload + struct.pack("<Q", request_id), fds=fds)
            self.assertEqual(fds, [])
        finally:
            for fd in fds:
                os.close(fd)
        self.assertEqual(len(reply), 54)
        self.assertEqual(struct.unpack_from("<i", reply)[0], status)
        if status:
            return None
        self.assertEqual(struct.unpack_from("<I", reply, 4)[0], 2)
        self.assertEqual(struct.unpack_from("<QIH", reply, 40), (ALIGN, 0, 0))
        handle = HANDLE.unpack_from(reply, 8)
        self.assertEqual(handle[1:3], (0, ALIGN))
        return handle

    def fd_hold(self, handle, holder, status=0, flags=1, gone=False):
        pid, start = (
            (2147483647, 1) if gone else (os.getpid(), self.pid_start(os.getpid()))
        )
        fds = []
        try:
            reply = self.map_hold(
                handle,
                holder,
                pid,
                start,
                expected_kind=255 if status == -errno.EACCES else 32,
                flags=flags,
                fds=fds,
            )
            self.assertEqual(struct.unpack_from("<i", reply)[0], status)
            if status:
                self.assertEqual(fds, [])
                return None
            self.assertEqual(struct.unpack("<iIQQH", reply), (0, 0, 0, ALIGN, 0))
            self.assertEqual(len(fds), 1)
            return mmap.mmap(fds[0], ALIGN, flags=mmap.MAP_SHARED)
        finally:
            for fd in fds:
                os.close(fd)

    def wait_for_status(self, line):
        deadline = time.monotonic() + REQUEST_S
        while True:
            code, output = self.ctl("status")
            self.assertEqual(code, 0, output)
            if line in output.splitlines():
                return
            self.assertLess(time.monotonic(), deadline, output)
            time.sleep(0.05)

    def test_fd_region_transport_checked_before_cache(self):
        self.install_test_plugin()
        self.start()
        tcp = self.connect_unix(self.state / "rm.sock")
        self.addCleanup(tcp.close)
        h = self.fd_alloc(1)
        self.assertEqual(self.fd_alloc(1), h)
        self.fd_alloc(1, -errno.EOPNOTSUPP, flags=0)
        self.fd_alloc(1, -errno.EINVAL, flags=3)
        self.fd_alloc(1, -errno.EINVAL, path=b"/dev/dax0.0")
        self.fd_hold(h, b"legacy", -errno.EOPNOTSUPP, flags=0)
        self.fd_hold(h, b"unknown", -errno.EINVAL, flags=3)
        self.fd_hold((*h[:3], h[3] ^ 1), b"wrong", -errno.EACCES)
        self.fd_hold((h[0] + 1, *h[1:]), b"absent", -errno.ENOENT)
        self.assertEqual(self.access_status(h), -errno.EOPNOTSUPP)
        self.assertEqual(struct.unpack_from("<i", self.hold(h))[0], -errno.EOPNOTSUPP)
        unix, self.connection = self.connection, tcp
        self.addCleanup(unix.close)
        self.fd_alloc(1, -errno.EOPNOTSUPP)
        self.fd_alloc(1, -errno.EINVAL, flags=3, path=b"/dev/dax0.0")
        self.fd_alloc(1, -errno.EOPNOTSUPP, path=b"/dev/dax0.0")
        self.fd_alloc(2, -errno.EOPNOTSUPP, flags=0)
        self.fd_hold(h, b"tcp", -errno.EOPNOTSUPP)
        self.assertIn("holds=0 draining=0", self.ctl("status")[1])
        self.connection = unix
        self.free(h)
        self.stop()

    def test_fd_region_dax_and_unavailable_backing_are_distinct(self):
        self.start(socket_name="state/rm.sock")
        self.connect_unix(self.state / "rm.sock").close()
        self.fd_alloc(1, -errno.EOPNOTSUPP)
        self.fd_alloc(1, -errno.EOPNOTSUPP, path=b"/dev/dax0.0")
        self.check_stats()
        self.stop()

        self.install_test_plugin()
        backing = self.root / "allocator"
        self.start(allocator_plugin_config=f"backing={backing}")
        self.connect_unix(self.state / "rm.sock").close()
        self.fd_alloc(2, -errno.EAGAIN)
        backing.touch()
        h = self.fd_alloc(2)
        self.assertEqual(self.fd_alloc(2), h)
        self.free(h)
        self.stop()

    def test_fd_region_drains_while_another_process_maps_it(self):
        self.install_test_plugin()
        self.start(allocator_plugin_config="capacity=1,busy=1")
        path = self.state / "rm.sock"
        self.connect_unix(path).close()
        h = self.fd_alloc(1)
        with self.fd_hold(h, b"writer") as writer:
            writer[:4] = b"data"
        self.assertEqual(self.unhold(h, b"writer", b"writer"), 0)

        ctx = multiprocessing.get_context("spawn")
        parent, child = ctx.Pipe()
        mapper = ctx.Process(target=map_as_another_process, args=(path, h, child))
        mapper.start()
        child.close()
        try:
            self.assertTrue(parent.poll(REQUEST_S))
            self.assertEqual(parent.recv(), b"data")
            self.assertIn(
                f"pid={mapper.pid},start={self.pid_start(mapper.pid)},",
                self.ctl("allocations")[1],
            )
            self.free(h)
            self.assertIn("holds=1 draining=1", self.ctl("status")[1])
            self.fd_alloc(2, -errno.ENOMEM)
            self.assertIn("busy_releases=0", self.ctl("status")[1].splitlines())
            parent.send("freed")
            mapper.join(REQUEST_S)
            self.assertEqual(mapper.exitcode, 0)
        finally:
            parent.close()
            if mapper.is_alive():
                mapper.kill()
            mapper.join(STOP_S)
        self.assertIn("holds=0 draining=0", self.ctl("status")[1])
        self.free(self.fd_alloc(3))
        self.stop()

    def test_fd_region_drains_until_last_mapping(self):
        self.install_test_plugin()
        self.start(allocator_plugin_config="capacity=1,busy=1")
        self.connect_unix(self.state / "rm.sock").close()
        h = self.fd_alloc(1)
        with self.fd_hold(h, b"a") as writer, self.fd_hold(h, b"b") as reader:
            writer[:4] = b"data"
            with self.fd_hold(h, b"a") as again:
                self.assertEqual(again[:4], b"data")
            self.assertIn("holds=2 draining=0", self.ctl("status")[1])
            self.free(h)
            self.fd_hold(h, b"late", -errno.ENOENT)
            self.fd_alloc(2, -errno.ENOMEM)
            self.assertEqual(reader[:4], b"data")
            self.assertIn("holds=2 draining=1", self.ctl("status")[1])
        self.assertEqual(self.unhold(h, b"a", b"a"), 0)
        self.fd_alloc(3, -errno.ENOMEM)
        self.assertEqual(self.unhold(h, b"b", b"b"), 0)
        self.assertGreater(self.fd_alloc(4)[0], h[0])
        self.assertIn("busy_releases=0", self.ctl("status")[1])
        self.stop()

    def test_fd_region_grace_starts_at_last_owner_connection(self):
        self.install_test_plugin()
        self.start(grace_period=1, hold_grace=2)
        self.connect_unix(self.state / "rm.sock").close()
        h = self.fd_alloc(1)
        first = self.connect_unix(self.state / "rm.sock")
        self.addCleanup(first.close)
        self.assertEqual(self.access_status(h), -errno.EOPNOTSUPP)
        first.close()
        self.fd_hold(h, b"gone", gone=True).close()
        self.wait_for_status("holds=0 draining=0")
        self.assertEqual(self.access_status(h), -errno.EOPNOTSUPP)
        self.connection.close()
        self.wait_for_status("live_chunks=0")
        self.stop()

    def test_fd_region_dead_owner_is_reaped_with_an_open_connection(self):
        self.install_test_plugin()
        self.start()
        self.connect_unix(self.state / "rm.sock").close()
        gone = f"{socket.gethostname()}:2147483647".encode()
        self.client_id = struct.pack("<H", len(gone)) + gone
        h = self.fd_alloc(1)
        self.wait_for_status("live_chunks=0")
        self.free(h, -errno.ENOENT)
        self.stop()

    def test_fd_region_restart_drops_holds_and_keeps_the_next_id(self):
        self.install_test_plugin()
        self.start()
        self.connect_unix(self.state / "rm.sock").close()
        self.assertEqual(self.node_claim(b"unrelated", b"e1", 1)[0], 0)
        h = self.fd_alloc(1)
        with self.fd_hold(h, b"mapper") as view:
            view[:4] = b"kept"
            self.stop(signal.SIGKILL)
            self.start()
            self.connect_unix(self.state / "rm.sock").close()
            self.checkpoint(0, h[0] + 1)
            self.assertIn("holds=0 draining=0", self.ctl("status")[1])
            self.assertEqual(self.node_status(23, b"unrelated", b"e1", 2), 0)
            self.fd_hold(h, b"mapper", -errno.ENOENT)
            self.assertGreater(self.fd_alloc(2)[0], h[0])
            self.assertEqual(view[:4], b"kept")
        self.stop()

    def test_allocator_plugin_backing_can_start_late(self):
        self.install_test_plugin("memfd_allocator_plugin_absent.so", "a-absent.so")
        plugin = self.install_test_plugin(name="b-present.so")
        self.plugins.parent.chmod(0o1777)
        backing = self.root / "backing"
        self.start(allocator_plugin_config=f"backing={backing}")
        self.assertEqual(self.stats(), {})
        with (self.root / "dev/dax0.0").open("rb") as device:
            self.assertEqual(device.read(8), b"\0" * 8)
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn(f"allocator_plugin={plugin}\nstate=down\n", output)
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        self.node_alloc(b"node-a", b"e1", 2, -errno.EAGAIN, path=b"")
        backing.touch()
        self.node_alloc(b"node-a", b"e1", 2, path=b"")
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn("state=up\n", output)
        code, output = self.ctl("allocations")
        self.assertEqual(code, 0, output)
        self.assertIn("device=plugin chunk=1 ", output)
        self.stop()

    def test_allocator_plugin_slow_allocate_is_logged(self):
        plugin = self.install_test_plugin()
        self.start(allocator_plugin_config="delay_ms=5200")
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertNotIn("over its 5 s limit", self.log.read_text())
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        self.node_alloc(b"node-a", b"e1", 2, path=b"")
        self.assertRegex(
            self.log.read_text(),
            rf"allocator plugin {re.escape(str(plugin))}: allocate\(\) took "
            r"[0-9.]+ s, over its 5 s limit",
        )
        self.stop()

    def test_allocator_plugin_slow_status_and_max_chunks_are_logged(self):
        plugin = self.install_test_plugin()
        self.start(allocator_plugin_config="delay_ms=5200,slow=status+max_chunks")
        prefix = f"allocator plugin {plugin}: "
        self.assertIn(prefix + "max_chunks() took", self.log.read_text())
        self.assertNotIn(prefix + "status() took", self.log.read_text())
        code, output = self.ctl("status")
        self.assertEqual(code, 0, output)
        self.assertIn(prefix + "status() took", self.log.read_text())
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        self.node_alloc(b"node-a", b"e1", 2, path=b"")
        self.assertNotIn(prefix + "allocate() took", self.log.read_text())
        self.stop()

    def test_allocator_plugin_hold_and_delayed_release(self):
        self.install_test_plugin()
        self.start(allocator_plugin_config="capacity=1,busy=1")
        path = self.state / "rm.sock"
        self.assertTrue(path.is_socket())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertIn(f"socket={path}\n", (self.state / "rm.conf").read_text())
        node, epoch, holder = b"node-a", b"e1", b"w1"
        self.assertEqual(self.node_claim(node, epoch, 1)[0], 0)
        handle = self.node_alloc(node, epoch, 2, path=b"")
        me = (os.getpid(), self.pid_start(os.getpid()))
        self.assertEqual(
            self.node_hold(node, epoch, handle, holder, 3, *me)[0],
            -errno.EOPNOTSUPP,
        )
        self.assertEqual(self.node_claim(node, epoch, 4)[3][0][-1], [])
        holds = self.node_request(29, node, epoch, 5)
        self.assertEqual(struct.unpack_from("<iI", holds), (0, 1))
        self.assertEqual(struct.unpack_from("<I", holds, 8 + 52)[0], 2)
        claim = self.node_request(17, node, epoch, 6)
        rm_id_len = struct.unpack_from("<I", claim, 4)[0]
        self.assertEqual(struct.unpack_from("<I", claim, 24 + rm_id_len + 52)[0], 2)

        self.connection.close()
        self.connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.connection.settimeout(REQUEST_S)
        self.connection.connect(str(self.state / "rm.sock"))
        fds = []

        def close_fds():
            while fds:
                os.close(fds.pop())

        self.addCleanup(close_fds)
        status, reply = self.node_hold(node, epoch, handle, holder, 3, *me, fds=fds)
        self.assertEqual(status, 0)
        self.assertEqual(struct.unpack_from("<iIQQ", reply), (0, 0, 0, ALIGN))
        self.assertEqual(len(fds), 1)
        with mmap.mmap(fds[0], ALIGN, flags=mmap.MAP_SHARED) as view:
            view[:7] = b"persist"
            self.assertEqual(
                self.node_hold(node, epoch, handle, holder, 3, *me, fds=fds)[0], 0
            )
            self.assertEqual(len(fds), 2)
            self.assertEqual(os.pread(fds[1], 7, 0), b"persist")
            close_fds()

            self.assertEqual(
                self.node_status(21, node, epoch, 7, HANDLE.pack(*handle)), 0
            )
            self.node_alloc(node, epoch, 8, -errno.ENOMEM, path=b"")
            self.assertEqual(self.unhold(handle, holder, holder), 0)
            self.assertEqual(
                self.node_hold(node, epoch, handle, holder, 3, *me, fds=fds)[0],
                -errno.ENOENT,
            )
            self.assertEqual(fds, [])
            deadline = time.monotonic() + REQUEST_S
            while True:
                code, output = self.ctl("status")
                self.assertEqual(code, 0, output)
                if "busy_releases=1\n" in output:
                    break
                self.assertLess(time.monotonic(), deadline, output)
                time.sleep(0.05)
            self.node_alloc(node, epoch, 9, -errno.ENOMEM, path=b"")
            self.assertEqual(view[:7], b"persist")
        self.node_alloc(node, epoch, 10, path=b"")
        self.stop()

    def test_allocator_plugin_refuses_dax_allocation_and_draining_hold(self):
        node, epoch, holder = b"node-a", b"e1", b"w1"
        self.start()
        self.assertEqual(self.node_claim(node, epoch, 1)[0], 0)
        handle = self.node_alloc(node, epoch, 2)
        self.stop()

        self.install_test_plugin()
        self.start(expected_failure=True)
        log = self.log.read_text()
        region = f"DAX region={handle[0]} pool=0 owner=@node:node-a"
        self.assertIn(region, log)
        self.assertIn("--allocator-plugin=none", log)
        self.assertIn("maru-rm-ctl release-node NODE --confirm", log)

        self.start(allocator_plugin="none")
        me = (os.getpid(), self.pid_start(os.getpid()))
        self.assertEqual(self.node_hold(node, epoch, handle, holder, 3, *me)[0], 0)
        self.assertEqual(self.node_status(21, node, epoch, 4, HANDLE.pack(*handle)), 0)
        self.stop()

        self.start(expected_failure=True)
        log = self.log.read_text()
        self.assertIn(f"{region} held_by=w1", log)
        self.assertIn("draining", log)
        self.assertIn("maru-rm-ctl drop-holds HOLDER --confirm", log)

        self.start(allocator_plugin="none")
        self.assertEqual(self.unhold(handle, holder, holder), 0)
        self.stop()
        self.start()
        self.assertIn("allocator_plugin=", self.ctl("status")[1])
        self.stop()

    def test_allocator_plugin_recovery_persists_lost_regions(self):
        self.install_test_plugin()
        node = b"node-a"
        self.start()
        self.assertEqual(self.node_claim(node, b"e1", 1)[0], 0)
        first = self.node_alloc(node, b"e1", 2, path=b"")
        self.stop(signal.SIGKILL)

        self.start()
        self.assertEqual(self.node_status(23, node, b"e1", 3), -errno.EKEYEXPIRED)
        self.assertEqual(self.node_claim(node, b"e2", 4)[3], [])
        self.checkpoint(0, first[0] + 1)
        self.stop(signal.SIGKILL)

        self.start()
        self.assertEqual(self.node_status(23, node, b"e2", 5), 0)
        self.assertGreater(self.node_alloc(node, b"e2", 6, path=b"")[0], first[0])
        self.stop()

    def test_allocator_plugin_refuses_unsafe_files_and_bad_plugins(self):
        self.plugins.mkdir(mode=0o755)
        plugin = self.root / "safe.so"
        shutil.copyfile(DAEMON.with_name("memfd_allocator_plugin.so"), plugin)
        plugin.chmod(0o644)
        symlink = self.plugins / "plugin-link.so"
        symlink.symlink_to(plugin)
        self.assert_plugin_refused("cannot open allocator plugin")
        symlink.unlink()
        bad_mode = self.plugins / "plugin-mode.so"
        shutil.copyfile(plugin, bad_mode)
        for mode in (0o664, 0o646):
            with self.subTest(mode=oct(mode)):
                bad_mode.chmod(mode)
                self.assert_plugin_refused("unsafe allocator plugin file")
        bad_mode.unlink()
        fifo = self.plugins / "plugin-fifo.so"
        os.mkfifo(fifo)
        self.assert_plugin_refused("unsafe allocator plugin file")
        fifo.unlink()
        broken = self.plugins / "broken.so"
        broken.write_text("not a shared object")
        broken.chmod(0o644)
        self.assert_plugin_refused("cannot load allocator plugin")
        broken.unlink()
        bad_abi = self.install_test_plugin("memfd_allocator_plugin_bad_abi.so")
        self.assert_plugin_refused("invalid allocator plugin ABI")
        bad_abi.unlink()
        self.install_test_plugin()
        self.assert_plugin_refused(
            "allocator plugin open failed", allocator_plugin_config="capacity=0"
        )

    def test_allocator_plugin_no_match_uses_dax(self):
        self.install_test_plugin("memfd_allocator_plugin_absent.so")
        (self.plugins / "README").write_text("ignored by discovery")
        self.start(allocator_plugin_config="capacity=0")
        self.check_stats()
        self.assertNotIn("allocator_plugin=", self.ctl("status")[1])
        self.stop()

    def test_allocator_plugin_rejects_multiple_matches(self):
        self.install_test_plugin(name="a.so")
        self.install_test_plugin(name="b.so")
        self.assert_plugin_refused(
            "multiple allocator plugins detected", allocator_plugin_config="capacity=0"
        )

    def test_allocator_plugin_rejects_probe_error(self):
        self.install_test_plugin(name="a-present.so")
        self.install_test_plugin("memfd_allocator_plugin_probe_error.so", "b-error.so")
        self.assert_plugin_refused("allocator plugin probe failed")

    def test_allocator_plugin_rejects_unsafe_directory(self):
        self.install_test_plugin()
        for mode in (0o775, 0o757):
            with self.subTest(mode=oct(mode)):
                self.plugins.chmod(mode)
                self.assert_plugin_refused("unsafe allocator plugin directory")
        self.plugins.chmod(0o755)
        target = self.root / "plugin-dir"
        self.plugins.rename(target)
        self.plugins.symlink_to(target, target_is_directory=True)
        self.assert_plugin_refused("cannot open allocator plugin directory")

    def test_allocator_plugin_rejects_writable_ancestor_with_missing_directory(self):
        parent = self.plugins.parent
        parent.chmod(0o775)
        self.assert_plugin_refused("unsafe allocator plugin directory")
        log = self.log.read_text()
        self.assertIn("Fix the directory ownership or permissions", log)
        self.assertIn("--allocator-plugin=none", log)

    def test_allocator_plugin_rejects_missing_directory_under_sticky_ancestor(self):
        self.plugins.parent.chmod(0o1777)
        self.assert_plugin_refused("cannot open allocator plugin directory")

    def test_allocator_plugin_accepts_repeated_leading_slashes(self):
        plugin = self.install_test_plugin()
        self.start(allocator_plugin_directory="//lib/maru/allocator-plugins")
        self.assertEqual(self.stats(), {})
        self.assertIn(f"allocator_plugin={plugin}\n", self.ctl("status")[1])
        self.stop()

    def test_allocator_plugin_rejects_symlink_to_ancestor(self):
        self.install_test_plugin()
        parent = self.plugins.parent
        target = parent.with_name("other")
        parent.rename(target)
        parent.symlink_to(target, target_is_directory=True)
        self.assert_plugin_refused("cannot open allocator plugin directory")

    def test_allocator_plugin_none_forces_dax(self):
        self.install_test_plugin()
        self.plugins.chmod(0o775)
        self.start(allocator_plugin="none")
        self.assertFalse((self.state / "rm.sock").exists())
        self.assertNotIn("socket=", (self.state / "rm.conf").read_text())
        self.check_stats()
        self.assertNotIn("allocator_plugin=", self.ctl("status")[1])
        self.stop()

    def test_allocator_plugin_default_socket_path_is_absolute(self):
        self.install_test_plugin()
        self.start(relative_state_dir=True)
        path = Path(os.path.realpath(self.state)) / "rm.sock"
        self.assertTrue(path.is_socket())
        self.assertIn(f"socket={path}\n", (self.state / "rm.conf").read_text())
        self.stop()

    def test_allocator_plugin_rejects_line_breaks_in_default_socket_path(self):
        self.install_test_plugin()
        with tempfile.TemporaryDirectory(prefix="maru-rm-path-") as parent:
            self.root = self.root.rename(Path(parent) / "with\nline-break")
            self.state = self.root / "state"
            try:
                self.start(expected_failure=True)
                self.assertIn(
                    "socket path must not contain line breaks", self.log.read_text()
                )
            finally:
                self.cleanup_process()

    def test_allocator_plugin_name_limits_discovery(self):
        self.install_test_plugin(name="a.so")
        chosen = self.install_test_plugin(name="b.so")
        self.install_test_plugin("memfd_allocator_plugin_bad_abi.so")
        self.start(allocator_plugin="b")
        self.assertTrue((self.state / "rm.sock").is_socket())
        self.assertEqual(self.stats(), {})
        self.assertIn(f"allocator_plugin={chosen}\n", self.ctl("status")[1])
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        self.node_alloc(b"node-a", b"e1", 2, path=b"")
        self.stop()

    def test_allocator_plugin_rejects_unavailable_name(self):
        self.install_test_plugin("memfd_allocator_plugin_absent.so", "absent.so")
        self.install_test_plugin("memfd_allocator_plugin_probe_error.so", "error.so")
        for name, message in (
            ("missing", "cannot open allocator plugin"),
            ("absent", "backing allocator is not installed"),
            ("error", "allocator plugin probe failed"),
            (str(self.root / "plugin.so"), "--allocator-plugin needs a name"),
        ):
            with self.subTest(name=name):
                self.assert_plugin_refused(message, allocator_plugin=name)

    def test_node_ownership_over_tcp(self):
        self.start()
        status, rm_id, lease_ms, regions = self.node_claim(b"node-a", b"e1", 1)
        self.assertEqual((status, len(rm_id), lease_ms, regions), (0, 32, 900000, []))
        handle = self.node_alloc(b"node-a", b"e1", 2)
        # A retransmit is answered from the cache, never applied twice.
        self.assertEqual(self.node_alloc(b"node-a", b"e1", 2), handle)
        self.check_stats({"/dev/dax0.0": 1})
        self.access(handle)

        # A new run takes the node over; the earlier one is fenced.
        status, _, _, regions = self.node_claim(b"node-a", b"e2", 3)
        self.assertEqual(status, 0)
        self.assertEqual(
            [(r[0], r[1], r[2]) for r in regions], [(handle, ALIGN, "/dev/dax0.0")]
        )
        self.assertEqual(len(regions[0][3]), 36)
        self.node_alloc(b"node-a", b"e1", 4, -errno.ESTALE)
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 5), -errno.ESTALE)
        renew = self.node_request(23, b"node-a", b"e2", 6)
        self.assertEqual(struct.unpack("<iIQ", renew), (0, 0, 900000))
        free = HANDLE.pack(*handle)
        self.assertEqual(self.node_status(21, b"node-a", b"e1", 7, free), -errno.ESTALE)
        # A node is bound to the host of its first claim.
        other = socket.create_connection(
            ("127.0.0.1", int((self.root / "port").read_text())), timeout=REQUEST_S
        )
        mine, self.connection = self.connection, other
        my_id, self.client_id = self.client_id, struct.pack("<H", 12) + b"other-host:1"
        try:
            self.assertEqual(self.node_status(17, b"node-a", b"e3", 1), -errno.EEXIST)
        finally:
            other.close()
            self.connection, self.client_id = mine, my_id

        # The node outlives its process, its connection and the RM.
        self.stop(signal.SIGKILL)
        self.start()
        status, rm_id_again, _, regions = self.node_claim(b"node-a", b"e2", 8)
        self.assertEqual((status, rm_id_again), (0, rm_id))
        self.assertEqual(regions[0][0], handle)
        self.access(handle)
        code, output = self.ctl("allocations")
        self.assertEqual(code, 0, output)
        self.assertIn("client=@node:node-a owner=node node=node-a epoch=e2", output)
        code, output = self.ctl("status")
        self.assertIn(f"rm_id={rm_id} nodes=1", output)
        code, output = self.ctl("release-node", "node-a")
        self.assertEqual(code, 1, output)
        self.assertIn(f"region={handle[0]} ", output)
        code, output = self.ctl("release-node", "node-a", "--confirm")
        self.assertEqual(code, 0, output)
        # Released, and no other run claimed it since: fenced, not stale.
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 9), -errno.EKEYEXPIRED)
        self.check_stats()

        # NODE_RELEASE frees every region and forgets the node.
        self.assertEqual(self.node_claim(b"node-b", b"e1", 10)[0], 0)
        self.node_alloc(b"node-b", b"e1", 11)
        self.node_alloc(b"node-b", b"e1", 12)
        released = self.node_request(25, b"node-b", b"e1", 13)
        self.assertEqual(struct.unpack("<iI", released), (0, 2))
        self.assertEqual(self.node_request(25, b"node-b", b"e1", 13), released)
        self.assertEqual(self.node_status(25, b"node-b", b"e1", 14), -errno.ESTALE)
        self.check_stats()
        self.stop()
        self.checkpoint(0)

    def test_retransmit_cache_keys(self):
        """A reply is replayed only for the same request: same type, client,
        request id and, for a node request, the same run."""
        self.start()
        path = b"/dev/dax0.0"
        alloc = struct.pack("<QII", ALIGN, len(path), 0) + path + self.client_id
        response = self.request(1, alloc + struct.pack("<Q", 5))
        handle = HANDLE.unpack_from(response, 8)
        # Another type with the same request id is a new request.
        free = HANDLE.pack(*handle) + self.client_id + struct.pack("<Q", 5)
        self.assertEqual(struct.unpack("<i", self.request(3, free)), (0,))
        self.check_stats()

        # A restarted run (same hostname:pid, request ids from the start
        # again) is never answered with the earlier run's replies.
        self.assertEqual(self.node_claim(b"node-a", b"e1", 7)[0], 0)
        first = self.node_alloc(b"node-a", b"e1", 8)
        status, _, _, regions = self.node_claim(b"node-a", b"e2", 7)
        self.assertEqual((status, [r[0] for r in regions]), (0, [first]))
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 9), -errno.ESTALE)
        second = self.node_alloc(b"node-a", b"e2", 8)
        self.assertNotEqual(second, first)
        self.assertEqual(self.node_alloc(b"node-a", b"e2", 8), second)  # Retransmit.
        self.check_stats({"/dev/dax0.0": 2})
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 7), 0)
        self.stop()

    def test_a_resend_of_an_ended_run_is_not_replayed(self):
        """A reply is replayed only while its run is the node's current run;
        a resent claim of an ended run claims nothing."""
        self.start(hold_grace=1)
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        first = self.node_alloc(b"node-a", b"e1", 2)
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 3), 0)
        held = self.node_alloc(b"node-a", b"e1", 10)
        self.assertEqual(self.node_hold(b"node-a", b"e1", held, b"w1", 11)[0], 0)
        free = HANDLE.pack(*self.node_alloc(b"node-a", b"e1", 12))
        self.assertEqual(self.node_status(21, b"node-a", b"e1", 13, free), 0)
        status, _, _, regions = self.node_claim(b"node-a", b"e2", 4)
        self.assertEqual(status, 0)
        self.assertEqual(sorted(r[0] for r in regions), sorted([first, held]))
        # Run e1's requests again, as after lost replies.
        stale = -errno.ESTALE
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 3), stale)
        self.node_alloc(b"node-a", b"e1", 2, stale)
        self.assertEqual(self.node_hold(b"node-a", b"e1", held, b"w1", 11)[0], stale)
        self.assertEqual(self.node_status(21, b"node-a", b"e1", 13, free), stale)
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], -errno.ESTALE)
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 5), 0)  # still e2's
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 5), 0)  # replayed
        # After a restart the cache is gone; run e1 has still ended.
        self.stop(signal.SIGKILL)
        self.start(hold_grace=1)
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], -errno.ESTALE)
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 7), 0)
        # A released run's release is replayed; its other resends are refused.
        released = self.node_request(25, b"node-a", b"e2", 6)
        self.assertEqual(struct.unpack("<iI", released), (0, 2))
        self.assertEqual(self.node_request(25, b"node-a", b"e2", 6), released)
        self.assertEqual(self.node_status(23, b"node-a", b"e2", 5), -errno.EKEYEXPIRED)
        self.assertEqual(self.node_claim(b"node-a", b"e2", 4)[0], -errno.ESTALE)
        # The held region drains until the RM drops its gone holder.
        deadline = time.monotonic() + START_S
        while self.stats()["/dev/dax0.0"][2] != SIZE - ALIGN:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.1)
        self.check_stats()
        self.stop()

    def test_a_resent_failed_claim_runs_again(self):
        """A claim that failed took nothing: its resend is a new claim."""
        self.start()
        (self.state / "nodes.tmp").mkdir()  # the table cannot be written
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], -errno.EISDIR)
        (self.state / "nodes.tmp").rmdir()
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 2), 0)
        self.check_stats()
        self.stop()

    def test_a_resent_claim_of_a_forgotten_run_is_refused(self):
        """A claim already handled is not run again for a run that is not the
        node's current one, even once the table no longer lists it."""
        self.start()
        self.assertEqual(self.node_claim(b"node-a", b"e0", 1)[0], 0)
        self.node_alloc(b"node-a", b"e0", 2)
        self.assertEqual(self.node_status(25, b"node-a", b"e0", 3), 0)
        for i in range(1, MAX_ENDED_RUNS + 2):  # e0 drops out of the table
            self.assertEqual(self.node_claim(b"node-a", b"e%d" % i, 10 + i)[0], 0)
        last = b"e%d" % (MAX_ENDED_RUNS + 1)
        self.assertNotIn("ended node-a e0\n", (self.state / "nodes").read_text())
        self.assertEqual(self.node_claim(b"node-a", b"e0", 1)[0], -errno.ESTALE)
        self.assertEqual(self.node_status(23, b"node-a", last, 1000), 0)
        self.node_alloc(b"node-a", b"e0", 2, -errno.ESTALE)
        self.check_stats()
        self.stop()

    @staticmethod
    def pid_start(pid):
        """Field 22 of /proc/<pid>/stat, as the RM reads it."""
        stat = Path(f"/proc/{pid}/stat").read_text()
        return int(stat[stat.rindex(")") + 2 :].split()[19])

    def node_hold(
        self, node, epoch, handle, holder, request_id, pid=2147483647, start=1, fds=None
    ):
        """A worker on this host, in this boot and pid namespace; by default
        one whose process is gone. Returns the status and the reply."""
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip().encode()
        ns = os.stat("/proc/self/ns/pid").st_ino
        fixed = HANDLE.pack(*handle) + struct.pack(
            "<IIIIIIQQ",
            len(node),
            len(epoch),
            len(holder),
            len(boot),
            pid,
            0,
            start,
            ns,
        )
        payload = fixed + node + epoch + holder + boot + self.client_id
        response = self.request(27, payload + struct.pack("<Q", request_id), fds=fds)
        return struct.unpack_from("<i", response)[0], response

    def map_hold(
        self,
        handle,
        holder,
        pid=2147483647,
        start=1,
        expected_kind=None,
        *,
        flags=0,
        fds=None,
    ):
        """A process on this host, in this boot and pid namespace, maps the
        region; by default one that is gone."""
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip().encode()
        ns = os.stat("/proc/self/ns/pid").st_ino
        fixed = HANDLE.pack(*handle) + struct.pack(
            "<IIIIQQ", len(holder), len(boot), pid, flags, start, ns
        )
        return self.request(
            31, fixed + holder + boot + self.client_id, expected_kind, fds
        )

    def test_map_hold_over_tcp(self):
        """A region reclaimed from a gone owner stays out of use while a
        process maps it (maru#115)."""
        self.start(hold_grace=1)
        me = (os.getpid(), self.pid_start(os.getpid()))
        # maru-server 1: a process of this host that is gone, so the reaper
        # reclaims its region within a second. The Handler's hold must be
        # there first; if the reaper won, allocate again.
        mine = (self.connection, self.client_id)
        port = int((self.root / "port").read_text())
        gone = f"{socket.gethostname()}:2147483647".encode()
        deadline = time.monotonic() + START_S
        while True:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            self.connection = socket.create_connection(
                ("127.0.0.1", port), timeout=REQUEST_S
            )
            self.client_id = struct.pack("<H", len(gone)) + gone
            handle = self.allocate()
            self.connection.close()
            self.connection, self.client_id = mine
            reply = self.map_hold(handle, b"handler-a", *me)
            again = self.map_hold(handle, b"handler-a", *me)
            gone_reply = self.map_hold(handle, b"gone")
            if all(struct.unpack_from("<i", r)[0] == 0 for r in (reply, gone_reply)):
                break
        path_len = struct.unpack_from("<I", reply, 4)[0]
        self.assertEqual(reply[8 : 8 + path_len], b"/dev/dax0.0")
        self.assertEqual(struct.unpack_from("<QQ", reply, 8 + path_len), handle[1:3])
        self.assertEqual(again, reply)  # Sent twice: no change.

        # A bad token is an error reply; a bad name is the request's status;
        # the host comes from client_id, so it is required.
        bad = (*handle[:3], handle[3] ^ 1)
        reply = self.map_hold(bad, b"handler-b", *me, expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", reply)[0], -errno.EACCES)
        reply = self.map_hold(handle, b"handler b", *me)
        self.assertEqual(struct.unpack_from("<iI", reply), (-errno.EINVAL, 0))
        fixed = HANDLE.pack(*handle) + struct.pack("<IIIIQQ", 1, 0, *me[:1], 0, 0, 0)
        reply = self.request(31, fixed + b"h", expected_kind=255)
        self.assertEqual(struct.unpack_from("<i", reply)[0], -errno.EINVAL)

        # The owner is reclaimed: the region reads as freed, and its range
        # goes to nobody while handler-a maps it, across a restart too.
        while self.access_status(handle) != -errno.ENOENT:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.1)
        self.assertIn("draining until unheld", self.log.read_text())
        other = self.allocate()
        self.assertNotEqual(other[1], handle[1])
        # The reaper drops the hold of the process it sees gone, not the live one's.
        while "gone[" in self.ctl("allocations")[1]:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.2)
        self.assertIn("hold of gone dropped", self.log.read_text())
        self.stop()
        self.start(hold_grace=1)
        listing = self.ctl("allocations")[1]
        self.assertIn(
            f"held_by=handler-a[epoch=-,host={socket.gethostname()},", listing
        )
        self.assertIn(" draining", listing)
        self.check_stats({"/dev/dax0.0": 2})
        time.sleep(1.5)  # Past the reaper and the hold grace: alive, so kept.
        self.check_stats({"/dev/dax0.0": 2})

        # handler-a unmaps: the range is handed out again.
        self.assertEqual(self.unhold(handle, b"handler-a", b"handler-a"), 0)
        self.check_stats({"/dev/dax0.0": 1})
        self.assertEqual(self.allocate()[1], handle[1])
        self.stop()

    def test_node_hold_over_tcp(self):
        self.start(hold_grace=1)
        self.assertEqual(self.node_claim(b"node-a", b"e1", 1)[0], 0)
        handle = self.node_alloc(b"node-a", b"e1", 2)
        me = (os.getpid(), self.pid_start(os.getpid()))
        status, reply = self.node_hold(b"node-a", b"e1", handle, b"w1", 3, *me)
        self.assertEqual(status, 0)
        path_len = struct.unpack_from("<I", reply, 4)[0]
        self.assertEqual(reply[8 : 8 + path_len], b"/dev/dax0.0")
        self.assertEqual(struct.unpack_from("<QQ", reply, 8 + path_len), handle[1:3])
        # A retransmit is answered from the cache, never applied twice.
        self.assertEqual(self.unhold(handle, b"w1", b"w1"), 0)
        self.assertEqual(
            self.node_hold(b"node-a", b"e1", handle, b"w1", 3, *me), (0, reply)
        )
        self.assertIn("holds=0 ", self.ctl("status")[1])

        # A new run sees who maps the region; the earlier run holds no more.
        self.assertEqual(self.node_hold(b"node-a", b"e1", handle, b"w1", 4, *me)[0], 0)
        self.assertEqual(self.node_hold(b"node-a", b"e1", handle, b"w2", 5)[0], 0)
        status, _, _, regions = self.node_claim(b"node-a", b"e2", 6)
        self.assertEqual(status, 0)
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        ns = os.stat("/proc/self/ns/pid").st_ino
        self.assertEqual(
            sorted(regions[0][4]),
            [
                ("w1", "e1", socket.gethostname(), boot, *me, ns),
                ("w2", "e1", socket.gethostname(), boot, 2147483647, 1, ns),
            ],
        )
        status = self.node_hold(b"node-a", b"e1", handle, b"w3", 7)[0]
        self.assertEqual(status, -errno.ESTALE)

        # Freed while held: out of use until the reaper drops w2 (gone) and
        # w1 unholds.
        free = HANDLE.pack(*handle)
        self.assertEqual(self.node_status(21, b"node-a", b"e2", 8, free), 0)
        deadline = time.monotonic() + START_S
        while "w2[" in self.ctl("allocations")[1]:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.2)
        self.assertIn("hold of w2 dropped", self.log.read_text())
        self.check_stats({"/dev/dax0.0": 1})
        self.assertEqual(self.unhold(handle, b"w1", b"w1"), 0)
        self.assertEqual(self.unhold(handle, b"w1", b"w1"), 0)
        self.check_stats()
        self.stop()

    def test_node_lease_expires(self):
        self.start(node_lease=1)
        status, _, lease_ms, _ = self.node_claim(b"node-a", b"e1", 1)
        self.assertEqual((status, lease_ms), (0, 1000))
        self.node_alloc(b"node-a", b"e1", 2)
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 3), 0)
        self.check_stats({"/dev/dax0.0": 1})
        deadline = time.monotonic() + START_S
        while self.stats()["/dev/dax0.0"][2] != SIZE - ALIGN:
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.1)
        self.assertIn("did not renew", self.log.read_text())
        # A resend of the renewal is not replayed once the lease ran out.
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 3), -errno.EKEYEXPIRED)
        self.assertEqual(self.node_status(23, b"node-a", b"e1", 4), -errno.EKEYEXPIRED)
        self.stop()

    def connect_unix(self, path):
        """A connection to the RM's Unix socket, in place of the TCP one;
        returns the TCP one."""
        unix = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        unix.settimeout(REQUEST_S)
        try:
            unix.connect(str(path))
        except OSError:
            unix.close()
            raise
        tcp, self.connection = self.connection, unix
        return tcp

    def test_unix_socket_is_off_until_requested(self):
        path = self.state / "rm.sock"
        self.start()
        self.assertFalse(path.exists())
        self.assertTrue((self.state / "admin.sock").is_socket())
        self.assertIn("socket     : off", self.log.read_text())
        self.assertNotIn("socket=", (self.state / "rm.conf").read_text())
        self.check_stats()
        self.stop()

        self.start(socket_name="state/rm.sock")
        self.assertTrue(path.is_socket())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertIn(f"socket={path}\n", (self.state / "rm.conf").read_text())
        self.check_stats()
        self.stop()

    def test_tcp_and_admin_start_in_a_group_writable_state_directory(self):
        self.state.chmod(0o775)
        self.start()
        self.assertFalse((self.state / "rm.sock").exists())
        self.assertTrue((self.state / "admin.sock").is_socket())
        self.check_stats()
        self.stop()

    def test_unix_socket_ignores_group_while_off(self):
        self.start(socket_group="unused/group")
        self.assertFalse((self.state / "rm.sock").exists())
        self.assertEqual(
            self.log.read_text().count("socket off, --socket-group unused"), 1
        )
        self.check_stats()
        self.stop()

    def test_unix_socket_serves_the_tcp_protocol(self):
        self.start(socket_name="state/rm.sock")
        handle = self.allocate()
        over_tcp = self.stats()
        tcp = self.connect_unix(self.state / "rm.sock")
        self.addCleanup(tcp.close)
        self.assertEqual(self.stats(), over_tcp)
        self.access(handle)
        self.free(handle)
        self.check_stats()
        self.stop()
        self.assertFalse((self.state / "rm.sock").exists())

    def test_unix_socket_can_use_a_custom_path(self):
        path = self.root / ("r" * (106 - len(os.fsencode(self.root))))
        self.start(socket_name=path.name)
        self.assertFalse((self.state / "rm.sock").exists())
        tcp = self.connect_unix(path)
        self.addCleanup(tcp.close)
        self.check_stats()
        self.stop()
        self.assertFalse(path.exists())

    def test_unix_socket_can_use_former_lock_names(self):
        for name in (
            "admin.sock.lock",
            ".maru-socket-lock-admin.sock",
            ".MARU-SOCKET-LOCK-ADMIN.SOCK",
        ):
            with self.subTest(name=name):
                path = self.state / name
                self.start(socket_name=str(path.relative_to(self.root)))
                tcp = self.connect_unix(path)
                self.addCleanup(tcp.close)
                self.check_stats()
                self.stop()
                self.assertFalse(path.exists())

    def test_unix_socket_starts_with_a_restrictive_umask(self):
        self.start(socket_name="state/rm.sock", umask=0o200)
        mode = stat.S_IMODE((self.state / "rm.sock").stat().st_mode)
        self.assertEqual(mode, 0o600)
        self.check_stats()
        self.stop()

    def test_unix_socket_is_owner_only_unless_a_group_is_given(self):
        gid = os.getegid()
        candidates = set(os.getgroups()) - {gid}
        if os.geteuid() == 0:
            candidates.add(gid + 1)
        gid_map = [
            tuple(map(int, line.split()))
            for line in Path("/proc/self/gid_map").read_text().splitlines()
        ]
        inherited = next(
            (
                group
                for group in sorted(candidates)
                if any(start <= group < start + count for start, _, count in gid_map)
            ),
            None,
        )
        if inherited is not None:
            os.chown(self.state, -1, inherited)
            self.state.chmod(0o2755)
        self.start(socket_name="state/rm.sock", umask=0)
        sock = os.lstat(self.state / "rm.sock")
        self.assertEqual(stat.S_IMODE(sock.st_mode), 0o600)
        if inherited is not None:
            self.assertEqual(sock.st_gid, inherited)
        self.stop()
        groups = [gid]
        try:
            groups.append(grp.getgrgid(gid).gr_name)
        except KeyError:
            pass  # A gid without a group entry, as under docker run --user uid:gid.
        for group in groups:
            self.start(socket_name="state/rm.sock", socket_group=group, umask=0)
            sock = os.lstat(self.state / "rm.sock")
            self.assertEqual(stat.S_IMODE(sock.st_mode), 0o660, group)
            self.assertEqual(sock.st_gid, gid, group)
            self.stop()

    def test_unix_socket_needs_an_absolute_path(self):
        for argument in ("rm.sock", "./rm.sock", "state/rm.sock", ""):
            with self.subTest(argument=argument):
                self.start(socket_argument=argument, expected_failure=True)
                self.assertIn("--socket needs an absolute path", self.log.read_text())
                self.assertFalse((self.state / "rm.conf").exists())

    def test_unix_socket_group_must_be_a_name_or_plain_digits(self):
        gid = os.getgid()
        for group in (f" {gid}", f"+{gid}", f"{gid} ", ""):
            with self.subTest(group=group):
                self.start(
                    socket_name="state/rm.sock",
                    socket_group=group,
                    expected_failure=True,
                )
                self.assertIn("unknown socket-group", self.log.read_text())
                self.assertFalse((self.state / "rm.sock").exists())

    def test_unix_socket_rejects_line_breaks_before_writing_config(self):
        for separator in ("\r", "\n"):
            with self.subTest(separator=separator):
                self.start(socket_name=f"rm{separator}.sock", expected_failure=True)
                self.assertIn("path must not contain line breaks", self.log.read_text())
                self.assertFalse((self.state / "rm.conf").exists())

    def test_unix_socket_refuses_a_writable_parent(self):
        self.state.chmod(0o775)
        self.start(
            socket_name="state/rm.sock", expected_failure=True, expect_tcp_bind=True
        )
        self.assertIn("cannot create socket", self.log.read_text())
        self.assertFalse((self.state / "rm.sock").exists())

    def test_unix_socket_does_not_replace_an_endpoint_on_probe_error(self):
        path = self.root / "custom.sock"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as existing:
            existing.bind(str(path))
            existing.listen(1)
            inode = path.stat().st_ino
            self.start(
                expected_failure=True,
                socket_name=path.name,
                deny_socket_probe=True,
                expect_tcp_bind=True,
            )
            self.assertIn("cannot create socket", self.log.read_text())
            self.assertEqual(path.stat().st_ino, inode)

    def test_unix_socket_does_not_lock_the_public_parent(self):
        path = self.root / "custom.sock"
        directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX)
            self.start(socket_name=path.name)
            self.stop()
            self.assertFalse(path.exists())
        finally:
            os.close(directory)

    @staticmethod
    def leave_socket(directory):
        # A /proc/self/fd path stays within sun_path however long the temp root is.
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as left:
                left.bind(f"/proc/self/fd/{fd}/socket")
        finally:
            os.close(fd)

    def test_unix_socket_removes_a_stage_left_by_a_killed_rm(self):
        path = self.root / "custom.sock"
        stage = self.root / ".maru-socket-stage-dead00"
        stage.mkdir(mode=0o700)
        self.leave_socket(stage)
        self.start(socket_name=path.name)
        self.assertFalse(stage.exists())
        self.assertEqual(
            sorted(entry.name for entry in self.root.glob(".maru-socket-*")),
            [".maru-socket-locks"],
        )
        self.stop()
        self.assertFalse(path.exists())

    def test_unix_socket_keeps_what_is_not_a_stage(self):
        path = self.root / "custom.sock"
        regular = self.root / ".maru-socket-stage-file00"
        regular.mkdir(mode=0o700)
        (regular / "socket").write_text("not a socket")
        public = self.root / ".maru-socket-stage-open00"
        public.mkdir()
        public.chmod(0o755)
        self.leave_socket(public)
        self.start(socket_name=path.name)
        self.stop()
        self.assertEqual((regular / "socket").read_text(), "not a socket")
        self.assertTrue((public / "socket").is_socket())

    def test_unix_socket_refuses_a_public_lock_directory(self):
        path = self.root / "custom.sock"
        lock_dir = self.root / ".maru-socket-locks"
        lock_dir.mkdir()
        lock_dir.chmod(0o755)
        self.start(
            expected_failure=True,
            socket_name=path.name,
            expect_tcp_bind=True,
        )
        self.assertIn("Permission denied", self.log.read_text())
        self.assertFalse(path.exists())

    def test_unix_socket_bounds_lock_wait_at_start_and_stop(self):
        path = self.root / "custom.sock"
        lock_dir = self.root / ".maru-socket-locks"
        lock_dir.mkdir(mode=0o700)
        directory = os.open(lock_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX)
            self.start(
                expected_failure=True,
                socket_name=path.name,
                expect_tcp_bind=True,
            )
            self.assertIn("Connection timed out", self.log.read_text())
            self.assertFalse(path.exists())
            fcntl.flock(directory, fcntl.LOCK_UN)
            self.start(socket_name=path.name)
            fcntl.flock(directory, fcntl.LOCK_EX)
            self.stop()
            self.assertIn(f"cannot remove Unix socket {path}", self.log.read_text())
            self.assertIn("Connection timed out", self.log.read_text())
            self.assertTrue(path.is_socket())
        finally:
            os.close(directory)
        self.start(socket_name=path.name)
        self.stop()
        self.assertFalse(path.exists())

    def test_unix_socket_shutdown_leaves_a_replaced_entry_alone(self):
        path = self.root / "custom.sock"
        self.start(socket_name=path.name)
        path.unlink()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as replacement:
            replacement.bind(str(path))
            replacement.listen(1)
            inode = path.stat().st_ino
            self.stop()
            self.assertEqual(path.stat().st_ino, inode)

    def test_unix_socket_shutdown_needs_no_new_descriptors(self):
        self.start(socket_name="state/rm.sock")
        self.allocate()
        _, hard = resource.prlimit(self.process.pid, resource.RLIMIT_NOFILE)
        resource.prlimit(self.process.pid, resource.RLIMIT_NOFILE, (0, hard))
        self.stop(expected_status=1)
        self.assertIn("shutdown checkpoint not written", self.log.read_text())
        for name in ("rm.sock", "admin.sock"):
            self.assertFalse((self.state / name).exists(), name)

    def client(self, family):
        """Another connection. Over TCP its receive buffer soon fills up."""
        client = socket.socket(family, socket.SOCK_STREAM)
        self.addCleanup(client.close)
        client.settimeout(REQUEST_S)
        if family == socket.AF_UNIX:
            client.connect(str(self.state / "rm.sock"))
        else:
            client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            client.connect(self.connection.getpeername())
        return client

    def wait_until(self, ready, message):
        deadline = time.monotonic() + 10
        while not ready():
            self.assertLess(
                time.monotonic(), deadline, f"{message}: {self.log.read_text()}"
            )
            time.sleep(0.01)

    @staticmethod
    def queued(client, request):
        return struct.unpack("i", fcntl.ioctl(client, request, bytes(4)))[0]

    def rm_end(self, client):
        """What /proc/net/tcp calls the RM's end of a TCP connection."""
        return [
            f"{struct.unpack('=I', socket.inet_aton(host))[0]:08X}:{port:04X}"
            for host, port in (client.getpeername(), client.getsockname())
        ]

    @staticmethod
    def rm_receive_queue(rm_end):
        """Bytes the RM has not read yet; None if it closed the connection."""
        for row in Path("/proc/net/tcp").read_text().splitlines()[1:]:
            fields = row.split()
            if fields[1:4] == [*rm_end, "01"]:
                return int(fields[4].split(":")[1], 16)
        return None

    def unread_by_rm(self, client):
        in_flight = self.queued(client, termios.TIOCOUTQ)
        if client.family == socket.AF_UNIX or in_flight:
            return in_flight
        return self.rm_receive_queue(self.rm_end(client))

    @staticmethod
    def send_unread_requests(client):
        """Ask for many replies and read none. The requests are whole and fit in
        the RM's receive buffer: it never waits for one, only to send."""
        client.sendall(WIRE_HEADER.pack(0x4D415255, 2, 5, 0) * UNREAD_REQUESTS)

    def stop_with_stuck_client(self):
        self.process.send_signal(signal.SIGTERM)
        try:
            status = self.process.wait(timeout=STUCK_CLIENT_STOP_S)
        except subprocess.TimeoutExpired:
            self.fail(
                f"RM still running {STUCK_CLIENT_STOP_S} s after SIGTERM: "
                f"{self.log.read_text()}"
            )
        self.assertEqual(status, 0, self.log.read_text())

    def stop_with_unread_replies(self, family):
        self.start(socket_name="state/rm.sock", small_send_buffer=True)
        reply_size = WIRE_HEADER.size + len(self.request(5))
        client = self.client(family)
        self.send_unread_requests(client)
        self.wait_until(
            lambda: self.queued(client, termios.FIONREAD) > 0, "RM sent no reply"
        )
        unread, seen = self.queued(client, termios.FIONREAD), 0
        while unread != seen:
            seen = unread
            time.sleep(0.5)
            unread = self.queued(client, termios.FIONREAD)
        self.assertLess(unread, UNREAD_REQUESTS * reply_size, "RM sent every reply")
        self.stop_with_stuck_client()

    def test_sigterm_with_unread_replies_over_tcp(self):
        self.stop_with_unread_replies(socket.AF_INET)

    def test_sigterm_with_unread_replies_over_unix(self):
        self.stop_with_unread_replies(socket.AF_UNIX)

    def test_sigterm_with_partial_requests(self):
        self.start(socket_name="state/rm.sock")
        for family, part in (
            (socket.AF_INET, WIRE_HEADER.pack(0x4D415255, 2, 5, 0)[:4]),
            (socket.AF_UNIX, WIRE_HEADER.pack(0x4D415255, 2, 1, 64) + bytes(8)),
        ):
            client = self.client(family)
            client.sendall(part)
            self.wait_until(
                lambda client=client: self.unread_by_rm(client) == 0,
                "no worker is reading the partial request",
            )
        self.stop_with_stuck_client()

    def test_sigterm_waits_for_a_slow_allocation_reply(self):
        self.install_test_plugin()
        self.start(allocator_plugin_config="delay_ms=5000")
        client = self.client(socket.AF_UNIX)
        payload = struct.pack("<QII", ALIGN, 0, 1) + self.client_id
        client.sendall(WIRE_HEADER.pack(0x4D415255, 2, 1, len(payload)) + payload)
        self.wait_until(
            lambda: "test plugin: allocating" in self.log.read_text(),
            "the allocation did not start",
        )
        self.process.send_signal(signal.SIGTERM)
        self.connection.close()
        self.connection = client
        reply = self.receive(WIRE_HEADER.size + 54)
        self.assertEqual(WIRE_HEADER.unpack_from(reply), (0x4D415255, 2, 2, 54))
        self.assertEqual(struct.unpack_from("<i", reply, WIRE_HEADER.size)[0], 0)
        self.assertEqual(self.process.wait(timeout=STOP_S), 0, self.log.read_text())
        self.assertIn("shutting down", self.log.read_text())

    def assert_unread_client_is_dropped(self, name, kind, payload):
        """Send one request over and over on a Unix socket and read no reply until
        the RM closes the connection. Only the last reply may be cut short.
        Returns the kind and payload of every complete reply, and how many fds
        came with them."""
        client = self.client(socket.AF_UNIX)
        client.setblocking(False)
        request = WIRE_HEADER.pack(0x4D415255, 2, kind, len(payload)) + payload
        poll = select.poll()
        poll.register(client, select.POLLOUT)
        deadline = time.monotonic() + 5
        closed = False
        while not closed:
            self.assertLess(
                time.monotonic(), deadline, f"{name}: RM kept a client that never reads"
            )
            for _, events in poll.poll(100):
                closed = bool(events & select.POLLHUP)
                if not closed:
                    try:
                        client.send(request)
                    except (BlockingIOError, BrokenPipeError, ConnectionResetError):
                        pass
        received = bytearray()
        passed = 0
        try:
            while True:
                part, fds, flags, _ = socket.recv_fds(client, 1 << 16, 1)
                for fd in fds:
                    os.close(fd)
                if not part:
                    break
                self.assertFalse(flags & socket.MSG_CTRUNC, name)
                received += part
                passed += len(fds)
        except ConnectionResetError:
            pass
        offset = 0
        replies = []
        while offset + WIRE_HEADER.size <= len(received):
            magic, version, reply_kind, size = WIRE_HEADER.unpack_from(received, offset)
            self.assertEqual(
                (magic, version), (0x4D415255, 2), f"{name}: {len(replies)}"
            )
            self.assertIn(reply_kind, (kind + 1, 255), name)
            offset += WIRE_HEADER.size
            if offset + size <= len(received):
                replies.append((reply_kind, bytes(received[offset : offset + size])))
            offset += size
        self.assertGreater(len(replies), 10, name)
        return replies, passed

    def test_unread_replies_do_not_hold_a_worker(self):
        self.start(socket_name="state/rm.sock", send_timeout_divisor=300)
        path = b"/dev/dax0.0"
        alloc = struct.pack("<QII", ALIGN, len(path), 0) + path + self.client_id
        alloc += struct.pack("<Q", 1)
        handle = HANDLE.unpack_from(self.request(1, alloc), 8)
        freed = HANDLE.pack(*self.allocate()) + self.client_id + struct.pack("<Q", 2)
        self.request(3, freed)
        bad = HANDLE.pack(*handle[:3], handle[3] ^ 1)
        names = struct.pack("<II", 1, 1) + b"hi" + self.client_id
        map_hold = bad + struct.pack("<IIIIQQ", 1, 1, 0, 0, 0, 0) + b"hb"
        for name, kind, payload in (
            ("stats", 5, b""),
            ("alloc resent", 1, alloc),
            ("alloc without a client ID", 1, struct.pack("<QII", ALIGN, 0, 0)),
            ("free resent", 3, freed),
            ("free with a bad token", 3, bad + self.client_id),
            ("free without a client ID", 3, bad),
            ("access with a bad token", 9, bad + self.client_id),
            ("hold with a bad token", 11, bad + names),
            ("unhold with a bad token", 13, bad + names),
            ("map hold with a bad token", 31, map_hold + self.client_id),
            ("map hold without a client ID", 31, map_hold),
            ("node claim without a client ID", 17, struct.pack("<II", 1, 1) + b"ne"),
        ):
            self.assert_unread_client_is_dropped(name, kind, payload)
        self.check_stats({"/dev/dax0.0": 1})
        self.stop()

    def test_unread_replies_over_tcp_do_not_hold_a_worker(self):
        self.start(send_timeout_divisor=300, small_send_buffer=True)
        client = self.client(socket.AF_INET)
        rm_end = self.rm_end(client)
        self.wait_until(
            lambda: self.rm_receive_queue(rm_end) is not None,
            "the connection is not in /proc/net/tcp",
        )
        self.send_unread_requests(client)
        self.wait_until(
            lambda: self.rm_receive_queue(rm_end) is None,
            "RM kept a client that never reads",
        )
        self.check_stats({"/dev/dax0.0": 0})
        self.stop()

    def test_unread_fd_replies_do_not_hold_a_worker(self):
        self.install_test_plugin()
        self.start(send_timeout_divisor=300)
        tcp = self.connect_unix(self.state / "rm.sock")
        handle = self.fd_alloc(1)
        self.connection.close()
        self.connection = tcp
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip().encode()
        pid = os.getpid()
        payload = HANDLE.pack(*handle) + struct.pack(
            "<IIIIQQ",
            1,
            len(boot),
            pid,
            1,
            self.pid_start(pid),
            os.stat("/proc/self/ns/pid").st_ino,
        )
        payload += b"h" + boot + self.client_id
        replies, fds = self.assert_unread_client_is_dropped(
            "map hold with an fd", 31, payload
        )
        granted = [
            reply
            for reply_kind, reply in replies
            if reply_kind == 32 and struct.unpack_from("<i", reply)[0] == 0
        ]
        self.assertGreater(len(granted), 10)
        self.assertGreaterEqual(fds, len(granted), "a grant came without its fd")
        self.stop()

    def test_second_instance_is_refused(self):
        self.start()
        handle = self.allocate()
        env = dict(os.environ, MARU_TEST_DAX_ROOT=str(self.root))
        second = subprocess.run(
            [str(DAEMON)], env=env, capture_output=True, text=True, timeout=START_S
        )
        self.assertEqual(second.returncode, 1, second.stdout + second.stderr)
        self.assertIn("cannot lock", second.stdout + second.stderr)
        code, output = self.ctl("status")  # The first RM keeps its admin socket.
        self.assertEqual(code, 0, output)
        self.access(handle)
        self.free(handle)
        self.stop()


if __name__ == "__main__":
    DAEMON = Path(sys.argv.pop(1)).resolve(strict=True)
    if DAEMON.name != "maru_rm_process_test_daemon":
        raise SystemExit("Pass the CMake test-only daemon, not a production RM")
    unittest.main()
