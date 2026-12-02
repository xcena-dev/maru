# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""CPU peer for LocalServer; blocking points are explicit test events."""

import ctypes
import mmap
import os
import socket
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

from maru_common.node_protocol import (
    Budgets,
    process_start_time,
    recv_frame,
    send_frame,
)
from maru_common.serializer import Serializer
from maru_common.storage_types import Key, Location, PoolInfo, PoolKind, make_generation
from maru_handler.client.storage_conn import StorageConn
from maru_storage_service.drivers.ssd import SsdDrain, SsdRunFile
from maru_storage_service.drivers.ssd_alignment import DioAlignment
from maru_storage_service.drivers.ssd_io import Result, SsdExecutor
from maru_storage_service.gpu.local_server import LocalServer
from maru_storage_service.gpu.ssd_ops import Extent, SsdOps
from maru_storage_service.gpu.ssd_staging import Owner, StagingBusyError, StagingLedger
from maru_storage_service.page_table import PageState
from maru_storage_service.pool_manager import PoolManager

PAGE = 4096
STAGING = 4 * PAGE
CODE = 0x1D
LIBC = ctypes.CDLL(None, use_errno=True)
LIBC.mmap.restype = ctypes.c_void_p
LIBC.mmap.argtypes = [
    ctypes.c_void_p,
    ctypes.c_size_t,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_long,
]
LIBC.madvise.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
LIBC.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]


@dataclass
class Request:
    cmd: str
    owner: str = ""
    seq: int = 1
    offsets: list[int] = field(default_factory=list)
    slots: list[int] = field(default_factory=list)
    mapped: dict[str, int] = field(default_factory=dict)


PROGRESS = ThreadPoolExecutor(1, thread_name_prefix="ssd-test-progress")
CLOSER = ThreadPoolExecutor(1, thread_name_prefix="ssd-test-closer")


class WorkerMap:
    def __init__(self, fd, size):
        try:
            addr = LIBC.mmap(
                None, size, mmap.PROT_READ | mmap.PROT_WRITE, mmap.MAP_SHARED, fd, 0
            )
            assert addr != ctypes.c_void_p(-1).value
            assert LIBC.madvise(addr, size, mmap.MADV_DONTFORK) == 0
        finally:
            os.close(fd)
        self.backing = (ctypes.c_ubyte * size).from_address(addr)
        self.size = size
        self.count = 0
        self.live = True
        self.events = 0
        self.closing = False
        self.gate = threading.Lock()
        self.closed = threading.Event()

    def refs(self):
        return sys.getrefcount(self.backing)

    def view(self, off=0):
        with self.gate:
            assert self.live
            return memoryview(self.backing).cast("B")[off : off + PAGE]

    def retire(self):
        with self.gate:
            self.live = False

    def recheck(self, closer=None):
        return PROGRESS.submit(self._check, closer or WorkerMap.unmap)

    def _check(self, closer):
        assert threading.current_thread().name.startswith("ssd-test-progress")
        with self.gate:
            if self.live or self.events or self.closing or self.refs() != BASELINE:
                return False
            self.closing = True
            addr = ctypes.addressof(self.backing)
            self.backing = None
        CLOSER.submit(closer, self, addr)
        return True

    def unmap(self, addr):
        assert threading.current_thread().name.startswith("ssd-test-closer")
        assert LIBC.munmap(addr, self.size) == 0
        self.count += 1
        self.closed.set()


probe = WorkerMap.__new__(WorkerMap)
probe.backing = (ctypes.c_ubyte * 1)()
BASELINE = probe.refs()


class Peer:
    def __init__(self, path, owner=None, seq=1, mapped=None):
        self.pid = os.getpid()
        self.owner = owner or uuid.uuid4().hex
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(4)
        self.sock.connect(path)
        self.conn = StorageConn(
            path, on_notify=lambda *_: None, on_lost=lambda *_: None
        )
        self.conn._sock = self.sock
        self.serializer = Serializer({CODE: (Request, Request)})
        self.serial = 0
        self.send(Request("attach", self.owner, seq, mapped=mapped or {}))
        frame, fds = recv_frame(self.sock, max_fds=1)
        _, reply = self.serializer.decode(frame)
        if reply["status"] != "OK":
            self.sock.close()
            raise StagingBusyError(reply["status"])
        self.ident = reply["staging"]
        self.mapping = WorkerMap(fds[0], STAGING)
        self.report_seq = seq
        self.path = path
        self.stopped = False
        self.epoch, self.run, self.session = "X", "R", 1
        self.ended_epochs, self.ended_runs, self.suspect_sessions = set(), set(), set()
        self.pending = {}

    def send(self, req):
        if self.pid != os.getpid():
            raise RuntimeError("inherited client")
        self.serial += 1
        send_frame(self.sock, self.serializer.encode(CODE, req, seq=self.serial))
        return self.serial

    def start(self, cmd="read", offsets=(0,), slots=(0,)):
        seq = self.send(Request(cmd, offsets=list(offsets), slots=list(slots)))
        op = (self.ident, seq)
        self.pending[op] = (self.epoch, self.run, self.session, list(offsets))
        return op

    def reserve(self):
        if not self.mapping.gate.acquire(blocking=False):
            return None
        try:
            if self.stopped or not self.mapping.live:
                return None
            return self.mapping
        finally:
            self.mapping.gate.release()

    def post_reserved(self, reservation, cmd="read"):
        if not self.mapping.gate.acquire(blocking=False):
            return None
        try:
            if self.stopped or self.mapping is not reservation or not reservation.live:
                return None
            return self.start(cmd)
        finally:
            self.mapping.gate.release()

    def replace(self):
        self.mapping.retire()
        if self.stopped or self.mapping.events:
            return None
        self.mapping.recheck()
        mapped = {} if self.mapping.closed.is_set() else {self.ident: STAGING}
        self.conn.close()
        self.report_seq += 1
        return Peer(self.path, self.owner, self.report_seq, mapped)

    def recv(self):
        result = recv_frame(self.sock)
        if result is None:
            return None
        header, response = self.serializer.decode(result[0])
        return (response.get("staging"), header.sequence), response

    def rejection(self, kind, epoch, run, session):
        with self.mapping.gate:
            if kind == "catalog":
                self.ended_epochs.add(epoch)
            elif kind == "run":
                self.ended_runs.add((epoch, run))
            else:
                self.suspect_sessions.add(session)

    def finish(self, reply, expired=False):
        op, data = reply
        if op not in self.pending or (
            data["status"] != "OK" and "DONE" in data["items"]
        ):
            self.conn._fail("invalid final answer")
            return None
        epoch, run, session, offsets = self.pending.pop(op)
        if not self.mapping.gate.acquire(blocking=False):
            return None
        try:
            if (
                self.stopped
                or self.conn.closed
                or not self.mapping.live
                or expired
                or epoch in self.ended_epochs
                or (epoch, run) in self.ended_runs
                or session in self.suspect_sessions
                or data["status"] != "OK"
                or data["items"] != ["DONE"] * len(offsets)
            ):
                return None
            self.mapping.events += 1
            return memoryview(self.mapping.backing).cast("B")[
                offsets[0] : offsets[0] + PAGE
            ]
        finally:
            self.mapping.gate.release()

    def close(self):
        self.conn.close()
        self.mapping.retire()
        if not self.stopped:
            self.mapping.recheck()


class Service(LocalServer):
    def __init__(self, path, epoch=1):
        budgets = Budgets(32 * PAGE, 32 * PAGE, 0, 4 * PAGE, 32 * PAGE)
        super().__init__(
            str(path),
            self,
            node_id="n",
            node_epoch=f"r{epoch}",
            server_address="",
            page_size=PAGE,
            budgets=budgets,
            pools=[],
        )
        self.serializer = Serializer({CODE: (Request, Request)})
        self.ledger = StagingLedger()
        self.pm = PoolManager(budgets, PAGE)
        self.info = PoolInfo("ssd:n:pool", PoolKind.SSD, "n", 1, 16 * PAGE, PAGE)
        self.pm.set_epoch_seq(epoch)
        self.pm.add_pool(
            self.info, creditable=False, state=PageState.QUARANTINED, tier="ssd"
        )
        self.sources = [
            Location(
                self.info.pool_id,
                str(i),
                make_generation(0, i),
                i * PAGE,
                PAGE,
                PoolKind.SSD,
            )
            for i in range(4)
        ]
        self.pm.recovered(
            self.info.pool_id,
            [(Key("ns", str(i)), loc) for i, loc in enumerate(self.sources)],
        )
        self.pm.end_pool_quarantine(self.info.pool_id, True)
        self.executor = SsdExecutor(4)
        self.drain = SsdDrain(self.pm, self.executor)
        self.ops = SsdOps(
            SsdRunFile(self.info, DioAlignment(512, 512), PAGE, -1),
            self.drain,
            16 * PAGE,
        )
        self.executor.start()
        self.stages = {}
        self.limit = 8 * STAGING
        self.disk = {i * PAGE: bytes([65 + i]) * PAGE for i in range(4)}
        self.block_offset = None
        self.started_io = threading.Event()
        self.resume_io = threading.Event()
        self.fast_done = threading.Event()
        self.commit = threading.Event()
        self.apply = threading.Event()
        self.apply.set()
        self.writes = {}
        self.unknown = False
        self.contradict = False
        self.errors = []
        self.final_count = 0
        self.commit_threads = []

    def io(self, fd, offset, view, alignment, *, write, deadline):
        off = offset - PAGE
        if off == self.block_offset:
            self.started_io.set()
            assert self.resume_io.wait(5)
        if write:
            self.disk[off] = bytes(view)
        else:
            view[:] = self.disk[off]
        self.fast_done.set()

    def dispatch(self, conn, decoded):
        req, header = decoded.request, decoded.header
        if req.cmd == "attach":
            try:
                st = self.ledger.attach(
                    self.pm,
                    Owner(req.owner, conn.peer_pid, process_start_time(conn.peer_pid)),
                    conn.peer_pid,
                    req.seq,
                    req.mapped,
                    size=STAGING,
                    limit=self.limit,
                    alignment=512,
                )
            except StagingBusyError:
                conn.respond(header, {"status": "BUSY"})
                return
            self.stages[conn] = st
            try:
                conn.respond(header, {"status": "OK", "staging": st.id}, [st.fd])
            finally:
                st.sent()
            return
        st = self.stages[conn]
        write = req.cmd == "write"
        locations = self.writes[st.owner.incarnation] if write else self.sources
        items = [
            Extent(Key("ns", str(i)), locations[i], off, PAGE)
            for i, off in zip(req.slots, req.offsets, strict=True)
        ]

        def post_final(batch):
            results = list(batch.results)
            if write:
                self.commit.set()
                assert self.apply.wait(5)
                if self.unknown:
                    conn.close()
                    batch.release()
                    return
                for i, ref in enumerate(batch.refs):
                    if results[i] == Result.DONE:
                        self.pm.commit_added(ref)
                        results[i] = "ADDED"
            self.final_count += 1
            conn.post_response(
                header,
                {
                    "status": "BUSY" if self.contradict else "OK",
                    "staging": st.id,
                    "items": results,
                },
            )
            batch.release()

        def respond(batch):
            if write:
                t = threading.Thread(target=post_final, args=(batch,))
                self.commit_threads.append(t)
                t.start()
            else:
                post_final(batch)

        try:
            status = self.ops.submit(
                st,
                "instance",
                "ns",
                items,
                write=write,
                deadline=None if write else time.monotonic() + 4,
                done=respond,
            )
        except Exception as exc:
            self.errors.append(exc)
            conn.close()
            return
        if status != "OK":
            conn.post_response(
                header,
                {
                    "status": "REJECTED" if status == "CANCELLED" else status,
                    "reason": "drained" if status == "CANCELLED" else "",
                    "staging": st.id,
                    "items": ["CANCELLED"] * len(items),
                },
            )

    def forget(self, conn):
        st = self.stages.pop(conn, None)
        if st:
            st.retire()
        super().forget(conn)

    def shutdown(self):
        self.apply.set()
        self.resume_io.set()
        self.stop()
        self.ops.stop()
        for thread in self.commit_threads:
            thread.join(3)
        self.ledger.close()


def fork_probe(path):
    p = Peer(path)
    # The service runs in another process. Only worker references can be inherited.
    pid = os.fork()
    if pid == 0:
        try:
            for d in Path("/proc/self/fd").iterdir():
                if d.exists():
                    assert "maru-staging-" not in os.readlink(d)
            assert "maru-staging-" not in Path("/proc/self/maps").read_text()
            try:
                p.start()
            except RuntimeError:
                pass
            else:
                os._exit(2)
            p.sock.close()
            new = Peer(path)
            new.start()
            assert new.finish(new.recv())[0] == 65
        except BaseException:
            os._exit(3)
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    p.close()
    return os.waitstatus_to_exitcode(status)


if __name__ == "__main__":
    sys.exit(fork_probe(sys.argv[1]))
