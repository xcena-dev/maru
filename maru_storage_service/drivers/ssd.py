# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Node-owned pool.data and the last run that opened it."""

import fcntl
import logging
import math
import os
import stat
import struct
import threading
import time
import uuid
from dataclasses import dataclass, replace
from pathlib import Path

from maru_common.storage_types import PoolInfo, PoolKind

from ..config_fields import (
    MAX_DEFAULT_STAGING_BYTES,
    NodeConfigError,
    TierSpec,
    _bool,
    _number,
    _str,
    parse_size,
)
from ..ownership import NodeOwnership
from ..pool_manager import PoolManager
from ..ports import ServerStopped
from ..tiers import Level, Tier
from .dram import _meminfo, default_huge_page_size
from .ssd_alignment import DioAlignment, aligned_buffer, direct_alignment, round_up
from .ssd_extents import SsdExtents
from .ssd_fs import birth_time, check_filesystem
from .ssd_io import SsdExecutor, transfer

_HEADER = struct.Struct("<8sI16sQQIIQQ256s")
_MAX_GENERATION = (1 << 63) - 1


class SsdLockError(RuntimeError):
    pass


@dataclass(frozen=True)
class SsdDrain:
    pools: PoolManager
    executor: SsdExecutor

    @property
    def drained(self) -> bool:
        with self.pools.io_lock:
            return self.executor.drained and not self.pools.io_ref_count


@dataclass(frozen=True)
class SsdRunFile:
    info: PoolInfo
    alignment: DioAlignment
    header_size: int
    fd: int


class SsdFile:
    def __init__(self, ownership: NodeOwnership):
        self._ownership = ownership
        self._lock = threading.Lock()
        self._drain_changed = threading.Condition()
        self._file: SsdRunFile | None = None
        self._drain: SsdDrain | None = None
        self._failed = False

    def wake_drain_waiters(self) -> None:
        with self._drain_changed:
            self._drain_changed.notify_all()

    def start_run(
        self,
        directory: str,
        node_id: str,
        size: int,
        page_size: int,
        drain: SsdDrain,
        *,
        timeout_s: float = 0,
        interrupted: threading.Event | None = None,
    ) -> SsdRunFile | None:
        """Borrow the file once the previous run has drained."""
        with self._lock:
            if self._failed:
                return None
            previous = self._drain
            with self._drain_changed:
                if previous and not self._drain_changed.wait_for(
                    lambda: (
                        (interrupted is not None and interrupted.is_set())
                        or previous.drained
                    ),
                    timeout=timeout_s,
                ):
                    return None
                if interrupted is not None and interrupted.is_set():
                    raise ServerStopped()
            self._ownership.claim()
            if not os.path.isabs(directory) or page_size <= 0 or size < page_size:
                raise ValueError("invalid SSD path or geometry")
            owner = node_id.encode()
            if not 0 < len(owner) <= 256 or b"\0" in owner:
                raise ValueError("invalid SSD node ID")
            directory = os.path.realpath(directory)
            capacity = size // page_size * page_size
            if self._file is None:
                self._file = _open(directory, node_id, capacity, page_size)
            else:
                current = self._file
                info = current.info
                if (info.node_id, info.path, info.capacity, info.page_size) != (
                    node_id,
                    os.path.join(directory, "pool.data"),
                    capacity,
                    page_size,
                ):
                    raise ValueError("SSD configuration changed between runs")
                self._failed = True
                self._file = _advance(current)
                self._failed = False
            drain.executor.on_drained = self.wake_drain_waiters
            self._drain = drain
            return self._file

    def close(self) -> bool:
        with self._lock:
            if self._drain is not None and not self._drain.drained:
                return False
            if self._file:
                os.close(self._file.fd)
                self._file = None
            self._drain = None
            return True


def _fields(file: SsdRunFile, identity: bytes) -> tuple:
    info, alignment = file.info, file.alignment
    return (
        b"MARUSSD\0",
        2,
        identity,
        info.page_size,
        info.capacity,
        alignment.memory,
        alignment.offset,
        file.header_size,
        info.pool_generation,
        info.node_id.encode().ljust(256, b"\0"),
    )


def _write_header(file: SsdRunFile, identity: bytes) -> None:
    with aligned_buffer(file.header_size, file.alignment.memory) as buf:
        _HEADER.pack_into(buf, 0, *_fields(file, identity))
        transfer(
            file.fd, 0, buf, file.alignment, write=True, deadline=time.monotonic() + 10
        )


def _advance(file: SsdRunFile) -> SsdRunFile:
    info = file.info
    if not 1 <= info.pool_generation < _MAX_GENERATION - 1:
        raise ValueError("invalid SSD generation")
    advanced = replace(
        file, info=replace(info, pool_generation=info.pool_generation + 1)
    )
    identity = uuid.UUID(info.device_id.split("@")[0]).bytes
    _write_header(advanced, identity)
    return advanced


def _open(directory: str, node_id: str, capacity: int, page_size: int) -> SsdRunFile:
    Path(directory).mkdir(mode=0o700, parents=True, exist_ok=True)
    dirfd = os.open(directory, os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        check_filesystem(dirfd)
        # Different node IDs can be configured with the same directory.
        fcntl.flock(dirfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _open_at(
            dirfd, os.path.join(directory, "pool.data"), node_id, capacity, page_size
        )
    finally:
        os.close(dirfd)


def _open_at(
    dirfd: int, path: str, node_id: str, capacity: int, page_size: int
) -> SsdRunFile:
    flags = os.O_RDWR | os.O_CLOEXEC | os.O_DIRECT | os.O_NOFOLLOW
    init = "pool.data.init"
    try:
        os.unlink(init, dir_fd=dirfd)
    except FileNotFoundError:
        pass
    new = False
    try:
        fd = os.open("pool.data", flags, dir_fd=dirfd)
    except FileNotFoundError:
        fd = os.open(init, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=dirfd)
        new = True
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise SsdLockError(
                "an earlier StorageService still holds pool.data; it ends after its last I/O returns"
            ) from exc
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("SSD pool must be a regular file")
        check_filesystem(fd)
        alignment = direct_alignment(fd)
        if page_size % alignment.step:
            raise ValueError("unaligned SSD page size")
        header_size = round_up(max(4096, _HEADER.size), alignment.step)
        if new:
            os.posix_fallocate(fd, 0, header_size + capacity)
            identity, generation = uuid.uuid4().bytes, 1
        else:
            if st.st_size != header_size + capacity:
                raise ValueError("SSD file size mismatch")
            with aligned_buffer(header_size, alignment.memory) as buf:
                transfer(
                    fd, 0, buf, alignment, write=False, deadline=time.monotonic() + 10
                )
                fields = _HEADER.unpack_from(buf)
            identity, generation = fields[2], fields[8]
            if not any(identity):
                raise ValueError("invalid SSD UUID")
        device_id = (
            f"{uuid.UUID(bytes=identity)}@{st.st_dev}:{st.st_ino}:{birth_time(fd)}"
        )
        info = PoolInfo(
            f"ssd:{node_id}:{path}",
            PoolKind.SSD,
            node_id,
            generation,
            capacity,
            page_size,
            device_id=device_id,
            path=path,
        )
        file = SsdRunFile(info, alignment, header_size, fd)
        if not new:
            if fields != _fields(file, identity):
                raise ValueError("SSD header does not match the configured pool")
            return _advance(file)
        _write_header(file, identity)
        os.link(init, "pool.data", src_dir_fd=dirfd, dst_dir_fd=dirfd)
        os.unlink(init, dir_fd=dirfd)
        return file
    except BaseException:
        try:
            if new:
                os.unlink(init, dir_fd=dirfd)
        finally:
            os.close(fd)
        raise


class SsdTier(Tier):
    name = "ssd"
    level = Level.L2

    def __init__(self, config, env):
        self.config = config
        self.env = env
        opts = config.options
        self.file = None
        self.extents = None
        io_bytes = opts["io_inflight_max_bytes"]
        self.executor = SsdExecutor(
            opts["io_threads"],
            io_bytes // env.page_size,
            max_writes=opts.get("write_staging_size", io_bytes) // env.page_size,
        )

    def open_run(self, owner, pools):
        opts = self.config.options
        drain = SsdDrain(pools, self.executor)
        self.file = owner.start_run(
            opts["path"],
            self.env.node_id,
            self.config.size,
            self.env.page_size,
            drain,
            timeout_s=opts["timeout_s"],
            interrupted=self.env.interrupted,
        )
        if self.file:
            self.extents = SsdExtents(self.file, drain)
            self.executor.start()
        else:
            logging.getLogger(__name__).error("ssd_drain_pending: serving without SSD")

    def pool_infos(self):
        return [self.file.info] if self.file else []

    def stop(self):
        if self.extents:
            self.extents.stop()
        else:
            self.executor.stop()

    def describe(self, adopted):
        return self.config.options["path"]


def ssd_staging_size(options, page, slots, *, hugepage=False):
    if "staging_size" in options:
        return options["staging_size"]
    alignment = math.lcm(page, default_huge_page_size()) if hugepage else page
    fallback = round_up(max(1 << 30, 64 * page), alignment)
    if not slots:
        return fallback
    limit = max(fallback, MAX_DEFAULT_STAGING_BYTES // alignment * alignment)
    return min(limit, round_up(max(2, slots) * page, alignment))


def _default_write_staging_size(page: int, hugepage: bool) -> int:
    minimum = 4 * max(16 * page, round_up(512 << 20, page))
    info = _meminfo()
    if "MemTotal" not in info:
        logging.getLogger(__name__).warning(
            "MemTotal unavailable in /proc/meminfo, using %d bytes for write_staging_size",
            minimum,
        )
        return minimum
    target = min(32 << 30, info["MemTotal"] // 4)
    alignment = math.lcm(page, info.get("Hugepagesize") or page) if hugepage else page
    return max(minimum, target // alignment * alignment)


def _parse(raw, ctx):
    page = ctx.page_size
    path = _str(raw, "path", ctx.what)
    if not os.path.isabs(path) or ctx.size < 2 * page:
        raise NodeConfigError("SSD requires an absolute path and at least two pages")
    threads = raw.get("io_threads", 8)
    if type(threads) is not int or threads < 1:
        raise NodeConfigError("io_threads must be a positive integer")
    io = parse_size(
        raw.get("io_inflight_max_bytes", 4 * threads * page), "io_inflight_max_bytes"
    )
    timeout = _number(raw, "timeout_s", ctx.what, 30)
    huge = _bool(raw, "hugepage", ctx.what, False)
    if io < page or timeout <= 0:
        raise NodeConfigError("invalid SSD timeout or I/O budget")
    opts = {
        "path": path,
        "io_threads": threads,
        "io_inflight_max_bytes": io,
        "timeout_s": timeout,
    }
    if ctx.role == "memory":
        forbidden = {"staging_size", "staging_max_bytes", "instance_inflight_max_bytes"}
        read = parse_size(
            raw.get("read_staging_size", round_up(2 * io, page)), "read_staging_size"
        )
        peer = parse_size(raw.get("peer_read_max_bytes", io), "peer_read_max_bytes")
        write = (
            parse_size(raw["write_staging_size"], "write_staging_size")
            if "write_staging_size" in raw
            else _default_write_staging_size(page, hugepage=huge)
        )
        if read % page or write % page or write < page or not page <= peer <= read:
            raise NodeConfigError("invalid SSD staging size or peer budget")
        sizes = [read, write]
        opts.update(
            read_staging_size=read, peer_read_max_bytes=peer, write_staging_size=write
        )
    else:
        forbidden = {"read_staging_size", "peer_read_max_bytes", "write_staging_size"}
        size = parse_size(
            raw.get("staging_size", max(round_up(1 << 30, page), 64 * page)),
            "staging_size",
        )
        total = (
            parse_size(raw["staging_max_bytes"], "staging_max_bytes")
            if "staging_max_bytes" in raw
            else None
        )
        instance = parse_size(
            raw.get("instance_inflight_max_bytes", total or io),
            "instance_inflight_max_bytes",
        )
        if (
            size % page
            or size < 2 * page
            or (
                total is not None
                and total < (size if "staging_size" in raw else 2 * page)
            )
            or instance < page
        ):
            raise NodeConfigError("invalid SSD staging size or I/O budget")
        sizes = [size]
        opts.update(
            **({"staging_size": size} if "staging_size" in raw else {}),
            **({"staging_max_bytes": total} if total is not None else {}),
            instance_inflight_max_bytes=instance,
        )
    if forbidden.intersection(raw):
        raise NodeConfigError(
            f"{ctx.what}: unknown keys {sorted(forbidden.intersection(raw))}"
        )
    if huge:
        alignment = default_huge_page_size()
        if not alignment or any(size % alignment for size in sizes):
            raise NodeConfigError("staging_size must contain whole huge pages")
    return {"size": ctx.size // page * page, "hugepage": huge, "options": opts}


SPEC = TierSpec(
    store="ssd",
    level=Level.L2,
    local=True,
    kind=PoolKind.SSD,
    keys=frozenset(
        {
            "store",
            "path",
            "size",
            "read_staging_size",
            "write_staging_size",
            "peer_read_max_bytes",
            "staging_size",
            "staging_max_bytes",
            "hugepage",
            "io_threads",
            "instance_inflight_max_bytes",
            "io_inflight_max_bytes",
            "timeout_s",
        }
    ),
    parse=_parse,
    make=SsdTier,
)
