# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""File driver: a memory node's pool in a file on an SSD, served from the page cache.

The pool is a file the run creates in ``path``, with its whole size allocated
(``fallocate``) and its name removed, so its space returns when the run ends.
The node maps it ``MAP_SHARED``: a pool offset is a file offset, so a page
keeps its address while the kernel moves it between the page cache and the
SSD. The NIC must register the mapping with on-demand paging (ODP): a pinned
registration would fault the whole file into DRAM. With UCX this is
``UCX_REG_NONBLOCK_MEM_TYPES=host`` and ``UCX_IB_ODP_MEM_TYPES=host``;
:func:`check_odp` refuses a start without them. A region extension sees the
pool as a region whose handle has ``store: file``.
"""

import mmap
import os
from collections.abc import Mapping
from dataclasses import dataclass, field

from maru_common.storage_types import PoolKind

from ..config_fields import (
    NodeConfigError,
    NotServableError,
    TierConfig,
    TierContext,
    TierSpec,
    _bool,
    _str,
)
from ..tiers import L1Pool, L1Tier, Level, TierEnv
from .dram import DramPool, DramPoolError, dram_pool_id

#: UCX settings under which NIXL registers host memory with ODP.
ODP_ENV = {
    "UCX_REG_NONBLOCK_MEM_TYPES": "host",
    "UCX_IB_ODP_MEM_TYPES": "host",
}


class FilePoolError(DramPoolError):
    """The file pool could not be created as configured."""


def file_pool_id(node_id: str, node_epoch: str) -> str:
    # MaruServer knows the pool as the node's one DRAM-kind pool of the run
    return dram_pool_id(node_id, node_epoch)


def odp_missing(environ: Mapping[str, str] | None = None) -> list[str]:
    """The ODP settings absent from ``environ`` (default: this process)."""
    env = os.environ if environ is None else environ
    return [
        name
        for name, value in ODP_ENV.items()
        if value not in [v.strip() for v in env.get(name, "").split(",")]
    ]


def check_odp(tier: TierConfig) -> None:
    """Refuse a file tier whose NIC registration would pin the whole file."""
    if not tier.options.get("require_odp", True):
        return
    missing = odp_missing()
    if missing:
        wanted = " ".join(f"{name}={ODP_ENV[name]}" for name in missing)
        raise NotServableError(
            f"the file tier needs on-demand paging for its NIC registration: "
            f"set {wanted} (or require_odp: false for a pool that fits in DRAM)"
        )


@dataclass(frozen=True)
class FileHandle:
    """What a region extension knows the pool by."""

    pool_id: str
    path: str
    length: int

    def to_dict(self) -> dict:
        return {
            "store": "file",
            "pool_id": self.pool_id,
            "path": self.path,
            "length": self.length,
        }


@dataclass
class FileRegion:
    """The ``access`` a region extension gets: the open file and its size."""

    handle: FileHandle
    fd: int
    length: int


@dataclass
class FilePool(DramPool):
    """One file pool; ``fd`` stays open while the run lasts. An L1Pool."""

    path: str = ""
    region: FileRegion | None = field(default=None, repr=False)
    claimed: bool = False  # a file pool is new in every run, so always fresh


def create_file_pool(
    node_id: str,
    node_epoch: str,
    directory: str,
    size: int,
    page_size: int,
    *,
    keep_file: bool = False,
    preallocate: bool = True,
) -> FilePool:
    """Create the pool file in ``directory`` (whole pages, space allocated)."""
    if page_size <= 0:
        raise FilePoolError(f"page_size must be positive, got {page_size}")
    capacity = size // page_size * page_size
    if capacity <= 0:
        raise FilePoolError(
            f"the file tier ({size} bytes) holds no page of {page_size} bytes"
        )
    if not os.path.isdir(directory):
        raise FilePoolError(f"the file tier's path is not a directory: {directory}")
    path = os.path.join(directory, f"maru-file-{node_id}-{node_epoch}.pool")
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
    except OSError as e:
        raise FilePoolError(f"cannot create the pool file {path}: {e}") from e
    try:
        try:
            if preallocate:
                os.posix_fallocate(fd, 0, capacity)
            else:
                os.ftruncate(fd, capacity)
        except OSError as e:
            raise FilePoolError(
                f"cannot allocate {capacity} bytes for the pool file {path}: {e}"
            ) from e
        if not keep_file:
            os.unlink(path)
    except BaseException:
        os.close(fd)
        try:
            os.unlink(path)
        except OSError:
            pass
        raise
    pool_id = file_pool_id(node_id, node_epoch)
    handle = FileHandle(pool_id=pool_id, path=path, length=capacity)
    return FilePool(
        pool_id=pool_id,
        node_id=node_id,
        capacity=capacity,
        page_size=page_size,
        fd=fd,
        hugepage=False,
        path=path,
        region=FileRegion(handle=handle, fd=fd, length=capacity),
    )


class FileTier(L1Tier):
    """The run's file pool, created by open()."""

    name = "file"
    extension_regions = True  # a region extension may serve its pools

    def __init__(
        self, tier: TierConfig, *, node_id: str, node_epoch: str, page_size: int
    ):
        self.tier = tier
        self.node_id = node_id
        self.node_epoch = node_epoch
        self.page_size = page_size
        self.pools: list[FilePool] = []

    @property
    def pool(self) -> FilePool | None:
        return self.pools[0] if self.pools else None

    def open(self) -> None:
        assert self.tier.size is not None
        options = self.tier.options
        self.pools = [
            create_file_pool(
                self.node_id,
                self.node_epoch,
                options["path"],
                self.tier.size,
                self.page_size,
                keep_file=bool(options.get("keep_file", False)),
                preallocate=bool(options.get("preallocate", True)),
            )
        ]

    def map_for_transfers(self, pool: L1Pool) -> mmap.mmap:
        fd = pool.worker_fd()
        assert fd is not None
        return mmap.mmap(
            fd,
            pool.capacity,
            flags=mmap.MAP_SHARED,
            prot=mmap.PROT_READ | mmap.PROT_WRITE,
        )

    def close(self) -> None:
        for pool in self.pools:
            pool.close()

    def describe(self, adopted: set[str]) -> str:
        pool = self.pool
        assert pool is not None
        return f"pool {pool.pool_id} ({pool.capacity >> 20} MiB in {pool.path})"


def _make(tier: TierConfig, env: TierEnv) -> FileTier:
    return FileTier(
        tier, node_id=env.node_id, node_epoch=env.node_epoch, page_size=env.page_size
    )


def _parse(raw: dict, ctx: TierContext) -> dict:
    path = _str(raw, "path", ctx.what)
    if not os.path.isabs(path):
        raise NodeConfigError(
            f"{ctx.what}.path: expected an absolute path, got {path!r}"
        )
    return {
        "options": {
            "path": path,
            "keep_file": _bool(raw, "keep_file", ctx.what, False),
            "preallocate": _bool(raw, "preallocate", ctx.what, True),
            "require_odp": _bool(raw, "require_odp", ctx.what, True),
        }
    }


SPEC = TierSpec(
    store="file",
    level=Level.L1,
    local=True,
    kind=PoolKind.DRAM,
    keys=frozenset(
        {
            "store",
            "size",
            "high_watermark",
            "low_watermark",
            "path",
            "keep_file",
            "preallocate",
            "require_odp",
        }
    ),
    parse=_parse,
    check_servable=check_odp,
    make=_make,
)
