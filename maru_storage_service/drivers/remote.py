# SPDX-License-Identifier: Apache-2.0
"""GPU-node remote control configuration; data lives in worker staging."""

import os

from maru_common.node_protocol import WorkerStaging
from maru_common.remote_protocol import DEFAULT_WRITER_SETUP_TIMEOUT_S

from ..config_fields import (
    NodeConfigError,
    TierContext,
    TierSpec,
    _bool,
    _number,
    _str,
    parse_size,
)
from ..tiers import Level, Tier

MAX_DEFAULT_STAGING_BYTES = 8 << 30


def parse(raw: dict, ctx: TierContext) -> dict:
    url = _str(raw, "url", ctx.what)
    host, sep, port = url.removeprefix("tcp://").rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise NodeConfigError(f"{ctx.what}.url: expected host:port")
    device = raw.get("rdma_device", "")
    if not isinstance(device, str):
        raise NodeConfigError(f"{ctx.what}.rdma_device: expected a string")
    timeout = _number(raw, "timeout_s", ctx.what, 30)
    if timeout <= 0:
        raise NodeConfigError(f"{ctx.what}.timeout_s: must be positive")
    setup_timeout = _number(
        raw, "writer_setup_timeout_s", ctx.what, DEFAULT_WRITER_SETUP_TIMEOUT_S
    )
    if setup_timeout <= 0:
        raise NodeConfigError(f"{ctx.what}.writer_setup_timeout_s: must be positive")
    write_hints = _bool(raw, "write_hints", ctx.what, False)
    wait_ms = raw.get("write_wait_ms", 50)
    if type(wait_ms) is not int or not 0 <= wait_ms <= 10_000:
        raise NodeConfigError(
            f"{ctx.what}.write_wait_ms: expected an integer from 0 to 10000"
        )
    page = ctx.page_size
    limits = {}
    for name in ("staging_size", "staging_max_bytes", "quarantine_max"):
        if name in raw:
            limits[name] = parse_size(raw[name], f"{ctx.what}.{name}")
    size = limits.get("staging_size")
    total = limits.get("staging_max_bytes")
    kept = limits.get("quarantine_max", page)
    if size is not None and (size < 2 * page or size % page):
        raise NodeConfigError("staging_size: need two or more whole pages")
    if kept < page or (size is not None and kept > size):
        raise NodeConfigError("need staging_size >= quarantine_max >= page_size")
    if total is not None and total < max(size or 2 * page, kept):
        raise NodeConfigError("staging_max_bytes is too small for one worker")
    return {
        "options": {
            "url": f"{host}:{port}",
            "rdma_device": device,
            "key_file": os.path.expanduser(_str(raw, "key_file", ctx.what)),
            "timeout_s": timeout,
            "writer_setup_timeout_s": setup_timeout,
            "write_hints": write_hints,
            "write_wait_ms": wait_ms,
            **limits,
        }
    }


def worker_staging(
    options: dict, page: int, slots: int, *, dynamic: bool = False
) -> WorkerStaging:
    fallback = max(64, -(-(1 << 30) // page))
    limit = max(fallback, MAX_DEFAULT_STAGING_BYTES // page)
    kept = options.get("quarantine_max", page)
    slots = min(limit, max(2, slots or fallback, -(-kept // page)))
    size = options.get("staging_size", slots * page)
    if dynamic:
        size = size // page * page
    return WorkerStaging(
        size,
        options["rdma_device"],
        options["timeout_s"],
        min(size, max(page, options.get("quarantine_max", size // 2))),
    )


class RemoteTier(Tier):
    name = "remote"
    level = Level.L2

    def pool_infos(self):
        return []

    def describe(self, adopted):
        return "worker direct RDMA"


SPEC = TierSpec(
    store="remote",
    level=Level.L2,
    local=False,
    kind=None,
    keys=frozenset(
        {
            "store",
            "url",
            "rdma_device",
            "key_file",
            "timeout_s",
            "writer_setup_timeout_s",
            "write_hints",
            "write_wait_ms",
            "staging_size",
            "staging_max_bytes",
            "quarantine_max",
        }
    ),
    common=False,
    gpu_only=True,
    parse=parse,
    make=lambda config, env: RemoteTier(),
)
