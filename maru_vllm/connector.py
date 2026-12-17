# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruKVConnector - vLLM KV Connector using Maru CXL shared memory.

This connector allows vLLM instances on the same node to share KV cache
through CXL shared memory via Maru, bypassing network-based transfer.

Architecture:
    vLLM Scheduler/Worker -> MaruKVConnector -> MaruHandler -> CXL (zero-copy)

KV cache is stored in token-chunk granularity (default 256 tokens per chunk).
Each chunk is keyed by hash(prefix_tokens_up_to_chunk), enabling partial
prefix reuse across requests.

The connector has two roles (instantiated separately by vLLM):
    - SCHEDULER: Checks chunk-by-chunk which prefix is cached, builds metadata
    - WORKER: Performs actual GPU <-> CXL data transfers per chunk
"""

from __future__ import annotations

import functools
import hashlib
import inspect
import json
import logging
import os
import re
import threading
import time
from collections import Counter, OrderedDict, deque
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict, dataclass, field, is_dataclass, replace
from enum import Enum
from typing import TYPE_CHECKING, Any

import torch
from vllm.distributed.kv_transfer.kv_connector.v1.base import (
    KVConnectorBase_V1,
    KVConnectorHandshakeMetadata,
    KVConnectorMetadata,
    KVConnectorRole,
    SupportsHMA,
)
from vllm.logger import init_logger
from vllm.v1.attention.backend import AttentionMetadata
from vllm.v1.core.sched.output import SchedulerOutput

from maru_common.config import reject_removed_backend
from maru_common.kv_shard import (
    WHOLE_MODEL,
    KVShard,
    tp_kv_shard,
    tp_kv_shards,
    tp_part_shard,
    tp_part_shards,
    with_layers,
)
from maru_common.storage_types import StorageUnavailableError
from maru_handler.client import CreditUnavailableError
from maru_handler.storage.lease import ReadLease
from maru_vllm.kv_groups import (
    DSPARK_METHOD,
    GROUP_FULL,
    GROUP_MAMBA,
    GROUP_MLA,
    GROUP_SKIP,
    GROUP_SLIDING_WINDOW,
    GroupAdmission,
    GroupCache,
    KVGroup,
    check_multi_group_support,
    check_one_group_support,
    chunk_tokens_for_groups,
    chunk_unit,
    describe_kv_groups,
    group_caches,
    hit_chunks,
    single_group_object_key,
    window_chunks,
)
from maru_vllm.kv_layout import (
    KVLayout,
    _detect_block_kv_layout,
    _gather_kv,
    _is_logical_page_layout,
    _layout_fits,
    _mla_pages,
    _scatter_kv,
    _vllm_kv_cache_layout,
)
from maru_vllm.storage_format import (
    attention_backend,
    canonical_kv_dtype,
    configured_fp8_encoding,
    format_digest,
    group_format,
    group_suffix,
    layer_index_in_name,
    model_layer_index,
    registered_format,
    stage_formats,
    validate_cxl_fp8_encoding,
)
from maru_vllm.trace import (
    _best_effort,
    _clock_fields,
    _CopyTiming,
    _emit_timing,
    _emit_trace,
    _LayerLoadEvents,
    _mono_ms,
    _StepTiming,
    _trace_req,
    _TracePoller,
)

if TYPE_CHECKING:
    from vllm.config import VllmConfig
    from vllm.forward_context import ForwardContext
    from vllm.v1.core.kv_cache_manager import KVCacheBlocks
    from vllm.v1.kv_cache_interface import KVCacheConfig
    from vllm.v1.outputs import KVConnectorOutput
    from vllm.v1.request import Request

logger = init_logger(__name__)

# Default number of tokens per chunk for KV cache storage
DEFAULT_KV_CHUNK_TOKENS = 256
# Model config fields that name where a node keeps the weights or which
# library wrote the config. They differ between nodes serving the same model
# and must not split the sharing namespace; maru_cache_namespace names the
# weights.
_NODE_LOCAL_CONFIG_FIELDS = frozenset(
    {"_name_or_path", "name_or_path", "transformers_version", "_commit_hash"}
)


# Knobs renamed to name the axis the deployer actually chooses, mapped to the
# name each one replaced. The former names stay accepted for one release so
# existing recipes and launch scripts keep working; _get_knob warns when one
# is used. The legacy maru_enable_deferred_loading named what vLLM itself
# calls async loading (the request waits in WAITING_FOR_REMOTE_KVS), while
# the retired maru_enable_async_loading once held the "async" name for
# something else.
_RENAMED_KNOBS: dict[str, str] = {
    "maru_async_load": "maru_enable_deferred_loading",
    "maru_async_store": "maru_enable_write_behind",
    "maru_overlap_load_with_compute": "maru_enable_layerwise_overlap",
}

# Async-load transfers all share one stream so each runs at full CXL
# bandwidth. Splitting them across streams makes the per-layer transfer time
# scale with the number of loading requests (measured: about 2 ms alone,
# 17 ms with eight), which overruns the roughly 3 ms of per-layer prefill
# compute and stalls the batch at every layer. One stream also means a later
# request's first layer only lands once the earlier one has finished, so
# requests take their turn without any extra admission mechanism.
_LAYERWISE_STREAM_COUNT = 1

# Layers that must land before get_finished_loading() reports the load done,
# which is when vLLM will schedule the request's prefill. The rest are waited
# for on the model stream, which runs the whole batched step, so reporting early
# charges one request's load time to the whole batch, while waiting longer costs
# this request's first token nothing while the hold stays inside the delay the
# scheduler takes to re-admit the request anyway.
_LAYERWISE_RELEASE_AFTER_LAYERS = 1


def _parse_release_after(value: Any) -> int:
    """Parse maru_overlap_release_after_layers into a layer count."""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        logger.warning(
            "maru_overlap_release_after_layers=%r is not an integer; using %d",
            value,
            _LAYERWISE_RELEASE_AFTER_LAYERS,
        )
        return _LAYERWISE_RELEASE_AFTER_LAYERS
    return max(1, parsed)


_cuda_runtime: Any = None
_cuda_memcpy2d_async: Any = None
_cuda_memcpy2d_unavailable = False

_kv_ops_module: Any = None
_kv_ops_warned = False


# ============================================================================
# Utilities
# ============================================================================


def _resolve_kv_ops() -> Any | None:
    """Return the paged-KV placement kernels, or None with one warning.

    The kernels place a chunk's whole slab in one launch per chunk; without
    them every load and store degrades to a copy per layer, which measured 148
    vs 142.4 ms on a single-request cache hit and turned a chunk's single store
    transfer into one per (chunk, layer). That gap is invisible in serving
    metrics — it looks like a slower deployment, not an error — so the warning
    names the build step that fixes it, and is emitted once per process rather
    than once per load.

    Returns:
        The ``maru_kv_ops`` module when its extension is built, else None.
    """
    global _kv_ops_module, _kv_ops_warned
    if _kv_ops_module is not None:
        return _kv_ops_module
    try:
        import maru_kv_ops
    except ImportError as error:  # pragma: no cover - package ships with maru
        if not _kv_ops_warned:
            _kv_ops_warned = True
            logger.warning(
                "Maru KV placement kernels unavailable (%s); every load and "
                "store falls back to a copy per layer. Reinstall maru so "
                "maru_kv_ops is importable.",
                error,
            )
        return None
    if not maru_kv_ops.is_available():
        if not _kv_ops_warned:
            _kv_ops_warned = True
            logger.warning(
                "Maru KV placement kernels were not built (%s); every load and "
                "store falls back to a copy per layer, which is materially "
                "slower. Reinstall maru on a host with the CUDA toolkit "
                "(nvcc) and PyTorch to build them.",
                maru_kv_ops.import_error(),
            )
        return None
    _kv_ops_module = maru_kv_ops
    return _kv_ops_module


def _get_knob(extra_config: dict[str, Any], key: str, default: Any = False) -> Any:
    """Read a connector knob, accepting the deprecated name it replaced.

    The current name wins whenever it is present, so a config carrying both
    behaves the same as one carrying only the current name.

    Args:
        extra_config: vLLM kv_connector_extra_config dict.
        key: Current knob name; see ``_RENAMED_KNOBS`` for the ones that
            have a deprecated alias.
        default: Value returned when neither name is present.

    Returns:
        The configured value, or ``default``.
    """
    if key in extra_config:
        return extra_config[key]
    legacy = _RENAMED_KNOBS.get(key)
    if legacy is not None and legacy in extra_config:
        logger.warning(
            "Maru: %s is deprecated and will be removed; use %s instead",
            legacy,
            key,
        )
        return extra_config[legacy]
    return default


# A failed CUDA call raises this class; raw CUDA calls (ctypes, older
# extensions) report a RuntimeError naming the CUDA error instead
_ACCELERATOR_ERROR = getattr(torch, "AcceleratorError", None)


def _unconfirmed(error: BaseException) -> bool:
    """Whether ``error`` is a CUDA error, after which GPU copies queued before
    or by the failing call may still run. Any other error (out of memory, a
    rejected argument, a miss) leaves nothing running and is handled as
    before."""
    if isinstance(error, _UnconfirmedCopyError):
        return True  # raised after such an error stopped the worker
    if isinstance(error, torch.OutOfMemoryError):
        return False
    if _ACCELERATOR_ERROR is not None and isinstance(error, _ACCELERATOR_ERROR):
        return True
    return isinstance(error, RuntimeError) and "CUDA error" in str(error)


def _drain_events(events: Iterable[Any]) -> Exception | None:
    """Wait out queued copies whose destination blocks are being reclaimed.

    Returns:
        The first CUDA error a wait raised (those copies are unconfirmed), or
        None. Other errors are only logged: nothing is left to protect then.
    """
    error = None
    for event in events:
        try:
            event.synchronize()
        except Exception as e:
            if _unconfirmed(e):
                error = error or e
            else:
                logger.warning("Maru: could not drain a queued layer copy: %s", e)
    return error


def _req_ids(entries: Iterable[Any]) -> str:
    """The request ids of load entries (a request, or a tuple led by one)."""
    return ", ".join((e[0] if isinstance(e, tuple) else e).req_id for e in entries)


def _get_cuda_memcpy2d_async() -> Any:
    """Resolve ``cudaMemcpy2DAsync`` lazily for pitched packed-slab DMA.

    PyTorch makes a non-contiguous host tensor contiguous before H2D, which
    would synchronously copy the whole CXL payload through host DRAM. The CUDA
    runtime's pitched copy can gather one layer plane from consecutive packed
    pages directly on the copy engine instead. Resolution is lazy so CPU-only
    imports do not require a CUDA runtime library.
    """
    global _cuda_runtime, _cuda_memcpy2d_async, _cuda_memcpy2d_unavailable
    if _cuda_memcpy2d_async is not None:
        return _cuda_memcpy2d_async
    if _cuda_memcpy2d_unavailable:
        return None
    try:
        import ctypes
        import ctypes.util

        library = ctypes.util.find_library("cudart")
        if library is None:
            raise OSError("libcudart not found")
        _cuda_runtime = ctypes.CDLL(library)
        function = _cuda_runtime.cudaMemcpy2DAsync
        function.argtypes = [
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_size_t,
            ctypes.c_size_t,
            ctypes.c_int,
            ctypes.c_void_p,
        ]
        function.restype = ctypes.c_int
        _cuda_memcpy2d_async = function
        return function
    except (AttributeError, OSError) as error:
        _cuda_memcpy2d_unavailable = True
        logger.warning("cudaMemcpy2DAsync unavailable: %s", error)
        return None


def _parse_size(size_str: str | int) -> int:
    """Parse human-readable size string (e.g., '4G', '500M') to bytes."""
    if isinstance(size_str, int):
        return size_str
    match = re.match(r"^(\d+(?:\.\d+)?)\s*([KMGT]?)B?$", str(size_str).upper())
    if not match:
        try:
            return int(size_str)
        except ValueError:
            raise ValueError(
                f"Invalid size string: {size_str!r}. "
                f"Expected format: integer or human-readable like '4G', '500M'"
            ) from None
    value, unit = float(match.group(1)), match.group(2)
    multipliers = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3, "T": 1024**4}
    return int(value * multipliers.get(unit, 1))


def _align_down(num_tokens: int, block_size: int) -> int:
    """Align the number of tokens down to the block size boundary."""
    return (num_tokens // block_size) * block_size


def _chunk_layer_key(base_key: str, layer_idx: int) -> str:
    """Key of one (chunk, layer) object under the layerwise storage format.

    The single owner of the ``_L<idx>`` suffix — the store, the sync load,
    and the off-thread load must all agree on it, or a mismatch presents as
    a 100%-miss cache (recompute) rather than an error.
    """
    return f"{base_key}_L{layer_idx}"


def _chunk_done_key(base_key: str) -> str:
    """Key of a layerwise chunk's completion marker.

    The single owner of the ``_DONE`` suffix: the store registers it after
    every layer of the chunk, and the scheduler's lookup asks for it.
    """
    return f"{base_key}_DONE"


def _load_keys(
    chunk_keys: list[str],
    num_chunks: int,
    layers: list[tuple[str, torch.Tensor, int]],
    use_layerwise: bool,
) -> list[str]:
    """Retrieve keys for one request's matched chunks.

    Chunkwise: one key per chunk. Layerwise: one key per (chunk, layer),
    layer-major in the caller's own layer order — consumers must index the
    result with that same order (or re-key by true layer index).
    """
    if use_layerwise:
        return [
            _chunk_layer_key(chunk_keys[ci], layer_idx)
            for (_, _, layer_idx) in layers
            for ci in range(num_chunks)
        ]
    return [chunk_keys[ci] for ci in range(num_chunks)]


def _call_quietly(call: Callable[..., Any], *args: Any) -> None:
    """Run a read hint call; a hint is advice, so a failure is only logged."""
    try:
        call(*args)
    except Exception:
        logger.debug("Maru: read hint call failed", exc_info=True)


def _scheduler_layer_indices(kv_groups: list[KVGroup], vllm_config: Any) -> list[int]:
    """The layer indices a worker keys its per-layer objects by, for a model
    with one KV cache group (layerwise format), as the scheduler can see
    them: from the group's layer names, as the worker reads its own (a name
    without an index counts by position), or else the model's layer count.
    Empty when unknown.
    """
    if len(kv_groups) == 1:
        indices = [layer_index_in_name(name) for name in kv_groups[0].layer_names]
        return [
            position if index is None else index
            for position, index in enumerate(indices)
        ]
    if kv_groups:
        return []  # several groups name their layers by position
    try:
        count = vllm_config.model_config.get_num_layers(vllm_config.parallel_config)
    except Exception:
        return []
    return list(range(int(count)))


def _group_load_items(
    groups: Sequence[KVGroup],
    first: int,
    hit: int,
    chunk_tokens: int,
    layers_of: Callable[[KVGroup], int],
) -> list[tuple[KVGroup, int, int | None]]:
    """The (group, chunk, layer) objects a hit of ``hit`` chunks loads.

    The scheduler's hit rule decides which: full attention and MLA groups
    every hit chunk, sliding window the chunks its window covers at the
    hit's end, Mamba the last hit chunk. Chunks before ``first``, which
    vLLM's prefix cache already holds, are skipped. The worker loads these
    objects and the scheduler hints them, so both take them from here.

    Args:
        groups: The model's KV cache groups; skipped groups load nothing.
        first: First chunk to load.
        hit: Hit chunks (at least 1).
        chunk_tokens: Tokens per Maru chunk.
        layers_of: A group's object count per chunk when it keeps one object
            per layer (an MLA group stored layerwise), else 0.

    Returns:
        ``[(group, chunk index, layer)]``, group by group, where layer is the
        layer's position in the group, or None for a whole-chunk object.
    """
    items: list[tuple[KVGroup, int, int | None]] = []
    for group in groups:
        if group.kind == GROUP_SKIP:
            continue
        if group.kind == GROUP_MAMBA:
            chunks: range = range(hit - 1, hit)
        elif group.windowed:
            window = window_chunks(group, hit * chunk_tokens, chunk_tokens)
            chunks = range(max(window.start, first), window.stop)
        else:
            chunks = range(first, hit)
        count = layers_of(group)
        layers: list[int | None] = list(range(count)) if count else [None]
        items += [(group, ci, layer) for ci in chunks for layer in layers]
    return items


def _slab_rows(
    src_kv_data: torch.Tensor, num_chunks: int, half_width: int, ntok: int
) -> torch.Tensor:
    """Return the first ``ntok`` token rows of a slab as ``[2, ntok, half_width]``.

    Args:
        src_kv_data: One layer's KV for ``num_chunks`` chunks, chunk-major
            ``[num_chunks, 2, tokens, half_width]`` in any shape with that
            element order (a single chunk may be ``[2, tokens, half_width]``).
        num_chunks: Chunks in ``src_kv_data``.
        half_width: Elements of one token's K (or V) row.
        ntok: Slots to fill, at most the slab's token count.

    Returns:
        The K/V rows of the leading ``ntok`` tokens in token order.

    Raises:
        RuntimeError: If the slab holds fewer than ``ntok`` tokens or does not
            split evenly into ``num_chunks`` chunks.

    Stored chunks are always whole, while a load can need fewer tokens than it
    read: when a fully cached prompt is an exact multiple of the chunk size,
    one block is held back for the engine to compute, so the last chunk is
    only partly injected.
    """
    per_token = 2 * half_width
    src_tokens = src_kv_data.numel() // per_token if per_token else 0
    if (
        num_chunks <= 0
        or ntok < 0
        or per_token <= 0
        or src_tokens * per_token != src_kv_data.numel()
        or src_tokens % num_chunks
        or src_tokens < ntok
    ):
        raise RuntimeError(
            f"Maru: slab of {src_kv_data.numel()} elements does not hold "
            f"{ntok} tokens of {num_chunks} chunk(s) at K/V row width {half_width}"
        )
    tokens_per_chunk = src_tokens // num_chunks
    return (
        src_kv_data.reshape(num_chunks, 2, tokens_per_chunk, half_width)
        .permute(1, 0, 2, 3)
        .reshape(2, src_tokens, half_width)[:, :ntok]
    )


def _token_rows(
    src_kv_data: torch.Tensor, row_shape: tuple[int, ...], ntok: int
) -> torch.Tensor:
    """Return the first ``ntok`` rows of a token-major slab.

    Args:
        src_kv_data: KV for whole chunks laid out one row per token in token
            order, as the MLA and legacy rank-4 Triton extracts write it.
        row_shape: Shape of one token's row.
        ntok: Slots to fill, at most the slab's token count.

    Returns:
        ``[ntok, *row_shape]``.

    Raises:
        RuntimeError: If the slab is not a whole number of rows or holds
            fewer than ``ntok`` of them.

    Like :func:`_slab_rows`, the slab can hold more rows than there are
    slots when one block of a fully cached prompt is held back.
    """
    row = 1
    for dim in row_shape:
        row *= dim
    if (
        ntok < 0
        or row <= 0
        or src_kv_data.numel() % row
        or src_kv_data.numel() // row < ntok
    ):
        raise RuntimeError(
            f"Maru: slab of {src_kv_data.numel()} elements does not hold "
            f"{ntok} token rows of shape {tuple(row_shape)}"
        )
    return src_kv_data.reshape(-1, *row_shape)[:ntok]


def _chunk_keys(token_ids: list[int], chunk_tokens: int) -> list[str]:
    """Generate maru keys for each chunk of the token prefix.

    Each chunk's key = hash of all tokens from the beginning up to the end of
    that chunk, so chunk N's key encodes the full prefix context (not just its
    own tokens) — prefixes that diverge produce different keys from the
    divergence point on.

    Uses one **incremental** blake2b: each chunk feeds only its own tokens and
    the running digest reflects the whole prefix so far. This is O(n) total,
    replacing the previous O(n²) (re-hash the growing prefix per chunk), which
    measured ~5 ms on a 15k-token prompt on the scheduler's TTFT critical path
    (design note: if1 gap decomposition). The digest is deterministic
    (hashlib, PYTHONHASHSEED-independent) and self-consistent across the store
    and load paths; it is opaque to Maru so the algorithm choice is free.

    Args:
        token_ids: Full list of prompt token IDs.
        chunk_tokens: Number of tokens per chunk.

    Returns:
        List of maru key strings, one per full chunk.
    """
    num_full_chunks = len(token_ids) // chunk_tokens
    if num_full_chunks == 0:
        return []
    arr = torch.tensor(token_ids[: num_full_chunks * chunk_tokens]).numpy()
    hasher = hashlib.blake2b(digest_size=8)  # 8 bytes → 16 hex chars
    keys = []
    for i in range(num_full_chunks):
        hasher.update(arr[i * chunk_tokens : (i + 1) * chunk_tokens].tobytes())
        keys.append(f"kv_{hasher.hexdigest()}")
    return keys


_REMOVED_STORAGE_KNOBS = (
    "maru_rdma_device",
    "maru_rdma_staging_size",
    "maru_rdma_timeout_s",
    "maru_remote_cxl_agent_key_file",
    "maru_write_hints",
    "maru_write_wait_ms",
    "maru_pin_pools",
    "maru_cpu_pool_size",
    "maru_cxl_pool_size",
    "maru_write_order",
    "maru_read_order",
)
# Share of worker staging reserved for loads when either transfer is async.
_NODE_ASYNC_LOAD_RESERVE = 0.5
# Failed handler creations in a row (5 s apart) after which the engine says,
# at ERROR, that it serves without the cache and what to check
_HANDLER_FAILURES_BEFORE_ERROR = 12
# Chunks per READ batch of a loader thread: a batch's GPU copies run while the
# next batch is read, so the copy of a request no longer waits for its whole
# READ.
_LOAD_PIPELINE_CHUNKS = 8


class _QueuedCopyError(RuntimeError):
    """A chunk of a pipelined load batch failed after its copies were queued."""


class _UnconfirmedCopyError(RuntimeError):
    """The worker stopped: a GPU copy could not be confirmed finished, and
    vLLM must not reuse or compute into blocks it may still read or write."""


# What the copies of stopped workers may still use, with the workers
# themselves: never released, so neither a worker's teardown nor its GC
# frees anything before the process exits.
_KEPT_UNTIL_EXIT: list[Any] = []


# Reasons a maru_node read misses now and then: the key went between the
# scheduler's lookup and the read, or the node was short of time or room
_EXPECTED_MISSES = frozenset(
    {
        "absent",
        "offline",
        "busy",
        "timeout",
        "no_slot",
        "gate_busy",
        "transport_busy",
        "kept_limit",
        "no_peer",
        "stale_reg",
        "generation",
    }
)


class _LoadMissError(RuntimeError):
    """Keys of a maru_node load not read, with the reasons the handler
    recorded (``lookup:absent``, ``reader:no_slot``, ...). ``expected``: every
    reason is one of _EXPECTED_MISSES (logged as a warning)."""

    def __init__(self, missing: int, total: int, what: str, reasons: dict[str, int]):
        self.expected = bool(reasons) and all(
            reason.rpartition(":")[2] in _EXPECTED_MISSES for reason in reasons
        )
        super().__init__(
            f"{missing} of {total} {what} not readable: {reasons or 'no reason known'}"
        )


@dataclass(eq=False)
class _LeasedLoad:
    """A chunk load with FIFO queues for posted READs and submitted copies."""

    req_meta: MaruReqMeta
    layers: list[tuple[str, torch.Tensor, int]]
    chunk_keys: list[str]
    slot_mapping: torch.Tensor
    attn_metadata: Any
    stream: Any
    handler: Any
    pending: deque[tuple[Any, list[Any], MaruReqMeta]] = field(default_factory=deque)
    window: deque[tuple[_LeasedBatch, Any]] = field(default_factory=deque)
    batches: int = 0


@dataclass(eq=False)
class _LeasedBatch:
    """One batch of a leased load: its chunk keys, the token range
    ``[lo, hi)`` it writes, and the range to recompute from it."""

    keys: list[str]
    lo: int
    hi: int
    rest: MaruReqMeta
    started_at: float = field(default_factory=time.monotonic)


@dataclass(eq=False)
class _NodeRead:
    """A maru_node load whose last batch's READ is in flight: the loader
    thread takes the answer later (``_finish_node_read``) and queues the
    batch's copies then. The load's earlier batches stay in ``load``."""

    load: _LeasedLoad
    batch: _LeasedBatch
    # The batch's retrieve: done() once the node answered
    started: Any

    @property
    def req_meta(self) -> MaruReqMeta:
        return self.load.req_meta


class _CopyAhead:
    """Copy chunk slabs to the device ahead of the injects that read them.

    A load without a placement kernel copies one chunk slab to the device and
    then injects it layer by layer. On one stream each copy waits for the
    previous chunk's injects, so the copy engine idles while they run, at
    every chunk. Here the copies run on a side stream into a ring of
    ``depth`` device slabs, so that the next chunk's copy overlaps this
    chunk's injects. Both directions are ordered: the consumer stream waits
    for a slab's copy before injecting it, and a slab is overwritten only
    after the injects that read it.

    Host slabs must stay valid until their copies finish. The consumer
    stream waits for every copy, so synchronizing it, or an event recorded on
    it after the last inject, covers them; ``synchronize`` waits for the
    copies alone. One instance serves one consumer stream on one thread.
    """

    def __init__(
        self, device: torch.device, consumer: torch.cuda.Stream, depth: int
    ) -> None:
        self.consumer = consumer
        self.stream = torch.cuda.Stream(device=device, priority=-1)
        self._device = device
        self._depth = depth
        # Per slab shape: one [device slab, event after its last inject]
        # per ring position, and the position its next slab takes
        self._rings: dict[tuple, list[list]] = {}
        self._turns: dict[tuple, int] = {}

    def stage(self, host: torch.Tensor) -> tuple[torch.Tensor, list]:
        """Queue the copy of ``host`` and make the consumer stream wait for it.

        Returns:
            The device slab, and its ring slot, which ``done`` takes once the
            injects that read the slab are queued.
        """
        key = (tuple(host.shape), host.dtype)
        ring = self._rings.get(key)
        if ring is None:
            ring = self._rings[key] = [[None, None] for _ in range(self._depth)]
        turn = self._turns.get(key, 0)
        self._turns[key] = turn + 1
        slot = ring[turn % self._depth]
        if slot[1] is not None:
            self.stream.wait_event(slot[1])
        with torch.cuda.stream(self.stream):
            if slot[0] is None:
                slot[0] = torch.empty(host.shape, dtype=host.dtype, device=self._device)
                # The consumer reads it: free the slab only after those reads
                slot[0].record_stream(self.consumer)
            slot[0].copy_(host, non_blocking=True)
        self.consumer.wait_stream(self.stream)
        return slot[0], slot

    def done(self, slot: list) -> None:
        """Let the slot's slab be overwritten once the injects queued so far ran."""
        slot[1] = self.consumer.record_event()

    def synchronize(self) -> None:
        """Wait for every queued copy, so that the host slabs may be released."""
        self.stream.synchronize()


# Keys a maru_node config must leave out: the StorageService owns them now
_NODE_KEYS_ELSEWHERE = {
    "maru_pool_size": "the node config sizes its store",
    "maru_cpu_pool_size": "the node config sizes its store",
    "maru_cxl_pool_size": "the node config sizes its store",
    "maru_auto_expand": "the node config sizes its store",
    "maru_write_order": "a node serves one store",
    "maru_read_order": "a node serves one store",
    "maru_chunk_size": "the node config sets the page size",
    "maru_remote_cxl_agent_key_file": "the node config holds the RDMA settings",
    "maru_write_hints": "the node config holds the write hint settings",
    "maru_write_wait_ms": "the node config holds the write hint settings",
    "maru_server_url": "the StorageService names MaruServer at ATTACH",
    "maru_node_id": "the StorageService names the node",
    "maru_instance_id": "the StorageService names the node",
    "maru_storage_backend": "maru_node selects the StorageService path",
    "maru_pin_pools": "node pools are always page-locked",
    "maru_eager_map": "it is not used on the maru_node path",
    "maru_rdma_device": "set remote.rdma_device in the GPU node config",
    "maru_rdma_staging_size": "set remote.staging_size in the GPU node config",
    "maru_rdma_timeout_s": "set remote.timeout_s in the GPU node config",
}


def _is_node(extra: dict[str, Any]) -> bool:
    """Whether the config takes the StorageService path (maru_node)."""
    return "maru_node" in extra


def _validate_node_config(extra: dict[str, Any]) -> None:
    """Refuse maru_node configs with keys of the old storage backends."""
    node = extra.get("maru_node")
    if not isinstance(node, str) or not node:
        raise ValueError("maru_node must be the path of the StorageService socket")
    for key, why in _NODE_KEYS_ELSEWHERE.items():
        if key in extra:
            raise ValueError(f"{key} does not go with maru_node: {why}")
    for name in ("maru_engine_id", "maru_cache_namespace"):
        if not extra.get(name):
            raise ValueError(f"maru_node requires {name}")


def _validate_storage_config(extra: dict[str, Any]) -> bool:
    """Validate the node or CXL configuration before using cache data."""
    backend = extra.get("maru_storage_backend", "cxl")
    reject_removed_backend("maru_storage_backend", backend)
    if _is_node(extra):
        _validate_node_config(extra)
        return False
    if backend != "cxl":
        raise ValueError("maru_storage_backend must be 'cxl'")
    if any(name in extra for name in _REMOVED_STORAGE_KNOBS):
        raise ValueError(
            "Storage-session settings were removed; configure the store on the GPU "
            "StorageService and set maru_node to its socket path"
        )
    return False


def _several_group_defaults(
    extra: dict[str, Any], groups: list[KVGroup]
) -> dict[str, Any]:
    """Turn on async loads for a model with several KV cache groups unless set.

    vLLM 0.31+ accepts a failure by request ID while the request waits for KV.
    A failed sync load is reported by block ID and stops the engine with
    several groups (xcena-dev/maru#126). ``check_multi_group_support``
    refuses an explicit ``maru_async_load=false``.
    """
    knob = "maru_async_load"
    if len(groups) <= 1 or knob in extra or _RENAMED_KNOBS[knob] in extra:
        return extra
    logger.info(
        "Maru: %d KV cache groups, so loads are async (maru_async_load=true)",
        len(groups),
    )
    return {**extra, knob: True}


def _tensor_parallel_defaults(
    extra: dict[str, Any], tp_size: int, pp_size: int = 1
) -> dict[str, Any]:
    """Load every hit asynchronously above one worker, and refuse
    ``maru_async_load=false``.

    A sync load runs in the step that computes its request, and a worker
    whose load fails is the only one that knows. Under tensor parallelism the
    all-reduce in every layer spreads its unfilled KV to every rank, and the
    other ranks store what they computed from it (xcena-dev/maru#135). Under
    pipeline parallelism a stage passes the hidden states it computed from
    unfilled KV to the next stage. With async loads, vLLM combines the
    workers' results before scheduling the request, so it can apply a
    failure on one worker to the whole request.

    Raises:
        ValueError: If ``maru_async_load`` is set to false.
    """
    knob = "maru_async_load"
    sizes = f"TP={tp_size}" + (f", PP={pp_size}" if pp_size > 1 else "")
    if knob in extra or _RENAMED_KNOBS[knob] in extra:
        if not _get_knob(extra, knob):
            raise ValueError(
                "MaruKVConnector loads only between steps under tensor or "
                "pipeline parallelism (maru_async_load=true, its default "
                f"there), so it does not take maru_async_load=false at {sizes}: "
                "a worker whose sync load failed would compute from unfilled "
                "KV, and the other workers would compute and store from its "
                "result (xcena-dev/maru#135)"
            )
        return extra
    logger.info("Maru: %s, so loads are async (maru_async_load=true)", sizes)
    return {**extra, knob: True}


def _effective_chunk_tokens(extra, groups, block_size):
    requested = int(extra.get("maru_kv_chunk_tokens", DEFAULT_KV_CHUNK_TOKENS))
    unit = chunk_unit(groups, block_size) if len(groups) > 1 else block_size
    aligned = requested
    if requested % unit:
        aligned = max(unit, requested // unit * unit)
        logger.warning(
            "maru_kv_chunk_tokens %d not aligned to %d-token blocks, adjusted to %d",
            requested,
            unit,
            aligned,
        )
    if len(groups) <= 1:
        return aligned
    effective = chunk_tokens_for_groups(groups, aligned, block_size)
    if effective != aligned:
        logger.warning(
            "maru_kv_chunk_tokens %d set to block_size %d: a Mamba "
            "group keeps its state only at block ends",
            aligned,
            effective,
        )
    return effective


def _run_settings(config: Any) -> dict[str, Any]:
    """The dtypes vLLM runs the weights and the KV cache in, and the method it
    quantizes the weights with: what makes the same weights compute other KV
    for the same tokens."""
    model = config.model_config
    settings = {
        "dtype": str(getattr(model, "dtype", None)),
        "kv_dtype": getattr(config.cache_config, "cache_dtype", None),
    }
    # The method vLLM runs the weights with and its settings, which hf_config
    # does not name when it quantizes them at load (--quantization fp8,
    # --quantization-config): the same checkpoint then computes other KV.
    quantization = getattr(model, "quantization", None)
    if quantization is not None:
        settings["quantization"] = str(quantization)
    quantization_config = getattr(model, "quantization_config", None)
    if quantization_config is not None:
        settings["quantization_config"] = (
            asdict(quantization_config)
            if is_dataclass(quantization_config)
            and not isinstance(quantization_config, type)
            else quantization_config
        )
    return settings


def _digest(identity: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(identity, sort_keys=True, default=str).encode()
    ).hexdigest()


def _namespace_digest(
    extra: dict[str, Any],
    config: Any,
    kv_cache_config: Any,
    chunk_tokens: int,
    fp8_encoding: str | None,
) -> str:
    """Bind the node namespace to the model and its stored KV format."""
    model = config.model_config
    groups = getattr(kv_cache_config, "kv_cache_groups", ())
    use_mla = bool(getattr(model, "use_mla", False))
    total_heads = (
        model.get_total_num_kv_heads()
        if hasattr(model, "get_total_num_kv_heads")
        else None
    )
    tp_size = int(getattr(config.parallel_config, "tensor_parallel_size", 1) or 1)
    slice_heads = None
    if use_mla:
        slice_heads = 1
    elif total_heads:
        slice_heads = max(1, total_heads // tp_size)
    model_config = {
        k: v
        for k, v in model.hf_config.to_dict().items()
        if k not in _NODE_LOCAL_CONFIG_FIELDS
    }
    settings = _run_settings(config)
    settings["kv_dtype"] = canonical_kv_dtype(settings["kv_dtype"])
    if fp8_encoding is not None:
        settings["kv_encoding"] = fp8_encoding
    identity = {
        "namespace": extra["maru_cache_namespace"],
        "storage_backend": "maru_node",
        "revision": getattr(model, "revision", None),
        "model_config": model_config,
        **settings,
        "block_size": config.cache_config.block_size,
        "chunk_tokens": chunk_tokens,
        "format": "maru-KV_2LTD-v2",
        "use_mla": use_mla,
        "total_kv_heads": total_heads,
        "kv_groups": [
            group_format(g, multi_group=len(groups) > 1, slice_heads=slice_heads)
            for g in groups
        ],
        # Under pipeline parallelism each process lists its own stage's
        # layers: every stage names the formats they keep instead, and keys
        # name each stage's layers
        "skip_layers": sorted(
            getattr(config.cache_config, "kv_cache_dtype_skip_layers", ()) or ()
        ),
    }
    if _pp_size(config) > 1:
        identity["kv_groups"] = [stage_formats(g, 1) for g in identity["kv_groups"]]
    load_format = getattr(getattr(config, "load_config", None), "load_format", None)
    if str(getattr(load_format, "value", load_format)) == "dummy":
        identity["load_format"] = "dummy"
    draft = _draft_model(config)
    # vLLM gives these model-free proposers the target config.
    if draft is not None and draft["method"] not in (
        "ngram",
        "ngram_gpu",
        "custom_class",
    ):
        if draft["method"] in ("mtp", "dspark"):
            path = getattr(config.speculative_config.draft_model_config, "model", None)
            if path is not None and path in (
                getattr(model, "model", None),
                getattr(model, "model_weights", None),
            ):
                del draft["weights"]
                if draft["revision"] == _loaded_weights(model)[1]:
                    del draft["revision"]
        identity["draft"] = draft
    digest = format_digest(identity)
    logger.info(
        "Maru cache namespace %s (from %r); engines share KV only with the same value",
        digest[:16],
        extra["maru_cache_namespace"],
    )
    return digest


# A commit as the hub names it, and where the Hugging Face cache keeps the
# files of one: <cache>/models--<org>--<name>/snapshots/<commit>
_COMMIT = re.compile(r"[0-9a-f]{40}")
_HUB_SNAPSHOT = re.compile(r"(?:^|/)models--([^/]+)/snapshots/([0-9a-f]{40})/?$")


def _hub_snapshot(path: Any) -> tuple[str, str] | None:
    """The hub name and commit of a Hugging Face cache snapshot, else None."""
    found = _HUB_SNAPSHOT.search(str(path)) if path else None
    return (found[1].replace("--", "/"), found[2]) if found else None


def _loaded_weights(model: Any) -> tuple[Any, Any]:
    """Name the weights a model config loads: by the model vLLM serves, and
    by the commit vLLM resolved its hub revision to, else the revision.

    vLLM resolves a hub revision to huggingface_hub's ResolvedRevision, whose
    string stays the revision asked for, such as "main", which the hub can
    move to other weights. Under HF_HUB_OFFLINE=1 vLLM serves a snapshot of
    the Hugging Face cache in place of the hub name. A snapshot holds the
    files of one commit, so it is named by the hub name and that commit, as
    an engine that loads the commit online is, whichever cache it is in.
    """
    weights = getattr(model, "model", None)
    revision = getattr(model, "revision", None)
    return _hub_snapshot(weights) or (
        weights,
        getattr(revision, "resolved", None) or revision,
    )


def _spec_format(spec: Any) -> dict[str, Any]:
    """What a KV cache spec says of the bytes it holds: its kind, and the
    dtypes and quantization it keeps them in. Its sizes change with the TP
    size and its block size with the engine's setting, and the objects depend
    on neither. An MLA spec keeps the cache_dtype setting as given, and vLLM
    reads "fp8" as "fp8_e4m3" wherever it reads the setting."""
    found: dict[str, Any] = {"kind": type(spec).__name__}
    for name in ("dtype", "dtypes", "kv_quant_mode", "cache_dtype_str"):
        value = getattr(spec, name, None)
        if isinstance(value, Enum):
            found[name] = value.name
        elif isinstance(value, (tuple, list)):
            found[name] = [str(item) for item in value]
        elif value is not None:
            found[name] = str(value)
    if found.get("cache_dtype_str") == "fp8":
        found["cache_dtype_str"] = "fp8_e4m3"
    return found


def _kv_cache_format(kv_cache_config: Any) -> list[dict[str, Any]]:
    """What the KV cache config says of the bytes each group stores.

    vLLM builds it from the specs the workers report once the model has
    loaded, and hands the scheduler the first worker's with each
    UniformTypeKVCacheSpecs group's first spec in its place
    (generate_scheduler_kv_cache_config): each group is named by that spec
    here too. The specs name what the KV cache dtype setting does not: the
    attention type, a packed format a model picks as it loads (DeepSeek-V4.1's
    fp8_ds_mla), and a Mamba-type state's dtypes.
    """
    specs = []
    for group in kv_cache_config.kv_cache_groups:
        spec = group.kv_cache_spec
        members = getattr(spec, "kv_cache_specs", None)
        specs.append(next(iter(members.values())) if members else spec)
    return [_spec_format(spec) for spec in specs]


def _draft_model(config: Any) -> dict[str, Any] | None:
    """The draft model a speculative method runs, whose layers store their
    KV with the target's: named as the target's weights are, and by the method
    and the quantization it runs. None without a draft model, as for n-gram."""
    speculative = getattr(config, "speculative_config", None)
    draft = getattr(speculative, "draft_model_config", None)
    if draft is None:
        return None
    weights, revision = _loaded_weights(draft)
    quantization = getattr(draft, "quantization", None) or getattr(
        speculative, "quantization", None
    )
    method = getattr(speculative, "method", None)
    return {
        "method": None if method is None else str(method),
        "weights": weights,
        "revision": revision,
        "quantization": None if quantization is None else str(quantization),
    }


def _cxl_namespace(
    extra: dict[str, Any], config: Any, kv_cache_config: Any = None, log: bool = True
) -> str:
    """The namespace engines share KV under on the cxl backend.

    MaruServer keeps one key space for every engine on it, and a chunk key
    hashes only the prompt's tokens, so engines that compute other KV for the
    same tokens must name it apart: other weights, another model config,
    another dtype, KV cache format or quantization, random weights, or another
    draft model. The weights are named by ``maru_cache_namespace`` when it is
    set, else by the model vLLM serves, and by their commit (_loaded_weights).

    The scheduler's namespace names the keys: the workers store under the
    suffix it sends with every step (MaruConnectorMetadata.layout_suffix). A
    model can change its hf_config and the KV cache dtype setting where a
    worker loads it (vLLM's Transformers backend writes the dtype it runs,
    DeepSeek-V4.1 its packed KV format), and the scheduler sees the change
    only where the worker runs in its process (vLLM's uni executor, the
    default for one GPU). The namespace names the KV cache dtype setting as
    the scheduler holds it, and the KV cache config the workers report
    (_kv_cache_format), which tells apart what the setting does not; the
    model config is named by the overrides the engine applies to it.

    The TP size is left out, so that engines with other TP sizes still share
    the KV heads they both hold, and so are the block size and the chunk
    length: the objects lay KV out token by token (an MLA group's key names
    its block size) and the key names the chunk length.
    """
    model = config.model_config
    weights, revision = _loaded_weights(model)
    overrides = getattr(model, "hf_overrides", None)
    if callable(overrides):
        # A function prints with its address, which differs between processes
        fn = overrides if hasattr(overrides, "__qualname__") else type(overrides)
        overrides = f"{fn.__module__}.{fn.__qualname__}"
    config_path = getattr(model, "hf_config_path", None)
    settings = _run_settings(config)
    if settings["kv_dtype"] == "fp8":
        # vLLM reads "fp8" as "fp8_e4m3" wherever it reads the setting
        settings["kv_dtype"] = "fp8_e4m3"
    encoding = configured_fp8_encoding(settings["kv_dtype"])
    if encoding is not None:
        settings["kv_encoding"] = encoding
    if kv_cache_config is not None:
        settings["kv_format"] = _kv_cache_format(kv_cache_config)
    identity = {
        "weights": extra.get("maru_cache_namespace") or weights,
        "revision": revision,
        "hf_overrides": overrides or None,
        "hf_config_path": _hub_snapshot(config_path) or config_path,
        "storage_backend": "cxl",
        **settings,
    }
    # Each set only where it changes the KV, so that other engines keep theirs
    skip_layers = getattr(config.cache_config, "kv_cache_dtype_skip_layers", None)
    if skip_layers:
        identity["kv_cache_dtype_skip_layers"] = sorted(skip_layers)
    load_format = getattr(getattr(config, "load_config", None), "load_format", None)
    if str(getattr(load_format, "value", load_format)) == "dummy":
        # Random weights: no engine that loads the checkpoint may read their KV
        identity["load_format"] = "dummy"
    draft = _draft_model(config)
    if draft is not None:
        identity["draft"] = draft
    digest = _digest(identity)
    if log:
        logger.info(
            "Maru cxl namespace %s (weights %r); engines share KV only with the "
            "same value",
            digest[:16],
            identity["weights"],
        )
    return digest


def _require_fixed_kv_scales(cache: Any, owner: str) -> None:
    """Refuse an FP8 KV cache whose scales vLLM calculates at runtime
    (calculate_kv_scales, up to vLLM 0.27): every engine calculates its own,
    so KV one engine stored would load with another's scales."""
    if str(getattr(cache, "cache_dtype", "")).startswith("fp8") and getattr(
        cache, "calculate_kv_scales", False
    ):
        raise ValueError(
            f"{owner} requires calculate_kv_scales=False for FP8 KV caches: "
            "runtime scales can differ between engines"
        )


def _unnamed_inputs(config: Any) -> list[str]:
    """What a cxl engine computes its KV from that no setting names: files
    loaded from a local path, where other files can later be written under the
    same settings (a Hugging Face cache snapshot names its commit), and a
    callable hf_overrides, named only by the function's name."""
    model = config.model_config
    draft = getattr(
        getattr(config, "speculative_config", None), "draft_model_config", None
    )
    paths = [
        ("weights", getattr(model, "model", None)),
        ("the model config", getattr(model, "hf_config_path", None)),
        ("the draft model", getattr(draft, "model", None)),
    ]
    found, seen = [], set()
    for what, path in paths:
        # A draft that is the target model (MTP) is named once
        if path and path not in seen and not _hub_snapshot(path):
            seen.add(path)
            if os.path.exists(str(path)):
                found.append(f"{what} loaded from a local path ({path})")
    if callable(getattr(model, "hf_overrides", None)):
        found.append("a callable hf_overrides, named only by the function's name")
    return found


def _cxl_engine_config(
    extra: dict[str, Any], config: Any, kv_cache_config: Any = None, log: bool = True
) -> dict[str, Any]:
    """Check a cxl engine and name the namespace its keys carry, logging it
    where ``log`` is set: in the scheduler, whose namespace the workers use.

    Raises:
        ValueError: For context parallelism, for FP8 KV cache
            scales calculated at runtime, and without ``maru_cache_namespace``
            for files loaded from a local path or a callable hf_overrides.
    """
    # No key names a context-parallel rank's tokens
    _validate_cxl_parallelism(getattr(config, "parallel_config", None))
    _require_fixed_kv_scales(config.cache_config, "Maru on the cxl backend")
    model = config.model_config
    path = getattr(model, "model", None)
    if not extra.get("maru_cache_namespace"):
        unnamed = _unnamed_inputs(config)
        if unnamed:
            raise ValueError(
                "Maru on the cxl backend requires maru_cache_namespace for "
                + "; ".join(unnamed)
                + ": no setting tells them from other files later written to the "
                "same path, or from another function of the same name, and "
                "engines would load each other's KV. Set it to a name of these "
                "exact inputs, such as the weights' checkpoint revision, and "
                "change it whenever they change"
            )
        if path and not _hub_snapshot(path):
            if not _COMMIT.fullmatch(str(_loaded_weights(model)[1])):
                logger.warning(
                    "Maru cannot tell which commit of %s vLLM loads: an engine "
                    "started after the hub moves the revision to other weights "
                    "would load the KV these computed. Pass --revision with a "
                    "commit, or set maru_cache_namespace",
                    path,
                )
    return {
        **extra,
        "maru_cache_namespace": _cxl_namespace(extra, config, kv_cache_config, log),
    }


def _cxl_key_suffix(namespace: str | None) -> str:
    """The part of a cxl object key that names the engine's namespace."""
    return f"_m{namespace[:16]}" if namespace else ""


def _node_engine_config(
    extra: dict[str, Any],
    config: Any,
    kv_cache_config: Any = None,
    *,
    groups: list[KVGroup] | None = None,
) -> dict[str, Any]:
    """Check a maru_node engine and bind its namespace to the engine geometry.

    Workers copy between the GPU and a page-locked node pool as the cxl
    backend copies to CXL, so the cxl combinations hold (asynchronous loads
    and stores, overlap, layerwise, CUDA graphs, TP, DP). Every rank shares
    ``maru_engine_id``; MaruServer tells ranks apart by their tp_rank.

    Raises:
        ValueError: If vLLM would not recompute a failed load, or for
            context parallelism.
    """
    if (
        getattr(config.kv_transfer_config, "kv_load_failure_policy", None)
        != "recompute"
    ):
        raise ValueError(
            "maru_node requires kv_load_failure_policy='recompute': a load whose "
            "KV is unavailable or gone is computed again"
        )
    # No key names a context-parallel rank's tokens
    _validate_cxl_parallelism(getattr(config, "parallel_config", None))
    cache = config.cache_config
    _require_fixed_kv_scales(cache, "maru_node")
    if groups is None:
        groups = (
            describe_kv_groups(kv_cache_config) if kv_cache_config is not None else []
        )
    chunk_tokens = _effective_chunk_tokens(extra, groups, cache.block_size)
    fp8_encoding = configured_fp8_encoding(cache.cache_dtype)
    digest = _namespace_digest(
        extra, config, kv_cache_config, chunk_tokens, fp8_encoding
    )
    return {
        **extra,
        "maru_cache_namespace": digest,
        "maru_kv_chunk_tokens": chunk_tokens,
        "_maru_fp8_encoding": fp8_encoding,
        "_maru_vllm_instance": getattr(config, "instance_id", None),
    }


_TRANSFER_KNOBS = ("maru_async_load", "maru_async_store")
# Transfer defaults of each node socket, asked once per process
_node_transfer_cache: dict[str, dict[str, bool | None]] = {}


def _node_transfer_defaults(
    extra: dict[str, Any], async_scheduling: bool = False
) -> dict[str, Any]:
    """Take the transfer modes the node advises unless the config sets them.

    The node derives them from its store. They are asked once per process
    with a probe ATTACH and logged once; an explicit value, either name,
    wins. Under vLLM's async scheduling loads are async whatever the node
    advises: a failed sync load is reported only after vLLM has scheduled
    the request's next step.

    Raises:
        ValueError: If ``maru_async_load`` is false under async scheduling,
            or a mode is unset and the node cannot be reached: the scheduler
            and the workers must decide alike.
    """
    knob = "maru_async_load"
    forced_async = False
    if async_scheduling:
        if knob in extra or _RENAMED_KNOBS[knob] in extra:
            if not _get_knob(extra, knob):
                raise ValueError(
                    "maru_node with maru_async_load=false requires vLLM async "
                    "scheduling off (--no-async-scheduling): a failed sync "
                    "load is reported after vLLM has scheduled the request's "
                    "next step"
                )
        else:
            extra = {**extra, knob: True}
            forced_async = True
    unset = [
        k for k in _TRANSFER_KNOBS if k not in extra and _RENAMED_KNOBS[k] not in extra
    ]
    if not unset:
        if forced_async:
            logger.info("Maru: async scheduling is on, so loads are async")
        return extra
    socket = extra["maru_node"]
    defaults = _node_transfer_cache.get(socket)
    first = defaults is None
    if defaults is None:
        from maru_common.config import MaruConfig
        from maru_handler.client import probe_node

        try:
            reply = probe_node(
                MaruConfig(
                    maru_node=socket,
                    engine_id=extra["maru_engine_id"],
                    cache_namespace=extra["maru_cache_namespace"],
                    auto_connect=False,
                )
            )
        except Exception as e:
            raise ValueError(
                f"Maru: cannot ask the StorageService at {socket} for its "
                f"transfer defaults ({e}); start it before vLLM, or set "
                "maru_async_load and maru_async_store"
            ) from e
        advised = reply.transfer_defaults
        defaults = {
            "maru_async_load": advised.async_load,
            "maru_async_store": advised.async_store,
        }
        _node_transfer_cache[socket] = defaults
    taken = {k: defaults[k] for k in unset if defaults[k] is not None}
    out = {**extra, **taken}
    if first or forced_async:
        sources = {k: "node" if k in taken else "config" for k in _TRANSFER_KNOBS}
        if forced_async:
            sources[knob] = "async scheduling"
            if defaults[knob] is False:
                sources[knob] += ", overriding the node's advice"
        logger.info(
            "Maru: transfer modes: %s",
            ", ".join(
                f"{k}={bool(_get_knob(out, k))} ({sources[k]})" for k in _TRANSFER_KNOBS
            ),
        )
    return out


def _validate_cxl_parallelism(parallel_config: Any) -> None:
    """Refuse parallel layouts whose KV Maru cannot address yet.

    Tensor parallelism is supported: every rank's keys name the slice it
    holds, a range of KV heads or its part of each Mamba-type state (see
    ``maru_common.kv_shard``). Pipeline parallelism is checked on its own
    (``_check_pipeline_parallelism``): every stage's keys name its range of
    layers. Context parallelism splits a chunk's tokens across ranks, which
    no key names. Rather than fail mid-request or load another rank's KV, it
    is refused at startup.

    Args:
        parallel_config: vLLM's ``ParallelConfig``.

    Raises:
        ValueError: If context parallelism is enabled.
    """
    sizes = {
        name: int(getattr(parallel_config, name, 1) or 1)
        for name in (
            "decode_context_parallel_size",
            "prefill_context_parallel_size",
        )
    }
    unsupported = {name: size for name, size in sizes.items() if size != 1}
    if unsupported:
        raise ValueError(
            "MaruKVConnector supports tensor and pipeline parallelism but not "
            + ", ".join(f"{name}={size}" for name, size in unsupported.items())
        )


def _pp_size(vllm_config: Any) -> int:
    """vLLM's pipeline parallel size; 1 without pipeline parallelism."""
    parallel_config = getattr(vllm_config, "parallel_config", None)
    return int(getattr(parallel_config, "pipeline_parallel_size", 1) or 1)


def _pp_rank() -> int:
    """This worker's pipeline stage; vLLM builds the group beforehand."""
    from vllm.distributed.parallel_state import get_pp_group

    return int(get_pp_group().rank_in_group)


def _pp_stage_layers(vllm_config: Any) -> tuple[int, list[tuple[int, int]]]:
    """The model's layer count and each pipeline stage's layers.

    Each stage's range ``[start, end)`` comes from vLLM's own split
    (``get_pp_indices``, which follows ``VLLM_PP_LAYER_PARTITION``), so the
    scheduler names every stage's keys as that stage's workers do. The
    scheduler cannot read them from its KV cache config, which lists the
    first stage's layers only.

    Returns:
        ``(0, [])`` at PP=1, else ``(total layers, [range per stage])``.
    """
    pp_size = _pp_size(vllm_config)
    if pp_size == 1:
        return 0, []
    from vllm.distributed.utils import get_pp_indices

    model = vllm_config.model_config
    total = (
        model.get_total_num_hidden_layers()
        if hasattr(model, "get_total_num_hidden_layers")
        else model.hf_text_config.num_hidden_layers
    )
    total = int(total)
    return total, [get_pp_indices(total, rank, pp_size) for rank in range(pp_size)]


def _in_stage(
    shard: KVShard, stage: tuple[int, int] | None, total_layers: int
) -> KVShard:
    """``shard`` as a pipeline stage holding ``stage`` holds it; unchanged
    without pipeline parallelism (``stage`` None)."""
    if stage is None:
        return shard
    return with_layers(shard, stage[0], stage[1], total_layers)


def _check_pipeline_parallelism(
    vllm_config: Any, groups: Sequence[KVGroup], pp_size: int
) -> None:
    """Refuse what Maru does not yet store under pipeline parallelism.

    Each stage stores and loads its own layers under keys that name them,
    for a model with one KV cache group (dense attention, GQA or MLA).

    Raises:
        ValueError: On vLLM before 0.32, whose handshake does not tell the
            stages' workers apart; on a model with several KV cache groups;
            or with DSpark speculative decoding.
    """
    if not _vllm_version_at_least("0.32.0"):
        raise ValueError(
            f"MaruKVConnector supports pipeline_parallel_size={pp_size} on "
            "vLLM 0.32 or later, whose handshake names each worker's stage"
        )
    if len(groups) > 1:
        raise ValueError(
            f"MaruKVConnector does not support pipeline_parallel_size={pp_size} "
            f"for a model with {len(groups)} KV cache groups yet; it supports "
            "it for a model with one group (dense attention, GQA or MLA)"
        )
    if groups and groups[0].kind not in (GROUP_FULL, GROUP_MLA, GROUP_SLIDING_WINDOW):
        raise ValueError(
            f"MaruKVConnector does not support pipeline_parallel_size={pp_size} "
            f"for a model whose KV cache group is {groups[0].kind!r} "
            f"({groups[0].spec_name}); it supports it for attention KV "
            "(dense attention, GQA or MLA)"
        )
    if _speculative_method(vllm_config) == DSPARK_METHOD:
        raise ValueError(
            "MaruKVConnector does not support DSpark speculative decoding with "
            f"pipeline_parallel_size={pp_size} yet"
        )


def _tp_geometry(vllm_config: VllmConfig) -> tuple[int, int]:
    """Return ``(tp_size, total_kv_heads)`` for naming each rank's KV slice.

    An MLA latent, which every rank holds whole, counts as one KV head. At
    TP=1 this is ``(1, 1)`` without reading the model config: one rank holds
    every head, so nothing the model reports can change a TP=1 engine's keys.

    Raises:
        ValueError: Under TP, for a model vLLM reports no KV heads for.
    """
    parallel_config = getattr(vllm_config, "parallel_config", None)
    tp_size = int(getattr(parallel_config, "tensor_parallel_size", 1) or 1)
    if tp_size == 1:
        return 1, 1
    model_config = vllm_config.model_config
    if getattr(model_config, "use_mla", False):
        return tp_size, 1
    total_kv_heads = int(model_config.get_total_num_kv_heads())
    if total_kv_heads < 1:
        raise ValueError(
            "MaruKVConnector supports tensor parallelism only for models with "
            "attention layers; vLLM reports no KV heads for this one, as for an "
            "attention-free model such as Mamba"
        )
    return tp_size, total_kv_heads


def _tp_rank() -> int:
    """This worker's tensor-parallel rank; vLLM builds the group beforehand."""
    from vllm.distributed.parallel_state import get_tensor_model_parallel_rank

    return get_tensor_model_parallel_rank()


def _names_attention_by_rank(
    groups: list[KVGroup], tp_size: int, total_kv_heads: int
) -> bool:
    """Whether attention slices are named by rank rather than by KV heads.

    With more TP ranks than KV heads, vLLM replicates each attention layer's
    heads by that layer's own count. The connector knows only the model's
    count, which sliding-window and full-attention layers need not share
    (see ``maru_common.kv_shard``). Such layers fall into several groups,
    or, with vLLM's hybrid KV cache manager off, into one full-attention
    group whose spec keeps the sliding window.
    """
    attention = [g for g in groups if g.kind in (GROUP_FULL, GROUP_SLIDING_WINDOW)]
    merged = any(
        g.kind == GROUP_FULL and g.sliding_window is not None for g in attention
    )
    return (len(attention) > 1 or merged) and tp_size > total_kv_heads


def _dp_index(vllm_config: VllmConfig) -> int:
    """This engine's data-parallel index; 0 without data parallelism.

    vLLM resets ``data_parallel_rank`` to 0 on each replica of a model
    without MoE layers, which runs as an independent engine, and keeps the
    replica's index in ``data_parallel_index``. Older vLLM has only the rank.
    """
    parallel_config = getattr(vllm_config, "parallel_config", None)
    index = getattr(parallel_config, "data_parallel_index", None)
    if index is None:
        index = getattr(parallel_config, "data_parallel_rank", 0)
    return int(index or 0)


def _rank_scoped_id(
    value: str,
    tp_rank: int,
    tp_size: int,
    dp_index: int,
    pp_rank: int = 0,
    pp_size: int = 1,
) -> str:
    """``value`` for one worker process: ``-dp<index>`` names a data-parallel
    replica after the first, ``-pp<rank>`` a pipeline stage above PP=1, and
    ``-tp<rank>`` a rank above TP=1."""
    if dp_index > 0:
        value = f"{value}-dp{dp_index}"
    if pp_size > 1:
        value = f"{value}-pp{pp_rank}"
    if tp_size > 1:
        value = f"{value}-tp{tp_rank}"
    return value


def _rank_scoped_extra(
    extra_config: dict[str, Any],
    tp_rank: int,
    tp_size: int,
    dp_index: int = 0,
    pp_rank: int = 0,
    pp_size: int = 1,
) -> dict[str, Any]:
    """Give each worker process its own ``maru_instance_id`` and ``maru_engine_id``.

    Every worker process connects its own MaruHandler and owns its own CXL
    pool. Under one configured id the server would see the processes as a
    single owner: pre-mapping skips the siblings' regions, usage is merged,
    and owner-scoped cleanup would reach regions a sibling still uses. A
    data-parallel replica runs its own TP
    group, so ``-dp<index>`` tells replicas apart, ``-pp<rank>`` the
    pipeline stages of one and ``-tp<rank>`` the ranks of a stage; replica 0
    keeps the ids it has without data parallelism. Without a configured
    instance id each process already draws its own UUID.
    """
    if tp_size == 1 and pp_size == 1 and dp_index == 0:
        return extra_config
    out = dict(extra_config)
    for name in ("maru_instance_id", "maru_engine_id"):
        if extra_config.get(name):
            out[name] = _rank_scoped_id(
                extra_config[name], tp_rank, tp_size, dp_index, pp_rank, pp_size
            )
    return out


def _vllm_version_at_least(minimum: str) -> bool:
    import vllm
    from packaging.version import InvalidVersion, Version

    try:
        return Version(getattr(vllm, "__version__", "unknown")) >= Version(minimum)
    except InvalidVersion:
        return False


def _speculative_method(vllm_config: VllmConfig) -> str | None:
    """The speculative decoding method vLLM runs, or None without one.

    A config that names no method reads as an unknown one, so the support
    checks refuse it on a model with several groups rather than take it for
    no speculative decoding.
    """
    spec = vllm_config.speculative_config
    if spec is None:
        return None
    return str(getattr(spec, "method", None) or "unknown")


def _dspark_layout_suffix(groups: Sequence[KVGroup]) -> str:
    """Name the ordered KV layout shared by the scheduler and workers.

    Include group boundaries: vLLM can redistribute the same layers among
    sliding-window groups. Callers without KVCacheConfig still get a
    DSpark-specific key distinct from ordinary chunk keys.
    """
    layout = json.dumps([group.layer_names for group in groups], separators=(",", ":"))
    digest = hashlib.blake2b(layout.encode(), digest_size=16).hexdigest()
    return f"_dspark_{digest}"


def _scheduler_lookahead_tokens(vllm_config: VllmConfig) -> int:
    """Read vLLM's slot margin, with the pre-property scheduler rules as fallback."""
    lookahead = getattr(vllm_config, "num_lookahead_tokens", None)
    if lookahead is not None:
        return int(lookahead)
    spec = vllm_config.speculative_config
    if spec is None or not (spec.use_eagle() or spec.uses_draft_model()):
        return 0
    # vLLM 0.23 added DFlash's extra anchor slot to the scheduler margin.
    anchor = spec.method == "dflash" and _vllm_version_at_least("0.23.0")
    return int(spec.num_speculative_tokens) + int(anchor)


def _async_load_budget(
    kv_cache_config: KVCacheConfig | None,
    vllm_config: VllmConfig,
    num_lookahead_tokens: int,
) -> int | None:
    """Reserve resume space where upstream admission does not cover it.

    vLLM 0.23+ reserves in-flight prompt tails, but not speculative lookahead.
    Without lookahead, let its allocation-aware reservation admit loads.
    """
    if not num_lookahead_tokens and _vllm_version_at_least("0.23.0"):
        return None
    total = (
        kv_cache_config.num_blocks
        if kv_cache_config is not None
        else vllm_config.cache_config.num_gpu_blocks
    )
    return total - 1 if total else None  # vLLM sets one null block aside.


def _group_admission(
    kv_cache_config: KVCacheConfig, vllm_config: VllmConfig
) -> tuple[GroupAdmission, ...]:
    """The blocks vLLM gives one request in each KV cache group.

    A full-attention or MLA group holds a block per ``block_size`` tokens; a
    sliding-window group at most vLLM's per-request admission cap, the
    window plus the tokens in flight; a circular buffer one block.
    """
    max_model_len = vllm_config.model_config.max_model_len
    in_flight = getattr(vllm_config, "max_in_flight_tokens", None)
    admission = []
    for group in kv_cache_config.kv_cache_groups:
        spec = group.kv_cache_spec
        members = getattr(spec, "kv_cache_specs", None)
        if isinstance(members, dict) and members:
            spec = next(iter(members.values()))
        if type(spec).__name__ == "CircularBufferSpec":
            admission.append(GroupAdmission(int(spec.block_size), fixed=1))
            continue
        cap = getattr(spec, "max_admission_blocks_per_request", None)
        admission.append(
            GroupAdmission(
                int(spec.block_size),
                cap=int(cap(in_flight, max_model_len))
                if cap is not None and in_flight
                else None,
            )
        )
    return tuple(admission)


def _uncacheable_request(request: Any) -> str | None:
    """The input that makes a request's KV depend on more than its token ids.

    Maru keys a chunk by its token ids alone, so a request with prompt
    embeddings, a cache salt, multimodal inputs or a LoRA adapter could load
    another request's KV. Such requests neither load nor store on any
    backend; vLLM's own prefix cache, which hashes these inputs, still
    applies to them (xcena-dev/maru#116).

    Returns:
        The name of the first such input, or None for a cacheable request.
    """
    if getattr(request, "prompt_embeds", None) is not None:
        return "prompt_embeds"
    if getattr(request, "cache_salt", None) is not None:
        return "cache_salt"
    if getattr(request, "mm_features", None):
        return "mm_features"
    if getattr(request, "lora_request", None):
        return "lora_request"
    return None


def _log_node_counters(handler: Any, role: str) -> None:
    """Log a maru_node handler's outcome counters (unavailable, not_found and
    reader failures apart)."""
    try:
        counters = handler.get_stats()["maru_node"]["counters"]
    except Exception:
        return
    if counters:
        logger.info(
            "Maru %s counters: %s",
            role,
            ", ".join(f"{k}={v}" for k, v in sorted(counters.items())),
        )


def _create_maru_handler(
    extra_config: dict[str, Any],
    *,
    pool_size_override: int | None = None,
    metadata_only: bool = False,
    load_only: bool = False,
):
    """Create and connect a MaruHandler from extra_config.

    Args:
        extra_config: vLLM kv_connector_extra_config dict.
        pool_size_override: If set, use this pool size instead of the
            configured value (on a CXL backend, its region size). A TP rank that stores nothing takes one page.
        load_only: maru_node: the worker never stores and asks no credit.
    """
    from maru import MaruConfig, MaruHandler

    if _is_node(extra_config):
        return _create_node_handler(extra_config, metadata_only, load_only)
    _validate_storage_config(extra_config)
    server_url = extra_config.get("maru_server_url", "tcp://localhost:5555")
    pool_size = (
        pool_size_override
        if pool_size_override is not None
        else _parse_size(extra_config.get("maru_pool_size", 1024**3))
    )
    chunk_size = _parse_size(extra_config.get("maru_chunk_size", 4 * 1024 * 1024))
    instance_id = extra_config.get("maru_instance_id")
    eager_map = extra_config.get("maru_eager_map", True)
    if metadata_only:
        pool_size = 0
    cfg = MaruConfig(
        server_url=server_url,
        pool_size=pool_size,
        chunk_size_bytes=chunk_size,
        instance_id=instance_id,
        auto_connect=False,
        eager_map=eager_map,
        storage_backend=extra_config.get("maru_storage_backend", "cxl"),
        metadata_only=metadata_only,
        auto_expand=bool(extra_config.get("maru_auto_expand", True)),
        read_hints=metadata_only and bool(extra_config.get("maru_read_hints", False)),
        # (only loads the scheduler hinted: those are asynchronous)
        read_promotes=not metadata_only
        and bool(extra_config.get("maru_read_hints", False))
        and bool(_get_knob(extra_config, "maru_async_load")),
    )
    handler = MaruHandler(cfg)
    if not handler.connect():
        logger.error("Failed to connect to MaruServer at %s", server_url)
        return None
    logger.info("Connected to MaruServer at %s (pool=%d)", server_url, pool_size)
    return handler


def _create_node_handler(
    extra_config: dict[str, Any], metadata_only: bool, load_only: bool
):
    """A MaruHandler on the node's StorageService: a probe for the scheduler,
    a worker client (pool, credit, pins) for a worker.

    It connects in the background and keeps trying until closed, so no
    caller waits for the node or MaruServer; ``_wait_node_handler`` waits.
    """
    from maru import MaruConfig, MaruHandler

    _validate_node_config(extra_config)
    cfg = MaruConfig(
        maru_node=extra_config["maru_node"],
        chunk_size_bytes=int(extra_config.get("_maru_object_bytes", 4 * 1024 * 1024)),
        auto_connect=False,
        metadata_only=metadata_only,
        load_only=load_only,
        engine_id=extra_config["maru_engine_id"],
        cache_namespace=extra_config["maru_cache_namespace"],
        storage_schema=extra_config.get("_maru_storage_schema", "opaque-bytes-v1"),
        dp_index=int(extra_config.get("_maru_dp_index", 0)),
        tp_rank=int(extra_config.get("_maru_tp_rank", 0)),
        step_objects=0
        if metadata_only
        else int(extra_config.get("_maru_step_objects", 0)),
        credit_wait_s=float(extra_config.get("maru_credit_wait_ms", 0)) / 1000,
        lookup_timeout_ms=int(extra_config.get("maru_lookup_timeout_ms", 100)),
        instance_id=extra_config.get("_maru_vllm_instance") or None,
        rdma_load_reserve=_NODE_ASYNC_LOAD_RESERVE
        if not metadata_only
        and any(_get_knob(extra_config, knob) for knob in _TRANSFER_KNOBS)
        else 0,
        read_hints=metadata_only and bool(extra_config.get("maru_read_hints", False)),
        read_promotes=not metadata_only
        and bool(extra_config.get("maru_read_hints", False))
        and bool(_get_knob(extra_config, "maru_async_load")),
        read_batch_hints=not metadata_only
        and bool(extra_config.get("maru_read_batch_hints", False)),
    )
    handler = MaruHandler(cfg)
    handler.connect(wait=False)
    logger.info(
        "Maru: %s connecting to the StorageService at %s (dp %d, tp %d%s)",
        "scheduler probe" if metadata_only else "worker",
        cfg.maru_node,
        cfg.dp_index,
        cfg.tp_rank,
        ", loads only" if load_only else "",
    )
    return handler


# How long startup waits for MaruServer once the node is attached
_NODE_SESSION_WAIT_S = 5.0
# How long a worker's shutdown waits for MaruServer to answer its stores
_NODE_STORE_DRAIN_S = 5.0
# Write-behind on maru_node: how long a batch's chunks the engine thread found
# no credit for wait for some, and how many bytes of such chunks the worker
# keeps on the device in all meanwhile
_STORE_CREDIT_WAIT_S = 1.0
_CREDIT_WAIT_MAX_BYTES = 256 << 20


def _wait_node_handler(
    handler: Any,
    role: str,
    attach_timeout_s: float | None = None,
    *,
    extra_config: dict[str, Any] | None = None,
) -> bool:
    """Wait at startup for a node handler: its ATTACH up to
    ``attach_timeout_s`` (default the node connect timeout), then its
    MaruServer session briefly. A handler not connected by then keeps
    connecting in the background.

    Raises:
        ValueError: If the cache configuration is refused.
    """
    from maru_handler.client import AttachRefusedError

    try:
        ready = _node_handler_ready(
            handler, extra_config or {}, attach_timeout_s, _NODE_SESSION_WAIT_S
        )
    except AttachRefusedError as e:
        raise ValueError(f"Maru refused this {role}: {e}") from e
    if not ready:
        logger.warning(
            "Maru: the %s is not connected to the StorageService and MaruServer "
            "yet; it serves without the cache until it is",
            role,
        )
    return ready


def _node_handler_ready(
    handler: Any,
    extra_config: dict[str, Any],
    attach_timeout_s: float | None = 0,
    session_timeout_s: float = 0,
) -> bool:
    if not handler.wait_attached(attach_timeout_s):
        return False
    ready = handler.wait_connected(session_timeout_s)
    if ready or session_timeout_s:
        _check_node_modes(handler, extra_config)
    return ready


def _check_node_modes(handler: Any, extra_config: dict[str, Any]) -> None:
    info = getattr(getattr(handler, "_cpu", None), "attach_info", None)
    if (
        info is not None
        and "worker_rdma_v1" not in info.capabilities
        and (
            extra_config.get("maru_read_hints")
            or extra_config.get("maru_read_hint_on_arrival")
        )
    ):
        logger.warning("Maru: read hints have no effect on this non-remote maru_node")
    if info is not None and "worker_rdma_v1" in info.capabilities:
        if _get_knob(extra_config, "maru_use_layerwise") or _get_knob(
            extra_config, "maru_overlap_load_with_compute"
        ):
            from maru_handler.client import AttachRefusedError

            raise AttachRefusedError(
                "remote nodes do not support layerwise or overlap loads"
            )


# ============================================================================
# Metadata: passed from scheduler to worker each step
# ============================================================================


@dataclass
class MaruReqMeta:
    """Metadata for a single request's KV cache operation."""

    req_id: str
    token_ids: list[int]  # Full prompt token IDs
    # vLLM block IDs of KV cache group 0, covering the request from token 0
    # in token order. For chunked-prefill store continuations the scheduler
    # accumulates each step's new blocks so slot lookup by absolute token
    # offset works.
    block_ids: list[int]
    is_store: bool  # True = save to maru, False = load from maru
    num_matched_chunks: int = 0  # For load: how many chunks to load
    # For store, and for a sync load of a model with several KV cache
    # groups (where the loaded Mamba state goes): tokens this step covers,
    # and tokens computed before it.
    num_scheduled_tokens: int = 0
    num_computed_tokens: int = 0
    # First token the request needs to store. Full-attention prefix-cache
    # hits can cover tokens that Maru does not hold, so this may precede
    # num_computed_tokens. A full Maru hit still skips its held-back block.
    # Write-behind keeps this start until the prompt's last prefill step.
    store_start_token: int = 0
    # This admission step also stores the prefix-cached chunks before its
    # compute range. Later synchronous steps store only their own range.
    # Stateful/windowed groups cannot reconstruct every historical chunk.
    store_cached_prefix: bool = False
    # Node external-token interval, excluding GPU hits and compute tail.
    # None retains compatibility with metadata constructed without explicit bounds.
    load_start_token: int = 0
    load_end_token: int | None = None
    # For load: the request waits in WAITING_FOR_REMOTE_KVS and the worker
    # loads between scheduler steps, reporting completion via get_finished().
    async_load: bool = False
    # With layerwise overlap the forward waits for each layer's KV as needed.
    # The loader normally queues those copies before the request resumes.
    layerwise_load: bool = False
    # A model with several KV cache groups: the block IDs of every group, in
    # vLLM's group order, each accumulated like block_ids (whose list is the
    # first entry). Empty for a single-group model.
    group_block_ids: tuple[list[int], ...] = ()
    trace_attempt: int = 0
    # Hash once per step and chunk length. Reuse keys across layers by slice
    # and whether the single-group CXL length suffix is present.
    _chunk_keys_memo: dict[tuple[int, str, bool], list[str]] = field(
        default_factory=dict, compare=False, repr=False
    )


@dataclass(frozen=True)
class _SlabTarget:
    """Layers whose KV for one chunk is stored as one KV_2LTD slab.

    A single-group model stores every layer under its slice's object key. With
    several KV cache groups each attention group is its own target, keyed
    ``<chunk key>_c<chunk tokens>_g<group id>`` and reading that group's
    block ids. Either way the chunk key names the slice this rank holds
    (``MaruWorkerConnector._slice_chunk_keys``).

    Attributes:
        num_layers: Layers in the slab.
        layer_bytes: One layer's KV for one chunk.
        dtype: KV element type.
        device: Device of the paged KV tensors.
        group: The group, or None for a single-group model.
        chunk_tokens: Tokens per chunk, which a group's key names.
    """

    num_layers: int
    layer_bytes: int
    dtype: torch.dtype
    device: torch.device
    group: KVGroup | None = None
    chunk_tokens: int = 0

    def key(self, chunk_key: str) -> str:
        if self.group is None:
            return chunk_key
        return self.group.object_key(chunk_key, self.chunk_tokens)

    def block_ids(self, req_meta: MaruReqMeta) -> list[int]:
        """Block ids to read this step's completed chunks from.

        vLLM frees a sliding-window group's blocks behind the window when a
        step begins, and their ids may already belong to another request.
        Those positions read the null block (id 0) instead; no hit needs
        them, because a hit's window always lies after them.
        """
        if self.group is None:
            return req_meta.block_ids
        ids = req_meta.group_block_ids[self.group.group_id]
        if self.group.kind != GROUP_SLIDING_WINDOW:
            return ids
        assert self.group.sliding_window is not None
        skipped = req_meta.num_computed_tokens - self.group.sliding_window + 1
        freed = min(max(0, skipped) // self.group.block_size, len(ids))
        return [0] * freed + ids[freed:]


def _step_chunk_bound(step_tokens: int, step_seqs: int, chunk_tokens: int) -> int:
    """Most chunks one engine step completes (``_step_chunks``): a request
    scheduled t tokens completes at most ceil(t / C) of them, so n requests
    sharing B tokens complete at most floor((B + n (C - 1)) / C), where n is
    at most max_num_seqs and B. 0 when B is unknown."""
    if step_tokens <= 0 or chunk_tokens <= 0:
        return 0
    n = min(step_seqs, step_tokens) if step_seqs > 0 else step_tokens
    return (step_tokens + n * (chunk_tokens - 1)) // chunk_tokens


def _step_chunks(req_meta: MaruReqMeta, chunk_tokens: int, num_chunks: int) -> range:
    """Chunks of the prompt that ``req_meta``'s step completes and stores.

    Absolute chunk indices ``[computed // C, (computed + scheduled) // C)``,
    so consecutive steps stay contiguous when step boundaries are not chunk
    aligned: a chunk straddling a boundary belongs to the step finishing it.
    None starts before ``store_start_token``: the chunks a request's lookup
    found, including the last one of a fully cached prompt, part of which
    vLLM computes again, are in Maru already.
    """
    if req_meta.num_scheduled_tokens <= 0:
        return range(num_chunks)
    end = req_meta.num_computed_tokens + req_meta.num_scheduled_tokens
    start = req_meta.store_start_token
    if not req_meta.store_cached_prefix:
        start = max(req_meta.num_computed_tokens, start)
    return range(start // chunk_tokens, min(end // chunk_tokens, num_chunks))


def _kernel_refused_by(backend: str, layout: KVLayout | None) -> bool:
    """Whether attention backend ``backend`` keeps its pages off the kernels.

    The same refusals ``_packed_load_kernel_ctx`` makes by metadata type. An
    MLA latent has no K/V planes. Triton's rank-5 page of vLLM < 0.29 may pad
    each head with an inline scale; its 0.29+ logical page is the Flash page,
    ``[K|V]`` per head, which ``kv_packed`` (exactly two heads wide) confirms.
    """
    if "MLA" in backend:
        return True
    return "TRITON" in backend and not (layout is not None and layout.kv_packed)


def _is_dense(t: torch.Tensor) -> bool:
    """Whether ``t`` covers its memory span with no gaps, in any axis order.

    The placement kernels address a paged tensor from its base pointer and
    shape alone, so padding between blocks would be read as KV.
    """
    span = 1 + sum((n - 1) * st for n, st in zip(t.shape, t.stride(), strict=True))
    return span == t.numel()


# Layouts whose missing kernel format was already logged, once per process.
_kv_format_warned: set[str] = set()


def _logical_page_format(
    format_type: Any, pages: list[torch.Tensor], layout: KVLayout
) -> Any | None:
    """The kernel format of vLLM 0.29+ logical pages, or None.

    The pages' physical order shows only in their strides, so the format is
    the strides themselves, which the kernel shares across every layer of
    the pointer table. Refused when the layers do not share them, when K|V
    content is not the innermost run, or when a page's base is not 16-byte
    aligned (the kernel may move 16 bytes per access).

    Args:
        format_type: ``maru_kv_ops.LogicalPageFormat``, or None when the
            extension was built before it existed.
        pages: The layers' logical pages ``[B, H, N, K|V]``, in table order.
        layout: Their resolved layout; ``kv_packed`` must be set.
    """
    if format_type is None or not pages:
        return None
    strides = {tuple(page.stride()) for page in pages}
    if len(strides) != 1 or any(tuple(page.shape) != layout.shape for page in pages):
        return None
    (stride,) = strides
    if layout.kv_axis is None or stride[layout.kv_axis] != 1:
        return None
    if any(page.data_ptr() % 16 for page in pages):
        return None
    head_axis = ({0, 1, 2} - {layout.block_axis, layout.token_axis}).pop()
    return format_type(
        block_stride=stride[layout.block_axis],
        head_stride=stride[head_axis],
        token_stride=stride[layout.token_axis],
        num_heads=layout.num_heads,
    )


def _validate_async_loading(enabled: bool) -> None:
    """Require vLLM's receive-side block retention for cancelled loads."""
    if not enabled:
        return
    import vllm

    version = getattr(vllm, "__version__", "unknown")
    if not _vllm_version_at_least("0.16.0"):
        raise ValueError(
            f"maru_async_load requires vLLM >= 0.16.0 (found {version}); "
            "upgrade vLLM or disable maru_async_load / "
            "maru_enable_deferred_loading to keep cancelled KV loads safe."
        )


@dataclass
class MaruConnectorMetadata(KVConnectorMetadata):
    """Metadata communicated from scheduler to worker each step."""

    requests: list[MaruReqMeta] = field(default_factory=list)
    # A write-behind store may still be reading blocks that the scheduler
    # preempted after the previous step. The worker drains its store stream
    # before the next forward can reuse those block IDs.
    preempted_req_ids: set[str] = field(default_factory=set)
    # Requests that finished or were aborted between the previous and the
    # current step. A request aborted during its async load keeps its blocks only until
    # the connector reports its load complete, so the worker must drain the
    # copies it queued for that request before that report goes out.
    finished_req_ids: set[str] = field(default_factory=set)
    # Cancelled while the scheduler still awaited a receive completion. vLLM
    # releases these through finished_recving, never finished_sending.
    recv_only_finished_req_ids: set[str] = field(default_factory=set)
    # Async loads whose metadata RPC completed between steps. The resumed
    # forward consumes their CXL views layer-by-layer, so layer k+1 H2D can
    # overlap layer k compute regardless of the storage format.
    layerwise_load_req_ids: set[str] = field(default_factory=set)
    trace_step: int = 0
    trace_attempts: dict[str, int] = field(default_factory=dict)
    # cxl: the key suffix the scheduler looks chunks up under, its namespace
    # and DSpark layout. Workers store and load under it, not under their
    # own: a model can change its settings where a worker loads it, which the
    # scheduler does not see where the worker runs in another process (TP,
    # DP, the mp and ray executors). None on the node backend.
    layout_suffix: str | None = None


@dataclass
class MaruHandshakeMetadata(KVConnectorHandshakeMetadata):
    """What a worker tells the scheduler once its KV caches are registered.

    Attributes:
        cache_namespace: The worker's storage namespace. For a single group
            it includes any extra format details from the registered tensors.
        group_formats: Node object suffixes in KV group order.
        async_load, async_store: The transfer modes the worker runs with;
            None from a worker that does not say. On maru_node each process
            asks the node for its defaults, so the scheduler checks that the
            workers decided as it did.
    """

    cache_namespace: str
    async_load: bool | None = None
    async_store: bool | None = None
    group_formats: tuple[str, ...] = ()


# ============================================================================
# Main Connector
# ============================================================================


def _vllm_supports_hybrid(version: str) -> bool:
    """Whether Maru can declare SupportsHMA on this vLLM, logging when not.

    vLLM hands a connector several KV cache groups only when it declares
    SupportsHMA. Before 0.30, vLLM cannot recompute a failed load of such a
    model (its invalid-block handling assumes one group and raises). The
    base version is compared so that 0.30.0 pre-releases count: the fix
    (vllm-project/vllm#50388) is in 0.30.0rc1, and vLLM's main builds carry
    the next patch release (0.29.1rc1.devN), never 0.30.0.
    """
    from packaging.version import InvalidVersion, Version

    try:
        if Version(Version(version).base_version) >= Version("0.30.0"):
            return True
        reason = f"vLLM {version} is older than 0.30.0"
    except InvalidVersion:
        reason = f"Maru cannot read the vLLM version {version!r}"
    logger.warning(
        "%s, so MaruKVConnector does not declare SupportsHMA. vLLM then turns "
        "its hybrid KV cache manager off: a sliding-window model runs as one "
        "KV cache group, and a model that mixes Mamba and attention layers "
        "fails at startup.",
        reason,
    )
    return False


def _installed_vllm_version() -> str:
    import vllm

    return str(getattr(vllm, "__version__", "unknown"))


# Older vLLM turns its hybrid KV cache manager off for a connector without it.
_HYBRID_SUPPORT: tuple[type, ...] = (
    (SupportsHMA,) if _vllm_supports_hybrid(_installed_vllm_version()) else ()
)


class MaruKVConnector(KVConnectorBase_V1, *_HYBRID_SUPPORT):
    """vLLM KV Connector that uses Maru CXL shared memory for KV cache sharing.

    Supports same-node KV cache sharing between multiple vLLM instances
    through CXL shared memory. Data path is zero-copy on the CXL side;
    the only copies are GPU <-> CPU (unavoidable with current hardware).

    KV cache is stored in chunk granularity (default 256 tokens per chunk).
    Partial prefix reuse is supported: if the first N chunks of a prompt
    are cached, only the remaining tokens need to be computed.

    A model with several KV cache groups (sliding window, or Mamba/Gated
    DeltaNet with attention) stores one object per (chunk, group); see
    ``maru_vllm.kv_groups`` for what it supports. With a Mamba group the
    chunk is one block. This needs vLLM 0.30 or newer; see
    ``_HYBRID_SUPPORT``.

    Configuration via kv_connector_extra_config.

    Deployment wiring:
        maru_node: str          - Socket of the node's StorageService. Set, the
            node owns the pool and MaruServer the directory: the storage
            keys below (pool sizes, page size, MaruServer address, instance
            id) go in the node config and are refused here
        maru_server_url: str    - MaruServer address (default: tcp://localhost:5555)
        maru_pool_size: str|int - CXL pool size (default: 1G, supports '4G', '500M')
        maru_instance_id: str   - Unique instance ID (default: auto-generated)
        maru_chunk_size: str|int - Maru page size for CXL pages (default: 4M)
        maru_eager_map: bool    - Pre-map shared regions on connect (default: true)
        maru_kv_chunk_tokens: int - Tokens per KV chunk (default: 256)

    Performance axes — the knobs a deployer actually chooses between:
        maru_async_load: bool - Load matched KV between scheduler steps.
            The request waits in WAITING_FOR_REMOTE_KVS. With chunkwise KV
            on one CUDA device per worker, a background thread retrieves the
            KV and queues its copies.
            On vLLM < 0.23, or with speculative lookahead, Maru budgets each
            waiting request's prompt and lookahead before admitting another
            load. On vLLM 0.23+ without lookahead, admission uses vLLM's own
            reservation without an additional Maru block budget.
            (enabled by default on remote nodes, with async scheduling on node
            stores, with TP > 1 or with multiple KV groups)
        maru_async_store: bool - Allow stores to finish after the forward pass
            (enabled by default on remote nodes with staged store support).
            Finished requests retain their GPU blocks until get_finished()
            reports the store complete.
            On maru_node, chunks waiting for a staging slot or local credit
            can hold up to 256 MiB of device slabs outside vLLM's memory
            profile. Each credit job waits for at most 1 second. Queued jobs
            can retain slabs for longer.
        maru_credit_wait_ms: float - Engine-thread allocation wait budget
            per step on maru_node, including write-behind preparation.
            A positive value can delay the forward's save hooks (default: 0).
        maru_overlap_load_with_compute: bool - With maru_async_load, queue a
            request's per-layer transfers while it waits for KV and release
            it once its first layer has landed, so the remaining layers
            arrive during its own attention. Works under either storage
            format: chunkwise slabs are sliced per layer, layerwise objects
            are gathered per layer. The transfers share one stream, which keeps
            each at full bandwidth and makes a later request's first layer
            land only after the earlier one has finished. Applies at any
            concurrency. Requires maru_async_load=true
            (default: false; was maru_enable_layerwise_overlap)
        maru_overlap_release_after_layers: int - Layers that must land
            before get_finished_loading() reports the load done and vLLM
            schedules the prefill. The rest are waited for on the model
            stream, which runs the whole batched step, so reporting early
            charges one request's load time to the whole batch, while
            waiting longer costs its first token nothing while the hold
            stays inside the scheduler's re-admission delay. Where it
            should sit turns on a layer's copy time against a layer of
            compute: sweep it per deployment. Requires
            maru_overlap_load_with_compute=true; warns if raised without it
            (default: 1)

    Storage format — how a request's KV is grouped into CXL objects:
        maru_use_layerwise: bool - False (default) is chunkwise: one CXL
            object per chunk holding every layer, keyed by the chunk key,
            registered only once all layers are written (the key is its own
            completion marker). True is layerwise: one object per
            (chunk, layer), keyed <chunk>_L<idx>, with a separate _DONE
            marker. Chunkwise resolves one key per chunk instead of
            chunks x layers, so layerwise multiplies both the key count and
            the retrieve metadata RPC volume by the model's layer count —
            which is why chunkwise is the default. Chunkwise transfers use
            the multi_layer_kv_transfer kernel directly on the pinned
            CXL slab (no staging) when available — load scatters a whole slab
            into the paged cache per chunk, store gathers one D2H per chunk —
            falling back to per-layer copies otherwise. A slab whose region
            failed CUDA registration, and on maru_node a slab loaded off the
            engine thread, is staged through one chunk of GPU memory and
            still placed by the kernel. See design note P6. A model
            with several KV cache groups takes layerwise only when every
            group it stores is an MLA group (DeepSeek-V4.1): each layer of a
            (chunk, group) object is keyed <object key>_L<position in the
            group>, it is stored after the forward and loaded before it, and
            its _DONE marker follows its layers.

    Diagnostics and fallback guards — leave these alone in normal operation:

        maru_load_copy_ahead: int - Chunk slabs that a load without a
            placement kernel (vLLM 0.29+ packed layouts) copies to the GPU
            ahead of its per-layer injects, on a side stream, so that the
            copies overlap the injects. Each thread and stream that loads
            keeps that many slabs of GPU memory for the life of the worker,
            allocated on its first load, after vLLM has sized its KV cache,
            so gpu_memory_utilization does not account for them. Pinned
            slabs only. 0 copies each slab in line (default: 2)
        maru_load_admission_window: int - With maru_async_load, cap how many
            requests' packed loads may be enqueued on the async-load stream but
            not yet complete. The loader thread blocks before each GPU
            enqueue until fewer than this many loads are outstanding,
            bounding same-CUDA-context interference with model steps.
            Default: 0 (submit all loads immediately). Set a positive value
            to enable the cap as a fallback safety guard.
        maru_load_read_depth: int - Maximum chunk READ batches in flight
            per node loader across async loads (minimum: 1, default: 2).
        maru_log_timing: bool - Emit per-request timing diagnostics to stderr:
            per-stage CPU times and a request timeline (REQ-TRACE,
            GPU-LOAD-QOS, STEP-TRACE and STEP-GPU lines) (default: false)

    The former names listed above are still accepted and log a deprecation
    warning; see ``_RENAMED_KNOBS``.
    """

    def __init__(
        self,
        vllm_config: VllmConfig,
        role: KVConnectorRole,
        kv_cache_config: KVCacheConfig | None = None,
    ):
        super().__init__(vllm_config, role, kv_cache_config)

        self._block_size = vllm_config.cache_config.block_size
        self._kv_groups: list[KVGroup] = (
            describe_kv_groups(
                kv_cache_config,
                getattr(vllm_config.cache_config, "mamba_cache_mode", None),
            )
            if kv_cache_config is not None
            else []
        )
        if kv_cache_config is None and _HYBRID_SUPPORT:
            # vLLM 0.30 always passes it; without it the groups are unknown.
            logger.warning(
                "MaruKVConnector declares SupportsHMA but got no kv_cache_config, "
                "so it treats the model as one KV cache group. A model with "
                "several groups would be stored under wrong keys; run it with "
                "--disable-hybrid-kv-cache-manager or pass the KV cache config."
            )
        extra = self._kv_transfer_config.kv_connector_extra_config
        node = _is_node(extra)
        _validate_storage_config(extra)
        if not node:
            extra = _cxl_engine_config(
                extra,
                vllm_config,
                kv_cache_config,
                log=role == KVConnectorRole.SCHEDULER,
            )
        tp_size, total_kv_heads = _tp_geometry(vllm_config)
        pp_size = _pp_size(vllm_config)
        if pp_size > 1:
            _check_pipeline_parallelism(vllm_config, self._kv_groups, pp_size)
        # Each pipeline stage's layers, which its keys name; none at PP=1
        total_layers, stage_layers = _pp_stage_layers(vllm_config)
        if tp_size > 1 or pp_size > 1:
            extra = _tensor_parallel_defaults(extra, tp_size, pp_size)
        # Node TP, PP and multi-group workers report the namespace and group
        # suffixes. A single-group TP=1, PP=1 worker reports only a nondefault
        # storage format. CXL workers take the scheduler's key suffix from each
        # step's metadata.
        self._namespace_handshake = node and (
            tp_size > 1 or pp_size > 1 or len(self._kv_groups) > 1
        )
        attention_by_rank = _names_attention_by_rank(
            self._kv_groups, tp_size, total_kv_heads
        )
        # The support checks first: a model they refuse gets no warning
        # about its chunk size.
        check_one_group_support(self._kv_groups)
        if len(self._kv_groups) > 1:
            extra = _several_group_defaults(extra, self._kv_groups)
            check_multi_group_support(
                self._kv_groups,
                block_size=self._block_size,
                use_layerwise=bool(extra.get("maru_use_layerwise", False)),
                speculative_method=_speculative_method(vllm_config),
                sync_loads=not _get_knob(extra, "maru_async_load"),
                # vLLM hands the scheduler a group whose layers keep different
                # specs as its first member alone.
                sees_members=role == KVConnectorRole.WORKER,
            )

        node_specs = None
        if node:
            extra = _node_engine_config(
                extra, vllm_config, kv_cache_config, groups=self._kv_groups
            )
            node_specs = tuple(
                g.kv_cache_spec for g in getattr(kv_cache_config, "kv_cache_groups", ())
            )
            if len(node_specs) > 1:
                self._kv_groups = [
                    replace(g, node_format_suffix=group_suffix(g, spec))
                    for g, spec in zip(self._kv_groups, node_specs, strict=True)
                ]
            # After the TP and group defaults, which the node must not undo
            extra = _node_transfer_defaults(
                extra,
                bool(
                    getattr(
                        getattr(vllm_config, "scheduler_config", None),
                        "async_scheduling",
                        False,
                    )
                ),
            )
            self._kv_chunk_tokens = extra["maru_kv_chunk_tokens"]
        else:
            self._kv_chunk_tokens = _effective_chunk_tokens(
                extra, self._kv_groups, self._block_size
            )

        dspark = _speculative_method(vllm_config) == DSPARK_METHOD
        # The node keeps each namespace apart itself; MaruServer of the cxl
        # backend keeps one key space, so its keys name the namespace.
        layout_suffix = (
            "" if node else _cxl_key_suffix(extra["maru_cache_namespace"])
        ) + (_dspark_layout_suffix(self._kv_groups) if dspark else "")
        self._scheduler: MaruSchedulerConnector | None
        self._worker: MaruWorkerConnector | None
        if role == KVConnectorRole.SCHEDULER:
            lookahead = _scheduler_lookahead_tokens(vllm_config)
            self._scheduler = MaruSchedulerConnector(
                block_size=self._block_size,
                kv_chunk_tokens=self._kv_chunk_tokens,
                extra_config=(
                    {**extra, "_maru_dp_index": _dp_index(vllm_config)}
                    if node
                    else extra
                ),
                enable_prefix_caching=getattr(
                    vllm_config.cache_config, "enable_prefix_caching", False
                ),
                num_gpu_blocks=_async_load_budget(
                    kv_cache_config, vllm_config, lookahead
                ),
                num_lookahead_tokens=lookahead,
                max_model_len=vllm_config.model_config.max_model_len,
                kv_groups=self._kv_groups,
                group_admission=(
                    _group_admission(kv_cache_config, vllm_config)
                    if kv_cache_config is not None and len(self._kv_groups) > 1
                    else ()
                ),
                # Every stage's slices, stage by stage: a chunk counts as
                # cached once every stage stored its layers
                shard_suffixes=[
                    layout_suffix + _in_stage(shard, stage, total_layers).suffix
                    for stage in stage_layers or [None]
                    for shard in (
                        tp_part_shards(tp_size)
                        if attention_by_rank
                        else tp_kv_shards(tp_size, total_kv_heads)
                    )
                ],
                state_suffixes=[
                    layout_suffix + _in_stage(shard, stage, total_layers).suffix
                    for stage in stage_layers or [None]
                    for shard in tp_part_shards(tp_size)
                ],
                dp_rank=_dp_index(vllm_config),
                layer_indices=_scheduler_layer_indices(self._kv_groups, vllm_config),
                # A stage keys its per-layer objects by position from its
                # first layer
                stage_layer_counts=[end - start for start, end in stage_layers],
                layout_suffix=None if node else layout_suffix,
                handshake_ranks=tp_size if self._namespace_handshake else 0,
                handshake_stages=pp_size,
            )
            # The first request's lookup finds the node handler connected
            self._scheduler.connect_node()
            self._worker = None
        elif role == KVConnectorRole.WORKER:
            self._scheduler = None
            # Read here, where vllm_config is in hand: get_current_vllm_config()
            # asserts outside a config context. get_num_kv_heads is per rank, so
            # it matches the paged tensor; MLA reports 1 either way, so skip it.
            num_kv_heads: int | None = None
            head_size: int | None = None
            try:
                model_config = vllm_config.model_config
                if model_config is not None and not model_config.use_mla:
                    num_kv_heads = model_config.get_num_kv_heads(
                        vllm_config.parallel_config
                    )
                    head_size = model_config.get_head_size()
            except Exception as e:
                logger.warning(
                    "Maru: cannot read KV geometry from vllm_config (%s: %s); "
                    "layout detection will cross-check block_size only",
                    type(e).__name__,
                    e,
                )
            kv_shard = state_shard = WHOLE_MODEL
            tp_rank = 0
            if tp_size > 1:
                tp_rank = _tp_rank()
                kv_shard = (
                    tp_part_shard(tp_rank, tp_size)
                    if attention_by_rank
                    else tp_kv_shard(tp_rank, tp_size, total_kv_heads)
                )
                if kv_shard.splits_heads and num_kv_heads not in (
                    None,
                    kv_shard.num_heads,
                ):
                    # tp_kv_shard follows the head split vLLM makes, whose
                    # per-rank count get_num_kv_heads reports. The two agree
                    # today; should a later vLLM split heads another way, this
                    # stops the engine instead of letting the keys name heads
                    # the rank does not hold. Layout detection then checks
                    # every registered cache against num_kv_heads.
                    raise ValueError(
                        f"Maru: vLLM puts {num_kv_heads} KV heads on TP rank "
                        f"{tp_rank}, but its key suffix {kv_shard.suffix!r} "
                        f"names {kv_shard.num_heads} of the model's "
                        f"{kv_shard.total_heads}"
                    )
                state_shard = tp_part_shard(tp_rank, tp_size)
                logger.info(
                    "Maru: TP rank %d of %d holds %s under key suffix %r and %s%s",
                    tp_rank,
                    tp_size,
                    f"KV heads [{kv_shard.head_start}, {kv_shard.head_end}) "
                    f"of {kv_shard.total_heads}"
                    if kv_shard.splits_heads
                    else "its attention KV, named by rank"
                    if attention_by_rank
                    else "the whole KV",
                    kv_shard.suffix,
                    "stores it"
                    if kv_shard.is_writer
                    else "only loads it: a lower rank holding the same KV stores it",
                    f"; it stores its part {state_shard.suffix!r} of each "
                    "Mamba-type state"
                    if any(g.kind == GROUP_MAMBA for g in self._kv_groups)
                    else "",
                )
            pp_rank = 0
            if pp_size > 1:
                pp_rank = _pp_rank()
                stage = stage_layers[pp_rank]
                kv_shard = _in_stage(kv_shard, stage, total_layers)
                state_shard = _in_stage(state_shard, stage, total_layers)
                logger.info(
                    "Maru: PP stage %d of %d holds layers [%d, %d) of %d under "
                    "key suffix %r",
                    pp_rank,
                    pp_size,
                    stage[0],
                    stage[1],
                    total_layers,
                    kv_shard.suffix,
                )
            if node:
                # Every rank keeps the engine id; ATTACH names its ranks and
                # what one step may store
                scheduler_config = getattr(vllm_config, "scheduler_config", None)
                extra = {
                    **extra,
                    "_maru_tp_rank": tp_rank,
                    "_maru_dp_index": _dp_index(vllm_config),
                    "_maru_step_tokens": int(
                        getattr(scheduler_config, "max_num_batched_tokens", 0) or 0
                    ),
                    "_maru_step_seqs": int(
                        getattr(scheduler_config, "max_num_seqs", 0) or 0
                    ),
                    "_maru_max_model_len": int(
                        getattr(
                            getattr(vllm_config, "model_config", None),
                            "max_model_len",
                            0,
                        )
                        or 0
                    ),
                }
            else:
                extra = _rank_scoped_extra(
                    extra, tp_rank, tp_size, _dp_index(vllm_config), pp_rank, pp_size
                )
            self._worker = MaruWorkerConnector(
                block_size=self._block_size,
                kv_chunk_tokens=self._kv_chunk_tokens,
                extra_config=extra,
                num_kv_heads=num_kv_heads,
                head_size=head_size,
                kv_groups=self._kv_groups,
                node_specs=node_specs,
                cache_config=vllm_config.cache_config,
                kv_shard=kv_shard,
                state_shard=state_shard,
                use_mla=bool(
                    getattr(
                        getattr(vllm_config, "model_config", None), "use_mla", False
                    )
                ),
                num_blocks=(
                    kv_cache_config.num_blocks if kv_cache_config is not None else None
                ),
                dp_rank=_dp_index(vllm_config),
                store_after_forward=dspark,
                layout_suffix=layout_suffix,
            )

    @property
    def requires_kv_delivery(self) -> bool:
        """Opt out of vLLM's default, which follows the producer role.

        Maru is a best-effort cache: a store lost to preemption is a later
        miss, not KV a consumer is waiting for, so preemption need not drop
        the request's in-flight output.
        """
        return False

    # ==================================
    # Scheduler-side methods
    # ==================================

    def get_num_new_matched_tokens(
        self,
        request: Request,
        num_computed_tokens: int,
    ) -> tuple[int | None, bool]:
        assert self._scheduler is not None
        return self._scheduler.get_num_new_matched_tokens(request, num_computed_tokens)

    def update_state_after_alloc(
        self,
        request: Request,
        blocks: KVCacheBlocks,
        num_external_tokens: int,
    ):
        assert self._scheduler is not None
        self._scheduler.update_state_after_alloc(request, blocks, num_external_tokens)

    def build_connector_meta(
        self,
        scheduler_output: SchedulerOutput,
    ) -> KVConnectorMetadata:
        assert self._scheduler is not None
        return self._scheduler.build_connector_meta(scheduler_output)

    # ==================================
    # Worker-side methods
    # ==================================

    def register_kv_caches(self, kv_caches: dict[str, torch.Tensor]):
        assert self._worker is not None
        # The model's layers by name, loaded by now: they tell the worker
        # which attention backend each KV cache group runs.
        compilation = getattr(self._vllm_config, "compilation_config", None)
        reported = self._worker.reports_registered_format
        self._worker.register_kv_caches(
            kv_caches, getattr(compilation, "static_forward_context", None)
        )
        if self._worker.reports_registered_format and not reported:
            from vllm.distributed.kv_transfer import (
                get_kv_transfer_group,
                has_kv_transfer_group,
            )
            from vllm.distributed.kv_transfer.kv_connector.v1.multi_connector import (
                MultiConnector,
            )

            # vLLM passes each child its own transfer config.
            if has_kv_transfer_group() and isinstance(
                get_kv_transfer_group(), MultiConnector
            ):
                logger.warning(
                    "Maru's registered KV format differs from the configured format. "
                    "Lookups miss this worker's chunks if another connector's handshake arrives first."
                )

    def bind_connector_metadata(self, connector_metadata: KVConnectorMetadata) -> None:
        """vLLM binds each step's metadata before its forward pass (0.29+ may
        start the loads after it): the step's credit is asked for here."""
        super().bind_connector_metadata(connector_metadata)
        if self._worker is not None and isinstance(
            connector_metadata, MaruConnectorMetadata
        ):
            self._worker.use_scheduler_layout(connector_metadata.layout_suffix)
            self._worker.want_step_credit(connector_metadata)

    @classmethod
    def requires_piecewise_for_cudagraph(cls, extra_config: dict[str, Any]) -> bool:
        # The layer waits must run on every replay, between graph pieces.
        return bool(_get_knob(extra_config, "maru_overlap_load_with_compute"))

    def finish_forward(self) -> None:
        # V2 calls this before logits/sampling and speculative drafting.
        assert self._worker is not None
        self._worker._raise_if_stopped()
        self._worker.wait_for_draft_layer_loads()
        self._worker.trace_forward_end()
        self._worker._raise_if_stopped()  # its timing event may have stopped it

    def start_load_kv(self, forward_context: ForwardContext, **kwargs: Any) -> None:
        assert self._worker is not None
        metadata = self._get_connector_metadata()
        assert isinstance(metadata, MaruConnectorMetadata)
        self._worker.start_load_kv(forward_context, metadata)

    def wait_for_layer_load(self, layer_name: str) -> None:
        assert self._worker is not None
        self._worker.wait_for_layer_load(layer_name)

    def save_kv_layer(
        self,
        layer_name: str,
        kv_layer: torch.Tensor,
        attn_metadata: AttentionMetadata,
        **kwargs: Any,
    ) -> None:
        assert self._worker is not None
        metadata = self._get_connector_metadata()
        assert isinstance(metadata, MaruConnectorMetadata)
        self._worker.save_kv_layer(layer_name, kv_layer, attn_metadata, metadata)

    def wait_for_save(self):
        # A single-group model's synchronous stores complete inside
        # save_kv_layer; with DSpark the layers that make no such call are
        # stored here (MaruWorkerConnector.stores_after_forward). Write-behind
        # stores intentionally outlive this forward; request/block lifetime
        # is tracked through request_finished() + get_finished(). Several
        # groups store here, after the forward has written every group's KV
        # and state.
        if self._worker is not None:
            self._worker._raise_if_stopped()
        if len(self._kv_groups) <= 1 and not (
            self._worker is not None and self._worker.stores_after_forward
        ):
            return
        assert self._worker is not None
        metadata = self._get_connector_metadata()
        assert isinstance(metadata, MaruConnectorMetadata)
        self._worker.wait_for_save(metadata)

    def handle_preemptions(self, kv_connector_metadata: KVConnectorMetadata) -> None:
        """Protect blocks preempted while a write-behind D2H is in flight."""
        assert self._worker is not None
        assert isinstance(kv_connector_metadata, MaruConnectorMetadata)
        self._worker.handle_preemptions(kv_connector_metadata)

    def get_finished(
        self, finished_req_ids: set[str]
    ) -> tuple[set[str] | None, set[str] | None]:
        """Report requests whose async (between-step) KV loads completed.

        Args:
            finished_req_ids: requests that finished generating. In
                write-behind mode their blocks remain owned by the connector
                until every queued store that reads them is complete.

        Returns:
            ``(finished_sending, finished_recving)`` per the connector
            contract.
        """
        assert self._worker is not None
        self._worker.trace_forward_end()
        finished = (
            self._worker.get_finished_saving(finished_req_ids),
            self._worker.get_finished_loading(),
        )
        self._worker.confirm_skipped_stores()
        return finished

    def update_connector_output(self, connector_output: KVConnectorOutput) -> None:
        assert self._scheduler is not None
        self._scheduler.update_connector_output(connector_output)

    def request_finished(
        self,
        request: Request,
        block_ids: list[int],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Keep finished-request blocks alive while write-behind reads them."""
        assert self._scheduler is not None
        return self._scheduler.request_finished(request, block_ids)

    def request_finished_all_groups(
        self,
        request: Request,
        block_ids: tuple[list[int], ...],
    ) -> tuple[bool, dict[str, Any] | None]:
        """``request_finished`` for every KV cache group (vLLM's SupportsHMA).

        The answer is per request: vLLM keeps or frees the blocks of all
        groups together.
        """
        return self.request_finished(request, block_ids[0] if block_ids else [])

    def get_transfer_results(self, finished_req_ids: set[str]) -> Any:
        """``get_finished``, with the async loads that failed (vLLM 0.30+).

        A failed async load of a model with several KV cache groups is
        reported here, per request (``failed_recving``), not by its blocks.
        """
        results = super().get_transfer_results(finished_req_ids)
        assert self._worker is not None
        failed = self._worker.take_failed_recv_req_ids(results.finished_recving)
        if failed:
            results.failed_recving |= failed
        return results

    def get_block_ids_with_load_errors(self) -> set[int]:
        """Return block ids whose load failed (vLLM recomputes them)."""
        assert self._worker is not None
        return self._worker.take_failed_load_blocks()

    def get_handshake_metadata(self) -> KVConnectorHandshakeMetadata | None:
        """Report the worker's node format and transfer modes after registration."""
        if self._worker is None or not (
            self._namespace_handshake or self._worker.reports_registered_format
        ):
            return None
        return self._worker.handshake_metadata()

    def set_xfer_handshake_metadata(
        self, metadata: dict[int, KVConnectorHandshakeMetadata]
    ) -> None:
        """Apply the workers' node namespace, group suffixes and transfer checks."""
        if self._scheduler is not None and self._scheduler._node_mode:
            self._scheduler.take_worker_namespace(metadata)

    def set_xfer_handshake_metadata_pp_aware(
        self, metadata: dict[tuple[int, int], KVConnectorHandshakeMetadata]
    ) -> None:
        """As ``set_xfer_handshake_metadata``, for every pipeline stage's
        workers (vLLM 0.32+ keys them by ``(pp_rank, tp_rank)``): every stage
        stores in the namespace the scheduler looks chunks up in."""
        if self._scheduler is not None and self._scheduler._node_mode:
            self._scheduler.take_worker_namespace(metadata)

    def shutdown(self):
        if self._worker is not None:
            self._worker.shutdown()
        if self._scheduler is not None:
            self._scheduler.shutdown()


# ============================================================================
# Scheduler-side implementation
# ============================================================================


_ARRIVAL_HINTER: Any = None
# Requests the scheduler keeps hint state for; past it the oldest is ended
# (vLLM normally finishes every request, which ends its state sooner).
_MAX_HINTED_REQUESTS = 65536


def _install_arrival_hint(connector: Any) -> None:
    """Have vLLM's engine hand each request to ``connector`` when it arrives.

    EngineCore turns a received request into a Request on its input thread
    (``preprocess_add_request``), but its scheduler looks the request up only
    once the running engine step ends: under load, tens of milliseconds
    later. The wrapper passes the new Request to
    ``connector.request_arrived`` right away, so storage can prepare the
    bytes the request will load while it waits. Installed once per process;
    an engine without a Maru scheduler connector uses the latest one.

    ``preprocess_add_request`` is vLLM's internal method, not an interface:
    the wrapper is installed only if it takes ``(self, request)``, and it
    passes on only a result whose first item is a request with an id.
    Otherwise hints on arrival are off (with a warning) and the scheduler
    still hints when it first finds the load.
    """
    global _ARRIVAL_HINTER
    _ARRIVAL_HINTER = connector
    try:
        from vllm.v1.engine import core as engine_core
    except Exception:
        logger.warning("Maru: no vLLM engine core here; read hints on arrival are off")
        return
    cls = engine_core.EngineCore
    original = getattr(cls, "preprocess_add_request", None)
    if original is None:
        logger.warning(
            "Maru: this vLLM has no EngineCore.preprocess_add_request; "
            "read hints on arrival are off"
        )
        return
    if getattr(original, "_maru_arrival_hint", False):
        return
    try:
        params = list(inspect.signature(original).parameters)
    except (TypeError, ValueError):
        params = []
    if len(params) != 2:
        logger.warning(
            "Maru: EngineCore.preprocess_add_request of this vLLM takes %s, not "
            "(self, request); read hints on arrival are off",
            params,
        )
        return

    @functools.wraps(original)
    def preprocess_add_request(self: Any, request: Any) -> Any:
        result = original(self, request)
        scheduler = getattr(getattr(self, "scheduler", None), "connector", None)
        target = getattr(scheduler, "_scheduler", None)
        if not hasattr(target, "request_arrived"):
            target = _ARRIVAL_HINTER
        arrived = result[0] if isinstance(result, tuple) and result else None
        if target is not None and isinstance(getattr(arrived, "request_id", None), str):
            try:
                target.request_arrived(arrived)
            except Exception:
                logger.debug("Maru: arrival hint not queued", exc_info=True)
        return result

    preprocess_add_request._maru_arrival_hint = True  # type: ignore[attr-defined]
    cls.preprocess_add_request = preprocess_add_request


@dataclass
class _LoadingPrefix:
    chunks: list[str]
    blocks: list[int]


@dataclass
class _PrefixWait:
    chunk_index: int
    key: str


class MaruSchedulerConnector:
    """Scheduler-side: checks chunk-by-chunk which prefix is cached in Maru."""

    _node_mode = False
    _layout_suffix: str | None = None
    _shard_suffixes: tuple[str, ...] = ("",)
    _state_suffixes: tuple[str, ...] = ("",)

    def __init__(
        self,
        block_size: int,
        kv_chunk_tokens: int,
        extra_config: dict[str, Any],
        num_gpu_blocks: int | None = None,
        num_lookahead_tokens: int = 0,
        max_model_len: int | None = None,
        kv_groups: list[KVGroup] | None = None,
        shard_suffixes: Sequence[str] = ("",),
        state_suffixes: Sequence[str] = ("",),
        group_admission: Sequence[GroupAdmission] = (),
        dp_rank: int = 0,
        layer_indices: Sequence[int] = (),
        layout_suffix: str | None = None,
        handshake_ranks: int = 0,
        enable_prefix_caching: bool = False,
        stage_layer_counts: Sequence[int] = (),
        handshake_stages: int = 1,
    ):
        self._block_size = block_size
        self._dp_rank = dp_rank
        # cxl: the key suffix every step's metadata hands the workers, which
        # store and load under it (MaruConnectorMetadata.layout_suffix)
        self._layout_suffix = layout_suffix
        # The model's layer indices, which name a chunk's per-layer objects in
        # layerwise format with one KV cache group (_chunk_layer_key): its
        # read hints name those objects. Empty when unknown.
        self._layer_indices = tuple(layer_indices)
        self._handshake_ranks = handshake_ranks
        self._handshake_stages = handshake_stages
        self._kv_chunk_tokens = kv_chunk_tokens
        self._extra_config = extra_config
        self._kv_groups = list(kv_groups or ())
        self._multi_group = len(self._kv_groups) > 1
        # vLLM recomputes this many tokens before a prefix hit to rebuild a
        # bounded-replay sliding window (DeepSeek-V4.1); 0 for most models.
        self._replay_tokens = max((g.replay_tokens for g in self._kv_groups), default=0)
        _validate_storage_config(extra_config)
        # maru_node: PROBE hints last one scheduling pass; loads fill only
        # the externally allocated tokens.
        self._node_mode = _is_node(extra_config)
        self._num_gpu_blocks = num_gpu_blocks
        self._num_lookahead_tokens = num_lookahead_tokens
        self._max_model_len = max_model_len
        # With several KV cache groups, the blocks one request takes in each
        # (_resume_blocks); empty for one group.
        self._group_admission = tuple(group_admission)
        self._bypass_requests: set[str] = set()
        # Key suffix of every distinct KV slice the engine's workers hold
        # (one "" at TP=1). Each worker stores only its own slice, so a chunk
        # counts as cached only once all of them are stored.
        self._shard_suffixes = tuple(shard_suffixes)
        if not self._shard_suffixes:
            raise ValueError("shard_suffixes must name at least one KV slice")
        # With several KV cache groups, attention groups use those and Mamba
        # groups the suffix of every rank's part of the state ("" at TP=1).
        self._state_suffixes = tuple(state_suffixes)
        if not self._state_suffixes:
            raise ValueError("state_suffixes must name at least one part")
        # Under pipeline parallelism, the positions a slice's stage keys its
        # per-layer objects by, one tuple per slice; the suffixes list the
        # stages in order, each with the same slices. None at PP=1, where
        # every slice holds _layer_indices.
        self._suffix_layers: tuple[tuple[int, ...], ...] | None = None
        if stage_layer_counts:
            per_stage, rest = divmod(len(self._shard_suffixes), len(stage_layer_counts))
            if rest:
                raise ValueError(
                    "shard_suffixes must list the same slices for every stage"
                )
            self._suffix_layers = tuple(
                tuple(range(count))
                for count in stage_layer_counts
                for _ in range(per_stage)
            )

        # Lazy-init MaruHandler for exists checks
        self._handler = None
        # maru_node: the handler, created once, until it is connected; and
        # whether the node refused it
        self._node_handler: Any = None
        self._node_refused = False
        # Read hints (MaruHandler.hint_read): storage hears which keys a
        # request will load once the scheduler finds them, or as soon as the
        # request arrives with maru_read_hint_on_arrival. One hint per load,
        # ended when the load completes, is skipped or is cancelled. It runs
        # only for storage that sends hints (_read_hints_on). A hint names
        # the objects the workers load (_hint_object_keys). The storage calls
        # run on one hint thread, in order, so a hint's end never passes it
        # and the scheduler never waits to build an object key list.
        # Both are bounded by _MAX_HINTED_REQUESTS (oldest first out).
        self._hinted: OrderedDict[str, None] = OrderedDict()
        self._arrived: OrderedDict[str, None] = OrderedDict()
        # Hinted ranges confirmed by a lookup and still awaiting allocation.
        self._lookup_hints: dict[str, frozenset[str]] = {}
        # Chunk keys an arrival hint computed, for the request's lookup
        self._arrival_keys: dict[str, list[str]] = {}
        self._hint_lock = threading.Lock()
        self._handler_lock = threading.Lock()
        self._hint_pool: ThreadPoolExecutor | None = None
        # Set by shutdown(): no arrival hint and no new handler after it
        self._shut_down = False
        self._hints_handler: Any = None
        self._hints_enabled = False

        # Requests that need KV loaded from maru
        self._requests_need_load: dict[str, tuple[Request, int]] = {}
        # req_id -> (request, num_matched_chunks)

        # Returned as load_kv_async by get_num_new_matched_tokens. When true,
        # vLLM holds the request in WAITING_FOR_REMOTE_KVS until we report it ready.
        self._async_loading = bool(_get_knob(extra_config, "maru_async_load"))
        _validate_async_loading(self._async_loading)
        self._dedupe_loads = (
            self._node_mode
            and self._async_loading
            and enable_prefix_caching
            and bool(self._kv_groups)
            and all(
                g.kind in (GROUP_FULL, GROUP_MLA) and g.sliding_window is None
                for g in self._kv_groups
            )
        )
        self._loading_chunks: dict[str, _LoadingPrefix] = {}
        self._loading_chunk_counts: Counter[str] = Counter()
        # One overlapping chunk per waiter.
        self._prefix_waits: dict[str, _PrefixWait] = {}
        if bool(extra_config.get("maru_read_hints", False)) and not (
            self._async_loading
        ):
            logger.warning(
                "Maru: maru_read_hints requires maru_async_load=true; no read "
                "hints are sent"
            )
        if bool(extra_config.get("maru_read_hint_on_arrival", False)):
            if self._async_loading:
                _install_arrival_hint(self)
            else:
                logger.warning(
                    "Maru: maru_read_hint_on_arrival requires "
                    "maru_async_load=true; disabling it"
                )
        self._write_behind = bool(_get_knob(extra_config, "maru_async_store"))
        self._use_layerwise = bool(extra_config.get("maru_use_layerwise", False))
        overlap_requested = bool(
            _get_knob(extra_config, "maru_overlap_load_with_compute")
        )
        self._layerwise_overlap = bool(overlap_requested and self._async_loading)
        if overlap_requested and not self._async_loading:
            logger.warning(
                "Maru layerwise overlap requires maru_async_load=true; disabling it"
            )
        if self._layerwise_overlap and self._multi_group:
            # Mamba layers have no load hook to wait on, so their state must be
            # whole before the forward; per-layer overlap of the attention
            # groups alone is not implemented.
            logger.warning(
                "maru_overlap_load_with_compute is not supported with several KV "
                "cache groups; each request's load completes before it resumes"
            )
            self._layerwise_overlap = False
        # Allocated async loads, emitted by the next scheduling step.
        self._pending_async_loads: dict[
            str, tuple[Request, int, tuple[list[int], ...]]
        ] = {}
        # Requests admitted with an async load that are still live in the scheduler.
        self._active_async_load_req_ids: set[str] = set()
        # Track scheduler-observed completion, not worker event readiness:
        # an abort can race with a receive report travelling from the worker.
        self._awaiting_async_load_recv: set[str] = set()
        self._recv_only_finished_req_ids: set[str] = set()
        # vLLM calls update_state_after_alloc again when the request can
        # resume. The next step then picks up its per-layer copy events or
        # issues the copies from the retained CXL views.
        self._async_layerwise_waiting: set[str] = set()
        self._async_layerwise_ready: set[str] = set()
        # Track the full prompt and lookahead until the request resumes. While
        # waiting for KV it holds only its prefix blocks. If the waiting requests
        # fill the cache, none can resume and free blocks for the others.
        self._resume_blocks_by_req: dict[str, int] = {}
        # Requests told to wait for room, oldest first, with the blocks they
        # need. Their room is kept ahead of later requests so a long prompt
        # is not passed over indefinitely. A request leaves once vLLM gives it
        # blocks, once it has nothing to load, or once it finishes.
        self._admission_waiters: dict[str, int] = {}

        # Cached match results from get_num_new_matched_tokens,
        # consumed by update_state_after_alloc to avoid redundant RPC.
        self._last_match_result: dict[str, int] = {}
        # Per request, from its last lookup: the leading chunks Maru reported,
        # and the tokens the request counts as computed once that lookup's
        # load (if any) is in. Its first store never starts inside them.
        self._maru_hits: dict[str, tuple[int, int]] = {}
        self._request_hashes: dict[str, tuple[tuple[int, ...], list[str]]] = {}
        self._pass_hashes: dict[tuple[int, ...], list[str]] = {}
        # GPU prefix matches defer residency checks to store bookkeeping.
        self._store_lookups: dict[str, int] = {}
        self._probe_results: dict[tuple, set[str]] = {}
        self._load_starts: dict[str, int] = {}
        self._load_ranges: dict[str, tuple[int, int]] = {}

        # Requests that need continued store across chunked prefill steps.
        # req_id -> (full prompt token_ids, block ids per KV cache group,
        # each accumulated from the first step in token order, and the
        # request's store_start_token). The full block list lets the worker
        # map any absolute token offset to its GPU slot — per-step new blocks
        # alone cannot, because step boundaries are not chunk-aligned. A
        # preempted request keeps its entry with no blocks: it stores on with
        # the blocks it gets when it resumes.
        self._requests_need_store: dict[
            str, tuple[list[int], tuple[list[int], ...] | None, int]
        ] = {}

        # Local cache of keys known to exist (avoid repeated RPC).
        # TODO: add max size / eviction when long-running deployments
        # accumulate enough keys to matter.
        self._known_keys: set[str] = set()

        # Requests given a load that vLLM has not asked about since, with
        # request.num_preemptions at that load. vLLM asks about such a
        # request again only after the load failed or the request was
        # preempted; num_preemptions tells the two apart.
        self._load_preemptions: dict[str, int] = {}
        # Requests whose load failed. Under kv_load_failure_policy="recompute"
        # vLLM asks about such a request again; it computes without Maru, as
        # a load that fails while its objects exist (a mapping error, say)
        # would fail again.
        self._failed_load_req_ids: set[str] = set()

        # Backoff timer to avoid reconnect storms when server is down.
        self._handler_retry_after: float = 0.0

        # Opt-in per-request phase timing (diagnostics only).
        self._timing = bool(extra_config.get("maru_log_timing", False))
        # maru_log_timing request trace: loads not yet seen in a prefill step,
        # hits already reported as waiting for the async-load block budget, and
        # the step count STEP-TRACE lines carry.
        self._trace_loads: set[str] = set()
        self._trace_attempts: dict[str, int] = {}
        self._trace_budget_waits: set[str] = set()
        self._trace_step = 0

    def take_worker_namespace(self, metadata: dict[Any, Any]) -> None:
        """Use the workers' namespace and group suffixes and check transfer modes.

        TP, PP and multi-group workers report at startup. A single-group
        TP=1, PP=1 worker reports when its registered tensors add to the
        configured format.

        Args:
            metadata: ``MaruHandshakeMetadata`` by TP rank, or by
                ``(pp_rank, tp_rank)`` from vLLM 0.32+.

        Raises:
            ValueError: If workers disagree on the namespace or group suffixes,
                or a worker's transfer modes differ from the scheduler's.
        """
        metadata = {
            (key if isinstance(key, tuple) else (0, key)): m
            for key, m in metadata.items()
        }

        def worker(key: tuple[int, int]) -> str:
            pp_rank, tp_rank = key
            if self._handshake_stages > 1:
                return f"PP stage {pp_rank}, TP rank {tp_rank}"
            return f"TP rank {tp_rank}"

        ours = {"async_load": self._async_loading, "async_store": self._write_behind}
        for key, m in sorted(metadata.items()):
            if not isinstance(m, MaruHandshakeMetadata):
                continue
            for mode, expected in ours.items():
                theirs = getattr(m, mode)
                if theirs is not None and theirs != expected:
                    raise ValueError(
                        f"Maru: {worker(key)} runs with maru_{mode}={theirs} but "
                        f"the scheduler with {expected}; set maru_async_load and "
                        "maru_async_store in the config so every process "
                        "decides alike"
                    )
        namespaces = {
            (m.cache_namespace, m.group_formats)
            for m in metadata.values()
            if isinstance(m, MaruHandshakeMetadata)
        }
        if not self._node_mode:
            return
        if not metadata:
            return
        if len(namespaces) > 1:
            raise ValueError(
                "Maru: the "
                + ("workers" if self._handshake_stages > 1 else "TP ranks")
                + " store in different cache namespaces or group formats"
            )
        worker_format_known = all(
            isinstance(m, MaruHandshakeMetadata) for m in metadata.values()
        ) and all(
            (pp_rank, tp_rank) in metadata
            for pp_rank in range(self._handshake_stages)
            for tp_rank in range(self._handshake_ranks)
        )
        if not worker_format_known:
            if self._handshake_ranks:
                logger.warning(
                    "Maru: incomplete worker format in handshake. Using the "
                    "configured format. Lookups miss if workers store a different format."
                )
            return
        ((namespace, formats),) = namespaces
        with self._handler_lock:
            if formats:
                self._kv_groups = [
                    replace(g, node_format_suffix=suffix)
                    for g, suffix in zip(self._kv_groups, formats, strict=True)
                ]
                self._clear_pass_lookups()
            if namespace == self._extra_config.get("maru_cache_namespace"):
                return
            logger.info(
                "Maru scheduler takes cache namespace %s from the workers",
                namespace[:16],
            )
            self._extra_config = {
                **self._extra_config,
                "maru_cache_namespace": namespace,
            }
            self._known_keys.clear()
            self._clear_pass_lookups()
            handler = self._handler or self._node_handler
            self._handler = self._node_handler = None
        if handler is not None:
            # Opened under the other namespace; reopened below or by the next
            # lookup
            try:
                handler.close()
            except Exception as e:
                logger.warning("Maru: could not close the scheduler handler: %s", e)
        # Still starting up: the node answered moments ago
        self.connect_node(_NODE_SESSION_WAIT_S)

    def _chunk_exists_key(self, base_key: str) -> str:
        """Key whose presence means a chunk is fully stored across layers.

        Packed (default): the chunk object itself is registered only after
        every layer is written, so its own key is the completion marker.
        Layerwise: a separate ``_DONE`` marker is written after the last
        per-layer object.
        """
        return _chunk_done_key(base_key) if self._use_layerwise else base_key

    def _single_group_slice_keys(self, chunk_key: str) -> list[str]:
        """One object key for each distinct TP slice of the chunk."""
        return [
            single_group_object_key(
                chunk_key, suffix, self._kv_chunk_tokens, node_mode=self._node_mode
            )
            for suffix in self._shard_suffixes
        ]

    def shutdown(self) -> None:
        """Stop the read hints, then close the scheduler's MaruHandler.

        The hints and ends already given reach storage first; the handler
        then ends the requests still hinted as it closes. A request that
        arrives afterwards is not hinted and creates no new handler.
        """
        with self._handler_lock:
            self._shut_down = True
        self._request_hashes.clear()
        self._store_lookups.clear()
        self._clear_pass_lookups()
        self._prefix_waits.clear()
        with self._hint_lock:
            self._loading_chunks.clear()
            self._loading_chunk_counts.clear()
            self._lookup_hints.clear()
            pool, self._hint_pool = self._hint_pool, None
        if pool is not None:
            # The hint thread may still use the handler; the arrival hints
            # still queued return at once.
            pool.shutdown(wait=True)
        with self._handler_lock:
            handler = self._handler or self._node_handler
            self._handler = self._node_handler = None
        if handler is not None:
            if self._node_mode:
                _log_node_counters(handler, "scheduler")
            try:
                handler.close()
            except Exception as e:
                logger.error("Error closing scheduler MaruHandler: %s", e)

    def _ensure_handler(self):
        if self._handler is not None:
            return
        # The arrival-hint thread may get here too: create one handler.
        with self._handler_lock:
            if self._handler is not None or self._shut_down:
                return
            if time.monotonic() < self._handler_retry_after:
                return
            # A scheduler never allocates or maps a data pool.
            try:
                if self._node_mode:
                    self._take_node_handler()
                    return
                self._handler = _create_maru_handler(
                    self._extra_config, metadata_only=True
                )
            except Exception as exc:
                self._handler_retry_after = time.monotonic() + 5.0
                logger.warning(
                    "Scheduler MaruHandler creation failed, backing off 5s: %s", exc
                )

    def connect_node(self, attach_timeout_s: float | None = None) -> None:
        """maru_node: create the handler now and wait for it (startup), so no
        lookup waits for the node or MaruServer.

        Raises:
            ValueError: If the node refuses the scheduler.
        """
        if not self._node_mode:
            return
        with self._handler_lock:
            if self._shut_down or self._node_refused or self._node_handler is not None:
                return
            handler = _create_maru_handler(self._extra_config, metadata_only=True)
            self._node_handler = handler
        ready = _wait_node_handler(
            handler, "scheduler", attach_timeout_s, extra_config=self._extra_config
        )
        with self._handler_lock:
            if handler is self._node_handler and ready:
                self._handler = handler

    def _take_node_handler(self) -> None:
        """Look keys up with the node handler once it is connected; never
        wait for it. One not made at startup (``connect_node``) is made here
        and connects in the background. Caller holds ``_handler_lock``."""
        from maru_handler.client import AttachRefusedError

        if self._node_refused:
            return
        handler = self._node_handler
        if handler is None:
            handler = _create_maru_handler(self._extra_config, metadata_only=True)
            self._node_handler = handler
        try:
            if _node_handler_ready(handler, self._extra_config):
                self._handler = handler
        except AttachRefusedError as e:
            self._node_refused = True
            logger.error("Maru: scheduler cache disabled: %s", e)

    def request_arrived(self, request: Request) -> None:
        """vLLM received ``request``: hint its reads off the caller's thread.

        Called on the engine's input thread (see :func:`_install_arrival_hint`).
        """
        if self._shut_down:
            return
        if self._handler is not None and not self._read_hints_on():
            return
        if _uncacheable_request(request) is not None:
            return  # Maru neither loads nor stores it
        with self._hint_lock:
            if self._shut_down:
                return
            self._arrived[request.request_id] = None
            while len(self._arrived) > _MAX_HINTED_REQUESTS:
                old, _ = self._arrived.popitem(last=False)
                self._arrival_keys.pop(old, None)
            self._submit_hint(self._hint_on_arrival, request)

    def _hint_on_arrival(self, request: Request) -> None:
        if self._shut_down:
            return
        try:
            token_ids = list(request.prompt_token_ids or [])
            if len(token_ids) < self._kv_chunk_tokens:
                return
            self._ensure_handler()
            if not self._read_hints_on():
                return
            # Every chunk from the first: storage hints the leading hits.
            keys = _chunk_keys(token_ids, self._kv_chunk_tokens)
            self._hint(request.request_id, keys, arrival=True)
        except Exception:
            logger.debug("Maru: arrival read hint failed", exc_info=True)

    def _read_hints_on(self) -> bool:
        """Whether storage takes read hints (asked once per handler)."""
        handler = self._handler
        if handler is None or not self._async_loading:
            return False
        if self._hints_handler is not handler:
            enabled = getattr(handler, "read_hints_enabled", None)
            self._hints_enabled = bool(enabled()) if callable(enabled) else False
            self._hints_handler = handler
        return self._hints_enabled

    def _hint(
        self,
        request_id: str,
        keys: list[str],
        *,
        first: int = 0,
        hit: int | None = None,
        arrival: bool = False,
    ) -> None:
        """Give storage the read hint of ``request_id`` once.

        ``keys`` are the request's chunk keys from its first chunk; they pick
        the objects its load reads. The hint names the
        objects the workers load for chunks ``first`` to ``hit``
        (``_hint_object_keys``); an arrival hint, which comes before the
        lookup, names every chunk's. The hint thread builds their keys and
        gives them to storage.
        """
        handler = self._handler
        if handler is None or not keys:
            return
        with self._hint_lock:
            if self._shut_down:
                return
            if arrival:
                if request_id not in self._arrived or request_id in self._hinted:
                    return
                self._arrival_keys[request_id] = keys
            if self._dedupe_loads:
                chunks = frozenset(keys[first:hit])
                if request_id not in self._hinted and (
                    not self._loading_chunk_counts.keys().isdisjoint(chunks)
                    or any(
                        not chunks.isdisjoint(pending)
                        for pending in self._lookup_hints.values()
                    )
                ):
                    return
                if not arrival:
                    self._lookup_hints[request_id] = chunks
            if request_id in self._hinted:
                return
            self._hinted[request_id] = None
            self._submit_hint(self._send_hint, handler, request_id, keys, first, hit)
            while len(self._hinted) > _MAX_HINTED_REQUESTS:
                old, _ = self._hinted.popitem(last=False)
                self._lookup_hints.pop(old, None)
                self._submit_hint(handler.end_read_hint, old)

    def _send_hint(
        self,
        handler: Any,
        request_id: str,
        keys: list[str],
        first: int,
        hit: int | None,
    ) -> None:
        """Give storage one read hint (on the hint thread)."""
        objects = self._hint_object_keys(keys, first, hit)
        if objects:
            handler.hint_read(request_id, objects)

    def _hint_object_keys(
        self, keys: list[str], first: int, hit: int | None
    ) -> list[str]:
        """Keys of the objects the workers load for chunks ``first`` to ``hit``.

        Each worker stores its own TP slice. A layerwise hint names the
        layer objects. With several KV cache groups, ``_group_load_items``
        selects the objects needed to resume.

        Chunk by chunk, every object of a chunk before the next chunk's: the
        storage hints the leading keys it holds, so an arrival hint ends at
        the first chunk with an object missing. The load reads the same
        objects, layer by layer in layerwise format.

        Args:
            keys: The request's chunk keys from its first chunk.
            first: First chunk to load.
            hit: Hit chunks; None before the lookup (an arrival hint): every
                chunk, of the groups that load every hit chunk.
        """
        ct = self._kv_chunk_tokens
        end = len(keys) if hit is None else min(hit, len(keys))
        if end <= first:
            return []
        if not self._multi_group:
            chunks = (
                self._single_group_slice_keys(keys[ci]) for ci in range(first, end)
            )
            if not self._use_layerwise:
                return [key for chunk in chunks for key in chunk]
            if self._suffix_layers is not None:
                return [
                    _chunk_layer_key(key, layer)
                    for chunk in chunks
                    for key, layers in zip(chunk, self._suffix_layers, strict=True)
                    for layer in layers
                ]
            return [
                _chunk_layer_key(key, layer)
                for chunk in chunks
                for layer in self._layer_indices
                for key in chunk
            ]
        groups = self._kv_groups
        if hit is None:
            # Which Mamba state and sliding-window chunks load depends on
            # the hit; the lookup does not hint again.
            groups = [g for g in groups if g.kind != GROUP_MAMBA and not g.windowed]
        items = _group_load_items(
            groups,
            first,
            end,
            ct,
            lambda g: (
                len(g.layer_names) if self._use_layerwise and g.kind == GROUP_MLA else 0
            ),
        )
        items.sort(key=lambda item: item[1])  # chunk by chunk, stable
        objects: list[str] = []
        for group, ci, layer in items:
            suffixes = (
                self._state_suffixes
                if group.kind == GROUP_MAMBA
                else self._shard_suffixes
            )
            for suffix in suffixes:
                key = group.object_key(keys[ci] + suffix, ct)
                objects.append(key if layer is None else _chunk_layer_key(key, layer))
        return objects

    def _end_load(self, request_id: str) -> None:
        """Release the scheduler's chunk claims and read hint for this attempt."""
        with self._hint_lock:
            owner = self._loading_chunks.pop(request_id, None)
            if owner is not None:
                for key in owner.chunks:
                    self._loading_chunk_counts[key] -= 1
                    if not self._loading_chunk_counts[key]:
                        del self._loading_chunk_counts[key]
            self._lookup_hints.pop(request_id, None)
            self._arrived.pop(request_id, None)
            self._arrival_keys.pop(request_id, None)
            if request_id not in self._hinted:
                return
            del self._hinted[request_id]
            handler = self._handler
            if handler is not None and not self._shut_down:
                self._submit_hint(handler.end_read_hint, request_id)

    def _submit_hint(self, call: Callable[..., Any], *args: Any) -> None:
        """Run ``call(*args)`` on the hint thread, after the calls before it.

        Called under ``_hint_lock``: shutdown() takes the pool only after.
        """
        if self._hint_pool is None:
            self._hint_pool = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="maru-read-hint"
            )
        self._hint_pool.submit(_call_quietly, call, *args)

    def _count_matched_chunks(
        self, token_ids: list[int], keys: list[str] | None = None
    ) -> int:
        """Count how many consecutive prefix chunks are cached in Maru.

        Uses batch_exists for efficiency: single RPC call checks all chunks.

        Args:
            token_ids: The prompt.
            keys: Its chunk keys, if already computed.

        Returns:
            Number of consecutive cached chunks from the beginning.
        """
        if keys is None:
            keys = _chunk_keys(token_ids, self._kv_chunk_tokens)
        if not keys:
            return 0

        # Every TP slice needs its packed object or layerwise completion marker.
        sentinels = [
            [
                self._chunk_exists_key(base)
                for base in self._single_group_slice_keys(key)
            ]
            for key in keys
        ]

        def leading(stored: set[str]) -> int:
            return next(
                (
                    i
                    for i, chunk in enumerate(sentinels)
                    if not stored.issuperset(chunk)
                ),
                len(sentinels),
            )

        hits = leading(self._known_keys)
        if hits == len(keys):
            return hits
        return leading(
            self._stored_keys(
                [s for chunk in sentinels for s in chunk],
            )
        )

    def _note_failed_load(self, request: Request) -> None:
        """Record a failed load when vLLM asks about a request again after it.

        vLLM asks about a request it gave a load only after that load failed
        or the request was preempted; num_preemptions tells the two apart.
        """
        req_id = request.request_id
        preemptions = self._load_preemptions.pop(req_id, None)
        if preemptions is None:
            return
        self._end_load(req_id)
        # A layerwise-overlap load that failed is never activated.
        self._async_layerwise_waiting.discard(req_id)
        self._async_layerwise_ready.discard(req_id)
        if getattr(request, "num_preemptions", 0) != preemptions:
            return
        self._failed_load_req_ids.add(req_id)
        logger.warning(
            "Maru: the load for req %s failed; computing it without Maru", req_id
        )

    def _forget_load_history(self, request: Request) -> None:
        """Drop a finished request's load records."""
        self._load_preemptions.pop(request.request_id, None)
        self._failed_load_req_ids.discard(request.request_id)

    def _stored_keys(self, keys: list[str]) -> set[str]:
        """Check residency; node hints last one scheduling pass."""
        cache_key = (
            (
                self._extra_config.get("maru_cache_namespace"),
                tuple(keys),
            )
            if self._node_mode
            else None
        )
        if cache_key is not None and cache_key in self._probe_results:
            return self._probe_results[cache_key]
        known: set[str] = set() if self._node_mode else self._known_keys
        unknown = [k for k in keys if k not in known]
        if unknown:
            self._ensure_handler()
        if unknown and self._handler is not None:
            try:
                _t0 = time.monotonic()
                results = self._handler.batch_exists(unknown)
                if self._timing:
                    _emit_timing(
                        f"lookup batch_exists {len(unknown)} keys = "
                        f"{(time.monotonic() - _t0) * 1000:.2f} ms"
                    )
            except Exception as e:
                logger.warning("Maru batch_exists failed: %s", e)
            else:
                # A short reply leaves the rest unknown, i.e. a miss.
                known.update(
                    k for k, exists in zip(unknown, results, strict=False) if exists
                )
        stored = {k for k in keys if k in known}
        if cache_key is not None:
            self._probe_results[cache_key] = stored
        return stored

    def _count_matched_group_chunks(
        self, req_id: str, token_ids: list[int], chunk_keys: list[str] | None = None
    ) -> int:
        """Chunks to load for a model with several KV cache groups.

        Only whole chunks short of the prompt's last token count, since vLLM
        must compute at least one token. A hit ends on a chunk boundary:
        a Mamba state exists only at chunk ends, and a sliding-window object
        holds the window that ends at its chunk's end, while earlier tokens
        of the chunk may have left the GPU before the store. Keys already
        known to exist are tried first; when they fall short of every chunk,
        all groups' remaining keys go in one RPC. CPU mode knows no keys and
        always asks. See ``kv_groups.hit_chunks``. Under TP a (chunk, group)
        counts only when every rank's slice of it is stored.
        """
        chunk_tokens = self._kv_chunk_tokens
        num_chunks = (len(token_ids) - 1) // chunk_tokens
        if chunk_keys is None:
            chunk_keys = _chunk_keys(
                token_ids[: num_chunks * chunk_tokens], chunk_tokens
            )
        if not chunk_keys:
            return 0

        # hit_chunks can ask about a (chunk, group) more than once, and the
        # RPC below asks about every one: build each key list once.
        @functools.cache
        def object_keys(i: int, g: KVGroup) -> list[str]:
            # Layerwise, a (chunk, group) is looked up by its _DONE marker.
            suffixes = (
                self._state_suffixes if g.kind == GROUP_MAMBA else self._shard_suffixes
            )
            return [
                self._chunk_exists_key(
                    g.object_key(chunk_keys[i] + suffix, chunk_tokens)
                )
                for suffix in suffixes
            ]

        def hit_among(stored: set[str]) -> tuple[int, int]:
            return hit_chunks(
                self._kv_groups,
                len(chunk_keys),
                chunk_tokens,
                lambda i, g: all(key in stored for key in object_keys(i, g)),
            )

        hit, prefix = hit_among(set() if self._node_mode else self._known_keys)
        if hit < len(chunk_keys):
            hit, prefix = hit_among(
                self._stored_keys(
                    [
                        key
                        for i in range(len(chunk_keys))
                        for g in self._kv_groups
                        if g.kind != GROUP_SKIP
                        for key in object_keys(i, g)
                    ],
                )
            )
        if hit < prefix:
            # Most often the prompt matched past the last chunk where the
            # earlier request's prefill step ended. Logged at a miss too:
            # "stored but no hit" is the case worth explaining.
            logger.info(
                "Maru KV lookup: req=%s can resume after %d of %d chunks; the "
                "later chunk ends lack a Mamba state or sliding window%s",
                req_id,
                hit,
                prefix,
                ", or a TP rank's slice of one"
                if len(self._shard_suffixes) > 1 or len(self._state_suffixes) > 1
                else "",
            )
        return hit

    def get_num_new_matched_tokens(
        self,
        request: Request,
        num_computed_tokens: int,
    ) -> tuple[int | None, bool]:
        """Report the cached prefix beyond ``num_computed_tokens``.

        Returns:
            ``(tokens, load_async)``. ``(None, False)`` asks vLLM to try the
            request again on a later step for a shared load or block budget.
        """
        # vLLM asks only about a request that holds no async-load blocks. One
        # still on record had its load fail and its blocks freed.
        self._resume_blocks_by_req.pop(request.request_id, None)
        # vLLM asks a waiting request again every step. Until the budget has
        # room for it, answer from the budget alone: no lookup, no hit log.
        if (
            request.request_id in self._admission_waiters
            and not self._admit_async_loads(request)
        ):
            self._trace_budget_wait(request.request_id)
            return None, False
        matched, load_async = self._match(request, num_computed_tokens)
        if matched is None:
            return None, False
        if load_async and not self._admit_async_loads(request):
            self._last_match_result.pop(request.request_id, None)
            self._trace_budget_wait(request.request_id)
            return None, False
        if not load_async:
            # Nothing to load: the request no longer waits for the budget.
            self._admission_waiters.pop(request.request_id, None)
        if self._timing:
            if matched > 0:
                _trace_req(
                    "lookup_hit",
                    request.request_id,
                    hit=num_computed_tokens + matched,
                    load=matched,
                    async_load=int(load_async),
                    attempt=self._trace_attempts.get(request.request_id, 0) + 1,
                    dp_rank=self._dp_rank,
                )
            else:
                _trace_req(
                    "lookup_miss",
                    request.request_id,
                    dp_rank=self._dp_rank,
                    attempt=self._trace_attempts.get(request.request_id, 0) + 1,
                )
        # A request let through keeps its place until vLLM gives it blocks
        # (update_state_after_alloc): with running requests holding blocks,
        # vLLM can still refuse it this step and ask again next step.
        return matched, load_async

    def _trace_budget_wait(self, req_id: str) -> None:
        """Report, once per request, that a hit waits for the async-load budget."""
        if self._timing and req_id not in self._trace_budget_waits:
            self._trace_budget_waits.add(req_id)
            _trace_req("lookup_defer", req_id, dp_rank=self._dp_rank)

    def _admit_async_loads(self, request: Request) -> bool:
        """Whether ``request`` may wait in WAITING_FOR_REMOTE_KVS while its load runs.

        Its prompt and lookahead must fit alongside the blocks needed by
        requests already waiting for KV and those ahead of it in the queue. A
        request that is first in line is always admitted: vLLM sizes the
        cache to hold one request of the maximum length.
        """
        if not self._num_gpu_blocks:
            return True
        req_id = request.request_id
        need = self._resume_blocks(request)
        ahead = sum(n for r, n in self._resume_blocks_by_req.items() if r != req_id)
        for waiter, blocks in self._admission_waiters.items():
            if waiter == req_id:
                break
            ahead += blocks
        if ahead == 0 or ahead + need <= self._num_gpu_blocks:
            return True
        if req_id not in self._admission_waiters:
            self._admission_waiters[req_id] = need
            logger.info(
                "Maru: req %s waits to load (%d blocks needed, %d of %d "
                "spoken for by earlier loads)",
                req_id,
                need,
                ahead,
                self._num_gpu_blocks,
            )
        return False

    def _resume_blocks(self, request: Request) -> int:
        """Prompt plus resume lookahead, capped as in vLLM's slot allocation.

        With several KV cache groups, the sum over every group, since vLLM
        allocates them all from one block pool (``GroupAdmission``).
        """
        tokens = getattr(request, "num_tokens", None)
        if tokens is None:
            tokens = len(request.prompt_token_ids or ())
        tokens = int(tokens) + self._num_lookahead_tokens
        if self._max_model_len is not None:
            tokens = min(tokens, self._max_model_len)
        if self._group_admission:
            return sum(group.blocks(tokens) for group in self._group_admission)
        return -(-tokens // self._block_size)

    def _group_block_ids(
        self, block_ids: tuple[list[int], ...]
    ) -> tuple[list[int], ...]:
        """``MaruReqMeta.group_block_ids`` for vLLM's per-group block ids."""
        return tuple(block_ids) if self._multi_group else ()

    def _load_step(
        self, scheduler_output: SchedulerOutput, req_id: str, num_computed: int
    ) -> dict[str, int]:
        """The step a sync load runs in, for a model with several groups.

        The worker writes a loaded Mamba state also into the block the step
        ends in: vLLM copies the state there before the load runs.
        """
        if not self._multi_group:
            return {}
        return {
            "num_computed_tokens": num_computed,
            "num_scheduled_tokens": scheduler_output.num_scheduled_tokens.get(
                req_id, 0
            ),
        }

    def _match(
        self,
        request: Request,
        num_computed_tokens: int,
    ) -> tuple[int | None, bool]:
        self._load_starts.pop(request.request_id, None)
        self._maru_hits.pop(request.request_id, None)
        self._store_lookups.pop(request.request_id, None)
        self._last_match_result.pop(request.request_id, None)
        reason = _uncacheable_request(request)
        if reason is not None:
            logger.debug("Maru skips request %s: it has %s", request.request_id, reason)
            self._bypass_requests.add(request.request_id)
            return 0, False
        token_ids = request.prompt_token_ids or []
        if len(token_ids) < self._kv_chunk_tokens:
            return 0, False
        self._note_failed_load(request)
        if request.request_id in self._failed_load_req_ids:
            return 0, False

        ct = self._kv_chunk_tokens
        chunks = (len(token_ids) - int(self._multi_group)) // ct
        reusable = _align_down(min(chunks * ct, len(token_ids) - 1), self._block_size)
        if num_computed_tokens >= reusable:
            self._store_lookups[request.request_id] = num_computed_tokens
            return 0, False

        if self._timing:
            _t0 = time.monotonic()
        keys = self._request_chunk_keys(request.request_id, token_ids)
        req_id = request.request_id
        first = num_computed_tokens // ct
        wait = self._prefix_waits.get(req_id)
        if (
            wait is not None
            and first <= wait.chunk_index < len(keys)
            and keys[wait.chunk_index] == wait.key
            and wait.key in self._loading_chunk_counts
        ):
            return None, False

        num_matched_chunks = self._count_request_chunks(
            request.request_id, token_ids, keys
        )
        if self._timing:
            _emit_timing(
                f"get_num_new_matched (incl _chunk_keys) {len(token_ids)} tok = "
                f"{(time.monotonic() - _t0) * 1000:.2f} ms"
            )
        if num_matched_chunks == 0:
            return 0, False

        matched_tokens = num_matched_chunks * self._kv_chunk_tokens
        # vLLM schedules a request only while it still has a token to compute:
        # scheduler.schedule() asserts num_new_tokens > 0 and the engine core
        # dies otherwise. A prompt whose length is an exact multiple of
        # kv_chunk_tokens is covered by its chunk keys with no remainder, so
        # reporting every chunk would report the whole prompt. Hold one token
        # back; the block alignment below then leaves a whole block to run.
        # (With several groups the chunk count already stops short of it.)
        matched_tokens = min(matched_tokens, len(token_ids) - 1)
        # Align to block size
        matched_tokens = _align_down(matched_tokens, self._block_size)
        new_matched = matched_tokens - num_computed_tokens
        # Also when vLLM's own prefix cache covers the hit and nothing loads.
        self._maru_hits[request.request_id] = (
            num_matched_chunks,
            max(num_computed_tokens, matched_tokens),
        )

        if new_matched <= 0:
            return 0, False

        last = -(-matched_tokens // ct)
        if self._loading_chunk_counts:
            for ci in range(first, last):
                if keys[ci] in self._loading_chunk_counts:
                    self._prefix_waits[req_id] = _PrefixWait(ci, keys[ci])
                    self._end_load(req_id)
                    return None, False

        logger.info(
            "Maru KV hit: req=%s, %d chunks (%d tokens), new=%d beyond computed=%d",
            request.request_id,
            num_matched_chunks,
            matched_tokens,
            new_matched,
            num_computed_tokens,
        )

        # Cache the result so update_state_after_alloc can reuse it
        # without a redundant _count_matched_chunks call.
        self._last_match_result[request.request_id] = num_matched_chunks
        if self._node_mode or self._multi_group:
            # What vLLM's own prefix cache already holds: the load starts
            # there, and a failed load reports nothing before it.
            self._load_starts[request.request_id] = num_computed_tokens
        if self._read_hints_on():
            # The load waits for vLLM to admit it: tell storage what it reads.
            # Routed by the first chunk, as the load is.
            self._hint(request.request_id, keys, first=first, hit=last)

        return new_matched, self._async_loading

    def _request_chunk_keys(self, req_id: str, token_ids: list[int]) -> list[str]:
        """Reuse hashes of the request's unchanged full chunks."""
        ct = self._kv_chunk_tokens
        end = (len(token_ids) - int(self._multi_group)) // ct * ct
        tokens = tuple(token_ids[:end])
        cached = self._request_hashes.get(req_id)
        if cached is not None and cached[0] == tokens:
            self._pass_hashes[tokens] = cached[1]
            return cached[1]
        keys = self._pass_hashes.get(tokens)
        if keys is None:
            with self._hint_lock:
                arrival = self._arrival_keys.get(req_id) if cached is None else None
            keys = (
                _chunk_keys(list(tokens), ct)
                if arrival is None
                else arrival[: end // ct]
            )
            self._pass_hashes[tokens] = keys
        self._request_hashes[req_id] = (tokens, keys)
        return keys

    def _clear_pass_lookups(self) -> None:
        self._pass_hashes.clear()
        self._probe_results.clear()

    def _count_request_chunks(
        self, req_id: str, token_ids: list[int], keys: list[str]
    ) -> int:
        if self._multi_group:
            return self._count_matched_group_chunks(req_id, token_ids, keys)
        return self._count_matched_chunks(token_ids, keys)

    def update_state_after_alloc(
        self,
        request: Request,
        blocks: KVCacheBlocks,
        num_external_tokens: int,
    ):
        self._prefix_waits.pop(request.request_id, None)
        # vLLM gave the request its blocks: it holds its place no longer.
        self._admission_waiters.pop(request.request_id, None)
        if num_external_tokens <= 0:
            if request.request_id not in self._awaiting_async_load_recv:
                self._end_load(request.request_id)
            self._load_starts.pop(request.request_id, None)
            # The request was given its blocks to run: it waits no longer.
            self._resume_blocks_by_req.pop(request.request_id, None)
            # Second call after an async load completed (extra blocks for
            # the tail). Packed layerwise overlap uses it as the scheduler-side
            # handoff: the next scheduled forward must activate the CXL views
            # retained by the worker.
            if (
                self._layerwise_overlap
                and request.request_id in self._async_layerwise_waiting
            ):
                self._async_layerwise_ready.add(request.request_id)
            return
        num_chunks = self._last_match_result.pop(request.request_id, 0)
        self._load_preemptions[request.request_id] = getattr(
            request, "num_preemptions", 0
        )
        if self._timing:
            self._trace_attempts[request.request_id] = (
                self._trace_attempts.get(request.request_id, 0) + 1
            )
            self._trace_loads.add(request.request_id)
        req_id = request.request_id
        start = self._load_starts.pop(req_id, 0)
        end = start + num_external_tokens
        if self._node_mode or self._multi_group:
            self._load_ranges[req_id] = (start, end)
        if not self._async_loading:
            self._requests_need_load[req_id] = (request, num_chunks)
            return

        block_ids = tuple(list(ids) for ids in blocks.get_block_ids())
        if self._dedupe_loads and num_chunks:
            ct = self._kv_chunk_tokens
            first, last = start // ct, -(-end // ct)
            keys = self._request_hashes[req_id][1]
            chunks = keys[first:last]
            last_block = -(-end // self._block_size)
            external = block_ids[0][start // self._block_size : last_block]
            with self._hint_lock:
                self._lookup_hints.pop(req_id, None)
                self._loading_chunks[req_id] = _LoadingPrefix(chunks, external)
                self._loading_chunk_counts.update(chunks)

        self._active_async_load_req_ids.add(req_id)
        self._awaiting_async_load_recv.add(req_id)
        if self._num_gpu_blocks is not None:
            self._resume_blocks_by_req[req_id] = self._resume_blocks(request)
        self._pending_async_loads[req_id] = (request, num_chunks, block_ids)

    def _store_meta(
        self,
        req_id: str,
        token_ids: list[int],
        block_ids: tuple[list[int], ...],
        num_computed: int,
        num_scheduled: int,
    ) -> MaruReqMeta | None:
        """Store metadata for the prompt chunks a step completes, if any.

        For the first step of a new or resumed request, whether or not it
        loads, sync or async: ``block_ids`` cover it from token 0. Storing
        never starts inside the chunks the request's lookup found in Maru
        (``_maru_hits``). vLLM counts them as computed, but a fully cached
        prompt holds one block back for vLLM to compute, and vLLM's own prefix
        cache can cover a hit so that nothing loads. A request is tracked in
        ``_requests_need_store`` until its prompt is computed, so later
        chunked-prefill steps store the rest and a preemption keeps its store
        start. After a load, vLLM recomputes a bounded-replay window before
        the hit (``_replay_tokens``), so a request resuming within that window
        still holds the hit's chunks; a failed load resumes further back and
        stores from there. None when the step leaves nothing to store.
        """
        ct = self._kv_chunk_tokens
        computed = self._store_lookups.pop(req_id, None)
        if computed is not None:
            keys = self._request_chunk_keys(req_id, token_ids)
            chunks = self._count_request_chunks(req_id, token_ids, keys)
            if chunks:
                self._maru_hits[req_id] = (chunks, computed)
        # A request resumed after a preemption keeps the start it had before:
        # write-behind stores nothing until the prompt's last prefill step, so
        # the chunks it computed before the preemption are not in Maru yet.
        preempted = self._requests_need_store.pop(req_id, None)
        store_start = (
            num_computed if preempted is None else min(num_computed, preempted[2])
        )
        # Not inside the chunks the lookup found, unless the request resumes
        # short of what that lookup's load gives: an async load that failed,
        # whose chunks may be gone.
        hit = self._maru_hits.pop(req_id, None)
        if hit is not None and num_computed + self._replay_tokens >= hit[1]:
            store_start = max(store_start, hit[0] * ct)
        # vLLM's prefix cache can retain generated tokens that no earlier
        # prompt stored in Maru. Its full-attention blocks still cover those
        # tokens on admission. Fill that gap before storing the new suffix,
        # or a later lookup will stop at the first turn's prompt forever.
        # FullAttentionManager retains every block even if a promoted spec
        # carries sliding_window metadata. Non-windowed MLA groups retain
        # their blocks too; skipped/replayed groups have nothing to store.
        # Stateful/windowed groups may have lost history. Preempted requests
        # retain their original start.
        full_history = all(
            g.kind in {GROUP_FULL, GROUP_SKIP}
            or (g.kind == GROUP_MLA and g.sliding_window is None)
            for g in self._kv_groups
        )
        if preempted is None and full_history:
            # A bounded replay resumes before the loaded hit to rebuild its
            # skipped window. Those MLA chunks are already present in Maru.
            maru_end = (
                hit[0] * ct
                if hit is not None and num_computed + self._replay_tokens >= hit[1]
                else 0
            )
            store_start = min(store_start, maru_end)
        num_full_chunks = len(token_ids) // ct
        end_chunk = min((num_computed + num_scheduled) // ct, num_full_chunks)
        # Tracked until the prompt is computed, not only its full chunks: a
        # request preempted before then may compute chunks again on resuming.
        if num_computed + num_scheduled < len(token_ids):
            self._requests_need_store[req_id] = (
                token_ids,
                tuple(list(ids) for ids in block_ids),
                store_start,
            )
        if store_start // ct >= end_chunk:
            return None
        return MaruReqMeta(
            req_id=req_id,
            token_ids=token_ids,
            block_ids=block_ids[0],
            is_store=True,
            num_scheduled_tokens=num_scheduled,
            num_computed_tokens=num_computed,
            store_start_token=store_start,
            store_cached_prefix=full_history and store_start < num_computed,
            group_block_ids=self._group_block_ids(block_ids),
        )

    def build_connector_meta(
        self,
        scheduler_output: SchedulerOutput,
    ) -> KVConnectorMetadata:
        # A reset can preempt and re-admit the same request in this step.
        # Allocation has already installed its new load state; the trailing
        # stale-id cleanup must only remove the previous attempt's state.
        live_load_ids = (
            self._pending_async_loads.keys() | self._requests_need_load.keys()
        )
        rescheduled_ids = scheduler_output.num_scheduled_tokens.keys()
        live_ids = live_load_ids | rescheduled_ids
        if self._timing:
            self._trace_schedule_step(scheduler_output)
        meta = MaruConnectorMetadata(
            preempted_req_ids=set(scheduler_output.preempted_req_ids or ()),
            finished_req_ids=set(scheduler_output.finished_req_ids or ()),
            recv_only_finished_req_ids=set(self._recv_only_finished_req_ids),
            layout_suffix=self._layout_suffix,
        )
        self._recv_only_finished_req_ids.clear()

        for req_id, (
            request,
            num_chunks,
            block_ids,
        ) in self._pending_async_loads.items():
            if self._layerwise_overlap:
                self._async_layerwise_waiting.add(req_id)
            start, end = self._load_ranges.get(req_id, (0, None))
            load = MaruReqMeta(
                req_id=req_id,
                token_ids=list(request.prompt_token_ids or []),
                block_ids=block_ids[0],
                is_store=False,
                num_matched_chunks=num_chunks,
                load_start_token=start,
                load_end_token=end,
                async_load=True,
                layerwise_load=self._layerwise_overlap,
                group_block_ids=self._group_block_ids(block_ids),
            )
            meta.requests.append(load)
        self._pending_async_loads.clear()

        for new_req in scheduler_output.scheduled_new_reqs:
            # NewRequestData has no cache_salt; _match recorded those.
            if new_req.req_id in self._bypass_requests or _uncacheable_request(new_req):
                continue
            token_ids = list(new_req.prompt_token_ids or [])

            if new_req.req_id in self._async_layerwise_ready:
                meta.layerwise_load_req_ids.add(new_req.req_id)
                self._async_layerwise_ready.discard(new_req.req_id)
                self._async_layerwise_waiting.discard(new_req.req_id)

            num_computed = getattr(new_req, "num_computed_tokens", 0) or 0
            if new_req.req_id in self._requests_need_load:
                # Load cached chunks from maru
                _, num_chunks = self._requests_need_load[new_req.req_id]
                load_start, load_end = self._load_ranges.get(new_req.req_id, (0, None))
                meta.requests.append(
                    MaruReqMeta(
                        req_id=new_req.req_id,
                        token_ids=token_ids,
                        block_ids=new_req.block_ids[0],
                        is_store=False,
                        num_matched_chunks=num_chunks,
                        load_start_token=load_start,
                        load_end_token=load_end,
                        group_block_ids=self._group_block_ids(new_req.block_ids),
                        **self._load_step(
                            scheduler_output, new_req.req_id, num_computed
                        ),
                    )
                )
            # Store new prompt chunks to maru. num_computed_tokens is non-zero
            # when a prefix was already covered externally (loaded in this
            # step, or by an async load the request resumes after) — only
            # the chunks completed beyond it are stored.
            num_scheduled = scheduler_output.num_scheduled_tokens.get(
                new_req.req_id, len(token_ids)
            )
            store = self._store_meta(
                new_req.req_id,
                token_ids,
                new_req.block_ids,
                num_computed,
                num_scheduled,
            )
            if store is not None:
                meta.requests.append(store)

        # Cached requests: chunked-prefill continuations and resumed loads.
        # Do NOT gate the store on ``resumed`` — chunked-prefill requests
        # reappear here every step un-resumed, so gating stored only the first
        # chunk. See design note 20260624_maru-vllm-direct-chunked-prefill-store-bug.
        cached_reqs = scheduler_output.scheduled_cached_reqs
        for i, req_id in enumerate(cached_reqs.req_ids):
            num_new = scheduler_output.num_scheduled_tokens.get(req_id, 0)
            new_block_ids = cached_reqs.new_block_ids[i]
            num_computed = cached_reqs.num_computed_tokens[i]
            resumed = req_id in cached_reqs.resumed_req_ids

            if req_id in self._async_layerwise_ready:
                meta.layerwise_load_req_ids.add(req_id)
                self._async_layerwise_ready.discard(req_id)
                self._async_layerwise_waiting.discard(req_id)

            if resumed and req_id in self._requests_need_load:
                if new_block_ids is None:
                    continue
                # Resumed from preemption and still needs its KV loaded.
                request, num_chunks = self._requests_need_load[req_id]
                total_tokens = num_computed + num_new
                token_ids = list(request.all_token_ids[:total_tokens])

                meta.requests.append(
                    MaruReqMeta(
                        req_id=req_id,
                        token_ids=token_ids,
                        block_ids=new_block_ids[0],
                        is_store=False,
                        num_matched_chunks=num_chunks,
                        load_start_token=self._load_ranges.get(req_id, (0, None))[0],
                        load_end_token=self._load_ranges.get(req_id, (0, None))[1],
                        group_block_ids=self._group_block_ids(new_block_ids),
                        **self._load_step(scheduler_output, req_id, num_computed),
                    )
                )
                # A resumed request gets every block again, so new_block_ids
                # covers it from token 0, as a new request's do.
                store = self._store_meta(
                    req_id,
                    list(request.prompt_token_ids or []),
                    new_block_ids,
                    num_computed,
                    num_new,
                )
                if store is not None:
                    meta.requests.append(store)
            elif req_id in self._requests_need_store:
                token_ids, tracked, store_start = self._requests_need_store[req_id]
                if resumed or tracked is None:
                    # Preempted before its prefill finished and resumed
                    # without a load: it stores on from its new blocks, which
                    # new_block_ids lists from token 0.
                    if new_block_ids is None:
                        continue
                    store = self._store_meta(
                        req_id, token_ids, new_block_ids, num_computed, num_new
                    )
                    if store is not None:
                        meta.requests.append(store)
                    continue
                # Chunked-prefill continuation: store the chunks completed by
                # this step. Extend the accumulated block list first so the
                # worker always sees blocks covering the request from token
                # 0 — this is what lets it store a chunk straddling the
                # previous step boundary from the correct slots. A step that
                # allocated no new blocks still emits store metadata over the
                # blocks accumulated so far.
                if new_block_ids is not None:
                    tracked = tuple(
                        ids + list(new)
                        for ids, new in zip(tracked, new_block_ids, strict=True)
                    )
                    self._requests_need_store[req_id] = (
                        token_ids,
                        tracked,
                        store_start,
                    )
                total_scheduled = num_computed + num_new
                ct = self._kv_chunk_tokens
                # Once every full chunk is in, the rest of the prompt has none
                # to store; the request stays tracked only for a preemption.
                if num_computed < len(token_ids) // ct * ct:
                    meta.requests.append(
                        MaruReqMeta(
                            req_id=req_id,
                            token_ids=token_ids,
                            block_ids=tracked[0],
                            is_store=True,
                            num_scheduled_tokens=num_new,
                            num_computed_tokens=num_computed,
                            store_start_token=store_start,
                            group_block_ids=self._group_block_ids(tracked),
                        )
                    )
                # Drop tracking once the prompt is computed.
                if total_scheduled >= len(token_ids):
                    del self._requests_need_store[req_id]

        # Clean up state for finished/preempted requests to prevent
        # unbounded memory growth during long-running deployments.
        stale_ids = scheduler_output.finished_req_ids
        if scheduler_output.preempted_req_ids:
            stale_ids = stale_ids | (scheduler_output.preempted_req_ids - live_ids)
        for rid in stale_ids:
            self._end_load(rid)
            self._prefix_waits.pop(rid, None)
            self._store_lookups.pop(rid, None)
            self._load_starts.pop(rid, None)
            self._load_ranges.pop(rid, None)
            # A preempted request that vLLM asks about again did not fail its
            # load (request.num_preemptions says so too where vLLM has it).
            self._load_preemptions.pop(rid, None)
            self._bypass_requests.discard(rid)
            self._requests_need_load.pop(rid, None)
            self._pending_async_loads.pop(rid, None)
            self._active_async_load_req_ids.discard(rid)
            self._awaiting_async_load_recv.discard(rid)
            self._async_layerwise_waiting.discard(rid)
            self._async_layerwise_ready.discard(rid)
            self._resume_blocks_by_req.pop(rid, None)
            self._admission_waiters.pop(rid, None)
            self._last_match_result.pop(rid, None)
            self._maru_hits.pop(rid, None)
        for rid in scheduler_output.finished_req_ids:
            self._requests_need_store.pop(rid, None)
            self._request_hashes.pop(rid, None)
        for rid in (scheduler_output.preempted_req_ids or set()) - rescheduled_ids:
            entry = self._requests_need_store.get(rid)
            if entry is not None:
                # Its blocks are freed; it stores on when it resumes.
                self._requests_need_store[rid] = (entry[0], None, entry[2])

        self._requests_need_load.clear()
        self._load_ranges.clear()
        if meta.layerwise_load_req_ids and hasattr(
            scheduler_output, "has_sync_kv_loads"
        ):
            # vLLM 0.29+ calls start_load_kv after the forward unless a load of
            # this step is synchronous. A resumed overlap request's attention
            # waits on per-layer events that start_load_kv registers, so the
            # step must start loads first, as vLLM's own HiSparse does.
            scheduler_output.has_sync_kv_loads = True
        if self._timing:
            meta.trace_step = self._trace_step
            ids = set(scheduler_output.num_scheduled_tokens)
            ids.update(req.req_id for req in meta.requests if not req.is_store)
            meta.trace_attempts = {
                rid: self._trace_attempts[rid]
                for rid in ids
                if rid in self._trace_attempts
            }
            for req_meta in meta.requests:
                req_meta.trace_attempt = self._trace_attempts.get(req_meta.req_id, 0)
        self._clear_pass_lookups()
        return meta

    def update_connector_output(self, connector_output: KVConnectorOutput) -> None:
        finished_recving = connector_output.finished_recving or ()
        self._awaiting_async_load_recv.difference_update(finished_recving)
        invalid = getattr(connector_output, "invalid_block_ids", None)
        if invalid and not self._multi_group:
            for rid, owner in list(self._loading_chunks.items()):
                if not invalid.isdisjoint(owner.blocks):
                    self._end_load(rid)
        failed = getattr(connector_output, "failed_recving", None) or ()
        for request_id in (*finished_recving, *failed):
            self._end_load(request_id)
        if invalid or failed:
            # A load failed, so some key in _known_keys may name an object
            # that is gone, and the report does not say which. Forget them
            # all: the next lookups ask MaruServer again, so neither the
            # failed request, when vLLM asks about it again, nor a later
            # request with the same prefix gets the same failing hit.
            # Requests looked up before the report arrives (a step or two
            # later, more with async scheduling) can still fail once.
            self._known_keys.clear()
            self._clear_pass_lookups()

    @_best_effort
    def _trace_schedule_step(self, scheduler_output: SchedulerOutput) -> None:
        """Emit ``prefill_sched`` for loaded requests in this step, then STEP-TRACE.

        ``loading`` counts loads still waiting for their next scheduled
        forward, including those received but not yet scheduled.
        """
        self._trace_step += 1
        self._trace_loads.difference_update(
            scheduler_output.finished_req_ids,
            (scheduler_output.preempted_req_ids or set())
            - self._pending_async_loads.keys()
            - self._requests_need_load.keys(),
        )
        cached_req_ids = scheduler_output.scheduled_cached_reqs.req_ids
        scheduled_req_ids = [req.req_id for req in scheduler_output.scheduled_new_reqs]
        # The original model runner sends preempted requests through the
        # cached list when they resume, including after an async reload.
        scheduled_req_ids.extend(cached_req_ids)
        for req_id in scheduled_req_ids:
            if req_id in self._trace_loads:
                self._trace_loads.discard(req_id)
                _trace_req(
                    "prefill_sched",
                    req_id,
                    step=self._trace_step,
                    attempt=self._trace_attempts.get(req_id, 0),
                    dp_rank=self._dp_rank,
                    tokens=scheduler_output.num_scheduled_tokens.get(req_id, 0),
                )
        _emit_trace(
            f"STEP-TRACE step={self._trace_step} {_clock_fields()} "
            f"new={len(scheduler_output.scheduled_new_reqs)} cached={len(cached_req_ids)} "
            f"tokens={scheduler_output.total_num_scheduled_tokens} "
            f"loading={len(self._trace_loads)} dp_rank={self._dp_rank}"
        )

    def request_finished(
        self,
        request: Request,
        block_ids: list[int],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Transfer block ownership to the worker for write-behind stores."""
        self._prefix_waits.pop(request.request_id, None)
        self._end_load(request.request_id)
        self._forget_load_history(request)
        self._request_hashes.pop(request.request_id, None)
        self._store_lookups.pop(request.request_id, None)
        self._trace_loads.discard(request.request_id)
        self._trace_budget_waits.discard(request.request_id)
        self._trace_attempts.pop(request.request_id, None)
        if request.request_id in self._awaiting_async_load_recv:
            # vLLM retains these blocks until the receive completes.
            # Claiming send ownership too produces a second free.
            self._recv_only_finished_req_ids.add(request.request_id)
            return False, None
        return self._write_behind, None


# ============================================================================
# Worker-side implementation
# ============================================================================


class MaruWorkerConnector:
    """Worker-side: transfers GPU KV chunks to/from the selected memory backend."""

    _timing = False
    _trace_poller: _TracePoller | None = None
    _trace_fwd: _StepTiming | None = None
    _dp_rank = 0
    _node_mode = False
    _async_load = False
    # Why the worker stopped (an unconfirmed GPU copy); None while it runs
    _stopped: str | None = None
    # Read by the layout paths; a worker built with __new__ knows no layout
    # and no block count.
    _cache_config: Any = None
    _cache_layout: str | None = None
    _num_blocks: int | None = None
    # A worker built with __new__ holds all KV, as at TP=1, of a model
    # without MLA.
    _kv_shard: KVShard = WHOLE_MODEL
    _state_shard: KVShard = WHOLE_MODEL
    _layout_suffix = ""
    _use_mla = False
    _kv_planes = 2
    # With DSpark a single-group model also stores from wait_for_save: the
    # layers that did not call save_kv_layer in the step (stores_after_forward).
    _store_after_forward = False

    def __init__(
        self,
        block_size: int,
        kv_chunk_tokens: int,
        extra_config: dict[str, Any],
        num_kv_heads: int | None = None,
        head_size: int | None = None,
        kv_groups: list[KVGroup] | None = None,
        cache_config: Any = None,
        kv_shard: KVShard = WHOLE_MODEL,
        state_shard: KVShard = WHOLE_MODEL,
        use_mla: bool = False,
        num_blocks: int | None = None,
        dp_rank: int = 0,
        store_after_forward: bool = False,
        layout_suffix: str = "",
        node_specs: tuple | None = None,
    ):
        _validate_async_loading(bool(_get_knob(extra_config, "maru_async_load")))
        self._block_size = block_size
        self._kv_chunk_tokens = kv_chunk_tokens
        self._extra_config = extra_config
        self._kv_groups = list(kv_groups or ())
        self._node_specs = node_specs
        self._base_namespace = extra_config.get("maru_cache_namespace")
        self._registered_format: str | None = None
        self.reports_registered_format = False
        self._multi_group = len(self._kv_groups) > 1
        # With several groups, register_kv_caches fills this instead of the
        # single-group fields (_num_layers, _kv_layout), which stay unset.
        self._group_caches: list[GroupCache] = []
        # Kernel ctx per attention group id; None = per-layer gather/scatter.
        self._group_kernels: dict[int, tuple | None] = {}
        _validate_storage_config(extra_config)
        self._node_mode = _is_node(extra_config)
        # Layout cross-checks. Optional; without them detection still verifies
        # block_size, but cannot separate the two rank-4 fused orders.
        self._num_kv_heads = num_kv_heads
        self._head_size = head_size
        # vLLM's block count, when it hands over its KV cache config: a tensor
        # in kernel blocks must hold the same number of them for every block.
        self._num_blocks = num_blocks
        # Where vLLM 0.29+ records the KV cache layout it resolved; read in
        # register_kv_caches into _cache_layout (see _vllm_kv_cache_layout).
        self._cache_config = cache_config
        self._cache_layout: str | None = None
        # The KV heads this rank holds (all of them at TP=1), named in the
        # keys of every attention group, and its part of each Mamba-type
        # state. _slice() picks one per group. A rank that is not a slice's
        # writer only loads it.
        self._layout_suffix = layout_suffix
        self._kv_shard = kv_shard
        self._state_shard = state_shard
        # This worker's tensor-parallel rank (0 at TP=1). The worker-side
        # trace lines end with it: every rank loads its own slice of a request.
        self._dp_rank = dp_rank
        # An MLA model's paged KV is one latent per token, which a chunkwise
        # slab holds as one plane where K and V take two. Taken from the
        # model config: an async load can run before the first forward, with
        # no attention metadata to tell MLA by.
        self._use_mla = use_mla
        self._kv_planes = 1 if use_mla else 2
        self._handler = None
        self._kv_caches: dict[str, torch.Tensor] = {}
        # TODO: _stored_keys grows unbounded: memory growth in long-running
        # deployments (num_chunks × num_layers keys).
        self._stored_keys: set[str] = set()
        # Keys a store skipped this step because _stored_keys holds them. The
        # set does not learn of an object another client deleted (or
        # MaruServer evicted), so these are checked with MaruServer after the
        # step (confirm_skipped_stores).
        self._skipped_as_stored: set[str] = set()
        # Track per-chunk layer completion for writing _DONE markers.
        # chunk_base_key -> set of stored layer indices
        self._chunk_layer_progress: dict[str, set[int]] = {}
        self._num_layers: int = 0
        # Resolved once in register_kv_caches; None when the layout is not
        # recognized, which keeps every caller on its existing fallback.
        self._kv_layout: KVLayout | None = None
        self._load_stream: torch.cuda.Stream | None = None
        self._load_stream_device: torch.device | None = None
        # layer_name -> events to wait on before that layer's compute. A
        # list because pre-issued requests each contribute their own event.
        self._layer_load_events: dict[str, list[torch.cuda.Event]] = {}
        self._effective_page_size_bytes: int | None = None
        # Keep mmap-backed MemoryInfo and pinned/device slot mappings alive
        # while their queued H2D copies may still read them: one (event, refs)
        # entry per scheduled batch, with the event recorded after the batch's
        # last copy. Entries are released only once the event has completed —
        # under vLLM async scheduling the next step's start_load_kv can run
        # while the previous step's copies are still queued on _load_stream,
        # so a time-based clear would free memory those copies still read
        # (the CXL mmap views are outside every CUDA allocator's tracking).
        self._active_load_refs: list[tuple[torch.cuda.Event, list[Any]]] = []
        # Async (between-step) loads in flight: req_id -> completion event
        # on the load stream, plus refs keeping mmap/GPU buffers alive until
        # completion is observed via get_finished_loading(). _async_load_done
        # collects synchronously finished (CPU fallback) or failed requests;
        # _failed_load_blocks feeds get_block_ids_with_load_errors so vLLM
        # recomputes instead of consuming unloaded KV. The failed async
        # loads of a model with several groups go to _failed_recv_req_ids
        # instead (see _report_failed_load).
        self._async_load_events: dict[str, torch.cuda.Event] = {}
        self._async_load_refs: dict[str, list[Any]] = {}
        self._async_load_done: set[str] = set()
        # maru_node async loads whose batches are still copying: req_id ->
        # (request, its (event, refs, range to recompute) batches oldest
        # first, its chunk keys, batch count). Refs include reads and tensors.
        # Each batch's reads go back once
        # its event completed, and the request is reported after its last one
        # (_settle_copying_async_loads).
        self._copying_async_loads: dict[
            str,
            tuple[MaruReqMeta, deque[tuple[Any, list[Any], Any]], list[str], int],
        ] = {}
        # maru_node loads whose last READ is in flight, oldest first (loader
        # thread only), and the loader jobs queued or running
        # (_submit_load_job): a load is left in flight only while another
        # job follows, and the last job takes what is left.
        self._node_reads: deque[_NodeRead] = deque()
        # Submit can run the job on this thread before returning.
        self._loader_jobs_lock = threading.RLock()
        self._loader_jobs = 0
        self._recv_only_finished_req_ids: set[str] = set()
        self._failed_load_blocks: set[int] = set()
        self._failed_recv_req_ids: set[str] = set()
        # Requests whose load failed in the step they compute in: a sync
        # load, or the layerwise-overlap activation of an async one. The
        # forward computes them over blocks the load never filled (a
        # single-group cxl load does not even report the failure, #110), so
        # none of their KV is stored until they finish or are preempted:
        # registered keys are never replaced.
        self._unsound_kv_req_ids: set[str] = set()
        # Loads the background thread has taken but not yet accounted for, and
        # those among them whose request was abandoned meanwhile. A request
        # aborted during its async load keeps its blocks until this connector reports
        # its load complete; these two sets are what let that report wait for
        # copies queued after the abort was seen.
        self._inflight_async_load_req_ids: set[str] = set()
        self._abandoned_req_ids: set[str] = set()
        # The loader and engine threads share load events, completion
        # reports and failures under this lock.
        self._async_load_lock = threading.Lock()
        # A successful remote load already found these full chunks in its
        # pool. Skip their write-behind copies for this request only. Keep
        # the load metadata identity so an abandoned/replaced load cannot
        # publish a late result into another request's state.
        self._loaded_request_keys: dict[str, tuple[MaruReqMeta, set[str]]] = {}
        self._async_load_executor: ThreadPoolExecutor | None = None
        self._async_load_stream: torch.cuda.Stream | None = None
        self._async_load_stream_device: torch.device | None = None
        # Optional admission window: cap request loads enqueued on the
        # async-load stream but not yet complete. Slot mappings are pinned
        # before asynchronous H2D, so the default submit-all path no longer
        # triggers the pageable-copy driver stall. A positive value keeps the
        # previous request-level backpressure available as a fallback guard.
        self._load_admission_window = int(
            extra_config.get("maru_load_admission_window", 0)
        )
        # Device slabs a load without a placement kernel copies ahead of its
        # injects, per consumer stream (see _CopyAhead); 0 copies each slab
        # in line, as before.
        self._load_copy_ahead = int(extra_config.get("maru_load_copy_ahead", 2))
        if self._load_copy_ahead < 0:
            raise ValueError("maru_load_copy_ahead must be 0 or more")
        self._load_read_depth = int(extra_config.get("maru_load_read_depth", 2))
        if self._load_read_depth < 1:
            raise ValueError("maru_load_read_depth must be 1 or more")
        self._copy_ahead: dict[tuple[torch.device, int, int], _CopyAhead] = {}
        self._copy_ahead_lock = threading.Lock()
        # Overlap loads whose off-thread copy issue failed: the loader thread
        # resolved the RPC/mmap metadata and the resumed forward consumes
        # these entries layer-by-layer on _load_stream. The retained views are
        # a flat per-chunk list of chunkwise slabs, or (under
        # maru_use_layerwise) a dict keyed by true layer index.
        self._async_layerwise_loads: dict[
            str,
            tuple[MaruReqMeta, int, torch.Tensor, list[Any] | dict[int, list[Any]]],
        ] = {}
        # Per-layer copies queued by the loader thread while the request was
        # waiting for its async load; the resumed forward waits on these
        # instead of issuing anything. req_id -> {layer_name: event}.
        self._async_layerwise_events: dict[str, dict[str, torch.cuda.Event]] = {}
        self._layerwise_streams: list[torch.cuda.Stream] = []
        self._layerwise_stream_device: torch.device | None = None
        self._layerwise_stream_rr = 0
        # Last non-None attention metadata; async loads run between steps
        # (possibly with no forward pass) and reuse it for layout dispatch.
        self._last_attn_metadata: Any = None
        # Resolved lazily by _packed_load_kernel_ctx / _packed_store_kernel_ctx
        # for the maru_kv_ops placement kernels on the packed path.
        self._kv_ops: Any = None

        # P6: storage granularity. Default (off) packs all layers of a chunk
        # into one CXL object with one key — matching LMCache use_layerwise=
        # False — so a request resolves num_chunks keys instead of
        # num_chunks x num_layers. Layerwise=True keeps the per-(chunk,layer)
        # objects. The overlap path below works under either format.
        self._use_layerwise = bool(extra_config.get("maru_use_layerwise", False))
        # With DSpark a single-group model also stores in wait_for_save,
        # which vLLM calls after the drafter: DSpark's draft layers are
        # registered beside the target's, but vLLM's V2 model runner replays
        # the draft step as a full CUDA graph, which calls no save_kv_layer.
        # The target's layers store from their calls as usual, and
        # wait_for_save stores the layers that made none, without which a
        # chunk would never be complete.
        self._store_after_forward = store_after_forward and not self._multi_group
        async_load = bool(_get_knob(extra_config, "maru_async_load"))
        self._async_load = async_load
        overlap_requested = bool(
            _get_knob(extra_config, "maru_overlap_load_with_compute")
        )
        self._layerwise_overlap = bool(
            overlap_requested and async_load and not self._multi_group
        )
        if overlap_requested and not async_load:
            logger.warning(
                "Maru layerwise overlap requires maru_async_load=true; disabling it"
            )
        self._release_after = _parse_release_after(
            _get_knob(
                extra_config,
                "maru_overlap_release_after_layers",
                _LAYERWISE_RELEASE_AFTER_LAYERS,
            )
        )
        if (
            not self._layerwise_overlap
            and self._release_after != _LAYERWISE_RELEASE_AFTER_LAYERS
        ):
            # Inert on its own, so say so — a sweep would otherwise look broken.
            logger.warning(
                "maru_overlap_release_after_layers=%d has no effect without "
                "maru_overlap_load_with_compute; ignoring it",
                self._release_after,
            )
        # Packed store accumulates a chunk's per-layer slices across the
        # per-layer save_kv_layer calls of one step: base_key -> (handle,
        # layers_written). Registered once when all layers are present.
        # (Fallback path only — the kernel store writes whole slabs at once.)
        self._pending_slabs: dict[str, tuple[Any, set[int]]] = {}
        # Slab handles a step-boundary sweep could not free because the
        # handler was down. Retried by the next sweep; kept out of
        # _pending_slabs so no later layer resumes writing into them.
        self._orphan_slab_handles: list[Any] = []
        # Chunks whose slab could not be allocated or filled in this
        # step (staging full); the remaining layers skip them instead of
        # allocating a slab that can never complete. Cleared every step.
        self._skipped_slabs: set[str] = set()
        self._last_skip_warning = 0.0
        self._last_drop_warning = 0.0
        # Coalesced packed store: multi_layer_kv_transfer ctx built from the
        # registered KV caches, cached because the pointer table is static.
        # None = unresolved, False = kernel unusable (per-layer fallback).
        self._store_kernel_ctx: tuple | None = None
        self._store_kernel_unusable = False
        # Packed load args for loader threads, keyed by the KV caches' device
        # and layer pointers; the pointer table is uploaded once (see
        # ``_loader_kernel_ctx``).
        self._loader_kernel_cache: tuple | None = None
        # Distinct layer indices whose save_kv_layer call was seen this step;
        # the kernel store dispatches when the set completes (order-agnostic).
        self._store_layers_seen: set[int] = set()
        # With DSpark, the layers whose save_kv_layer call was seen this
        # step; wait_for_save stores the others (stores_after_forward).
        self._saved_layers: set[str] = set()
        # Dedicated stream for the kernel store's per-chunk D2H transfers.
        self._store_stream: torch.cuda.Stream | None = None
        self._store_stream_device: torch.device | None = None
        # Synchronous kernel stores use their own stream: with several groups
        # a step can store some groups synchronously while write-behind copies
        # of others are queued, and syncing must not wait for those.
        self._sync_store_stream: torch.cuda.Stream | None = None
        self._sync_store_stream_device: torch.device | None = None
        # Opt-in packed-store write-behind. After the forward, the engine thread
        # queues a short GPU gather plus copy-engine D2H on a dedicated stream;
        # a background thread waits for its event and registers the ready keys.
        # All state below is protected by _store_lock because the engine and
        # completion thread both update key/request lifetimes.
        self._write_behind = bool(_get_knob(extra_config, "maru_async_store"))
        self._store_executor: ThreadPoolExecutor | None = None
        self._store_lock = threading.Lock()
        self._pending_store_keys: set[str] = set()
        self._store_key_waiters: dict[str, set[str]] = {}
        self._request_pending_store_keys: dict[str, set[str]] = {}
        self._finished_store_requests: set[str] = set()
        # maru_node write-behind: device bytes of chunks waiting for credit
        # (on the maru-credit-wait thread); whether a wait timed out, so
        # chunks without credit are skipped until some comes again; and
        # whether shutdown started, so nothing waits any more
        self._credit_wait_lock = threading.Lock()
        self._credit_wait_bytes = 0
        self._credit_drought = False
        self._stores_closing = False
        self._credit_executor: ThreadPoolExecutor | None = None
        # maru_node: stores MaruServer has not answered yet, each until its
        # answer is handled (a chunk's marker is sent from there)
        self._node_store_futures: set[Future] = set()
        self._node_stores_done = threading.Condition(self._store_lock)
        # maru_node layerwise: a step's chunks whose layers are coming in,
        # base_key -> (reserved _DONE marker page, {layer: (key, handle)})
        self._pending_layer_objects: dict[
            str, tuple[Any, dict[int, tuple[str, Any]]]
        ] = {}
        self._store_staging: torch.Tensor | None = None
        self._stopped = None
        self._stop_lock = threading.Lock()
        # save_kv_layer runs inside the model forward. In write-behind mode it
        # records completed packed-store batches here; get_finished() launches
        # them after the forward has produced its output.
        self._queued_store_batches: list[tuple[tuple, MaruConnectorMetadata]] = []
        # CXL page size (bytes) auto-derived from the registered KV caches so a
        # single (chunk x layer) object exactly fills one page instead of
        # rounding up into the larger default page (~4x space waste). Set in
        # register_kv_caches; consumed by _ensure_handler. None -> keep the
        # configured/default page size.
        self._page_size_bytes: int | None = None

        # Backoff timer to avoid reconnect storms when server is down.
        self._handler_retry_after: float = 0.0
        self._handler_failures = 0
        # maru_node: the handler, created once, until it is connected; and
        # whether the node refused it after startup
        self._node_handler: Any = None
        self._node_refused = False
        self._refused_handler_close: threading.Thread | None = None

        # Opt-in per-request phase timing (diagnostics only).
        self._timing = bool(extra_config.get("maru_log_timing", False))
        # maru_log_timing request trace: the poller that stamps GPU
        # completion, the start event and byte count of each load whose
        # copies are queued but not yet handed to the poller, and the forward
        # traced in this step.
        self._trace_poller = (
            _TracePoller(
                self._state_shard.part,
                self._state_shard.parts,
                dp_rank,
                on_error=self._trace_error,
            )
            if self._timing
            else None
        )
        self._trace_wstep = 0
        self._trace_fwd: _StepTiming | None = None
        self._trace_attempts: dict[str, int] = {}
        self._trace_failed: set[tuple[str, int]] = set()
        self._trace_step = 0

    def _ensure_handler(self):
        if self._handler is not None:
            return
        if self._node_mode:
            self._take_node_handler()
            return
        if time.monotonic() < self._handler_retry_after:
            return
        try:
            extra_config = self._extra_config
            # Auto-size the CXL page to the KV object so a 1 MiB object does not
            # occupy the larger default page. An explicit maru_chunk_size in
            # extra_config always wins (deployer override).
            if (
                self._page_size_bytes is not None
                and "maru_chunk_size" not in extra_config
            ):
                extra_config = {
                    **extra_config,
                    "maru_chunk_size": self._page_size_bytes,
                }
            self._effective_page_size_bytes = _parse_size(
                extra_config.get("maru_chunk_size", 4 * 1024 * 1024)
            )
            if self._stores_anything():
                self._handler = _create_maru_handler(extra_config)
            else:
                # A rank that stores nothing only maps other ranks' pages to
                # load them, so it takes one page (xcena-dev/maru#132).
                self._handler = _create_maru_handler(
                    extra_config, pool_size_override=self._effective_page_size_bytes
                )
            self._handler_failures = 0
        except Exception as exc:
            self._handler_retry_after = time.monotonic() + 5.0
            self._handler_failures += 1
            if self._handler_failures % _HANDLER_FAILURES_BEFORE_ERROR == 0:
                # A refusal that does not heal (two engines with one
                # maru_engine_id, a pool that stays full) looks the same.
                logger.error(
                    "Worker MaruHandler creation failed %d times in a row; the "
                    "engine serves without the cache. Check that maru_engine_id "
                    "is unique and that the pool has room for maru_pool_size: %s",
                    self._handler_failures,
                    exc,
                )
            else:
                logger.warning(
                    "Worker MaruHandler creation failed, backing off 5s: %s", exc
                )

    def _take_node_handler(self, wait: bool = False) -> None:
        """Create the node handler once and use it once connected.

        It connects in the background, so no load or store waits for the
        node or MaruServer: until it is connected loads fail and stores are
        skipped. ``wait`` (startup) waits for it, raises the node's refusal
        and readies the read threads; a later refusal turns the cache off for
        this worker.
        """
        from maru_handler.client import AttachRefusedError

        if self._node_specs is not None and self._registered_format is None:
            return
        if self._node_refused:
            return
        handler = self._node_handler
        if handler is None:
            handler = self._node_handler = self._create_node_worker_handler()
        if wait:
            ready = _wait_node_handler(
                handler, "worker", extra_config=self._extra_config
            )
        else:
            try:
                ready = _node_handler_ready(handler, self._extra_config)
            except AttachRefusedError as e:
                self._node_refused = True
                self._node_handler = None
                self._refused_handler_close = threading.Thread(
                    target=handler.close, name="maru-refused-close", daemon=True
                )
                self._refused_handler_close.start()
                logger.error(
                    "Maru refused this worker (%s); it serves without the cache",
                    e,
                )
                return
        if ready:
            self._handler = handler
        if wait:
            self._prepare_node_reads(handler)

    def _prepare_node_reads(self, handler: Any) -> None:
        """Connect each read thread's Catalog socket before serving requests."""

        def prepare() -> None:
            try:
                handler.prepare_read_thread()
            except Exception as e:
                logger.debug("Maru: a read thread is not ready yet: %s", e)

        prepare()
        if not self._async_load:
            return
        if self._async_load_executor is None:
            self._async_load_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="maru-async-load"
            )
        self._async_load_executor.submit(prepare)

    def _create_node_worker_handler(self) -> Any:
        """The worker's MaruHandler on the node: it attaches with the object
        size (the node refuses one larger than its page) and asks no credit
        when this rank stores nothing."""
        object_bytes = self._page_size_bytes or 4 * 1024 * 1024
        self._effective_page_size_bytes = object_bytes
        if self._multi_group:
            layout = "KV_GROUPS-v1"
        else:
            layout = "KV_LAYER-v1" if self._use_layerwise else "KV_2LTD-v1"
        return _create_maru_handler(
            {
                **self._extra_config,
                "_maru_object_bytes": object_bytes,
                "_maru_storage_schema": layout,
                "_maru_step_objects": self._step_objects(),
            },
            load_only=not self._stores_anything(),
        )

    def _step_objects(self) -> int:
        """Store objects per step, including a full prompt for write-behind."""
        if not self._stores_anything():
            return 0
        tokens = int(self._extra_config.get("_maru_step_tokens", 0))
        seqs = int(self._extra_config.get("_maru_step_seqs", 0))
        chunks = _step_chunk_bound(tokens, seqs, self._kv_chunk_tokens)
        full_chunks = chunks
        if self._write_behind and not self._use_layerwise:
            prompt = int(self._extra_config.get("_maru_max_model_len", 0))
            full_chunks = max(chunks, prompt // self._kv_chunk_tokens)
        if self._multi_group:
            objects = 0
            for group in self._kv_groups:
                if group.kind == GROUP_SKIP or not self._stores(group):
                    continue
                if group.kind == GROUP_MAMBA:
                    objects += min(seqs, tokens) if seqs > 0 else tokens
                else:
                    count = full_chunks if group.kind == GROUP_FULL else chunks
                    objects += count * self._group_chunk_pages(
                        group, len(group.layer_names)
                    )
            return objects
        if self._use_layerwise:
            return chunks * (self._num_layers + 1)
        return full_chunks

    def _group_chunk_pages(self, group: KVGroup, layers: int) -> int:
        """Pages per stored chunk, including an MLA layerwise marker."""
        return layers + 1 if self._use_layerwise and group.kind == GROUP_MLA else 1

    def register_kv_caches(
        self,
        kv_caches: dict[str, torch.Tensor],
        layers: dict[str, Any] | None = None,
    ):
        """Take vLLM's KV cache tensors (and, for several groups, its layers).

        Args:
            kv_caches: Each layer's KV cache, by layer name.
            layers: The model's layers by name (vLLM's static forward
                context), used to pick a kernel per KV cache group.
        """
        if not self._node_mode:
            validate_cxl_fp8_encoding(
                kv_caches, layers, getattr(self._cache_config, "cache_dtype", None)
            )
        self._kv_caches = kv_caches
        if self._multi_group:
            self._register_group_caches(kv_caches, layers)
            self._connect_eagerly(kv_caches, layers)
            return
        self._num_layers = len(kv_caches)
        if self._kv_shard.splits_layers:
            self._check_stage_layers(kv_caches)
        self._kv_layout = self._resolve_kv_layout(kv_caches)
        # Derive the CXL page size from the model's KV geometry so each
        # (chunk x layer) object fills exactly one page (no page-rounding waste).
        # Runs before the first _ensure_handler (start_load_kv / save_kv_layer),
        # so both the retrieve and store paths get the right page size.
        # Packed (default): one CXL object holds all layers of a chunk, so the
        # page is num_layers x the per-(chunk,layer) size.
        per_layer = self._chunk_object_bytes()
        if per_layer is not None and not self._use_layerwise and self._num_layers > 0:
            self._page_size_bytes = per_layer * self._num_layers
        else:
            self._page_size_bytes = per_layer
        logger.info(
            "MaruWorkerConnector: registered %d KV cache layers "
            "(auto CXL page size: %s bytes)",
            len(kv_caches),
            self._page_size_bytes if self._page_size_bytes is not None else "default",
        )
        self._connect_eagerly(kv_caches, layers)

    def _register_group_caches(
        self, kv_caches: dict[str, Any], layers: dict[str, Any] | None
    ) -> None:
        """Map registered tensors onto the KV cache groups and size the page.

        Every (chunk, group) object fits one CXL page: the page is the
        largest group object, so a group with fewer layers leaves the rest
        of its page empty, as vLLM leaves its padding layers on the GPU.
        Each attention group's kernel is decided here from its backend, so
        the first load already uses it.
        """
        self._cache_layout = _vllm_kv_cache_layout(self._cache_config)
        self._group_caches = group_caches(
            self._kv_groups,
            kv_caches,
            kv_layout=self._cache_layout,
            num_kv_heads=self._num_kv_heads,
            head_size=self._head_size,
            num_blocks=self._num_blocks,
        )
        if self._use_layerwise:
            # One object per (chunk, layer) of an MLA group, the only kind
            # several groups store in this format.
            self._page_size_bytes = max(
                c.group.stored_blocks(self._kv_chunk_tokens) * size
                for c in self._group_caches
                for _, size in c.spans
            )
        else:
            self._page_size_bytes = max(
                g.object_bytes(self._kv_chunk_tokens) for g in self._kv_groups
            )
        configured = self._extra_config.get("maru_chunk_size")
        if configured is not None and _parse_size(configured) < self._page_size_bytes:
            raise ValueError(
                f"maru_chunk_size {configured} cannot hold one (chunk, group) "
                f"object of {self._page_size_bytes} bytes"
            )
        self._group_kernels = {}
        for cache in self._group_caches:
            if cache.group.kind in (GROUP_MAMBA, GROUP_MLA):
                continue
            backend = attention_backend((layers or {}).get(cache.group.layer_names[0]))
            if backend is None or (self._node_mode and self._handler is None):
                # Decided at first use, from the attention metadata; on a
                # node path also once the handler says whether
                # its buffers are page-locked for the kernel.
                continue
            self._group_kernels[cache.group.group_id] = (
                None
                if _kernel_refused_by(backend, cache.layout)
                else self._build_group_kernel(cache, None)
            )
        logger.info(
            "MaruWorkerConnector: registered %d KV cache groups (%s); "
            "CXL page size %d bytes",
            len(self._group_caches),
            ", ".join(
                f"g{c.group.group_id} {c.group.kind} x{len(c.tensors)}"
                for c in self._group_caches
            ),
            self._page_size_bytes,
        )

    def _set_node_storage_format(self, kv_caches, layers) -> None:
        """Bind this worker's stored objects to their registered byte layouts."""
        formats = [
            registered_format(
                group,
                spec,
                kv_caches,
                multi_group=self._multi_group,
                cache_layout=self._cache_layout,
                fp8_encoding=self._extra_config.get("_maru_fp8_encoding"),
                num_blocks=self._num_blocks,
                use_mla=self._use_mla,
                layout_for=self._layout_for,
                layers=layers,
                instance=self._extra_config.get("_maru_vllm_instance"),
                slice_heads=1 if self._use_mla else self._num_kv_heads,
            )
            for group, spec in zip(
                self._kv_groups or [None], self._node_specs or [None], strict=True
            )
        ]
        registration = format_digest(formats)
        if (
            self._registered_format is not None
            and registration != self._registered_format
        ):
            raise ValueError("Maru: registered node KV format changed")
        self._registered_format = registration
        if self._multi_group:
            self._kv_groups = [
                replace(g, node_format_suffix=group_suffix(g, spec, fmt))
                for g, spec, fmt in zip(
                    self._kv_groups, self._node_specs, formats, strict=True
                )
            ]
            self._group_caches = [
                replace(cache, group=self._kv_groups[cache.group.group_id])
                for cache in self._group_caches
            ]
        else:
            if self._kv_shard.splits_layers:
                # As the namespace digest: not this stage's layer names
                formats = [stage_formats(formats[0], 2)]
            self.reports_registered_format = formats[0] is not None
            self._extra_config["maru_cache_namespace"] = (
                format_digest((self._base_namespace, formats))
                if self.reports_registered_format
                else self._base_namespace
            )

    def _connect_eagerly(self, kv_caches: dict[str, Any], layers: dict | None) -> None:
        """Connect to Maru now that the page size is known."""
        # Connecting the worker eagerly is a performance requirement, not just
        # an initialization preference.  For a large CXL pool connect() maps,
        # prefaults, and CUDA-registers the owned region; a 200 GiB pool takes
        # several seconds.  Deferring that work to the first save_kv_layer()
        # puts it directly on the first populate request's TTFT critical path
        # (and stalls the whole first inflight wave).  register_kv_caches runs
        # during engine startup, after the model reveals the packed page size,
        # so it is the earliest safe point to pay this one-time cost.
        #
        # _ensure_handler remains best-effort. If this eager attempt fails,
        # clear its backoff so the first real load/store keeps the pre-existing
        # immediate retry behavior once MaruServer becomes ready.
        if kv_caches and self._node_mode:
            if self._node_specs is not None:
                self._set_node_storage_format(kv_caches, layers)
            self._take_node_handler(wait=True)
        elif kv_caches:
            self._ensure_handler()
            if self._handler is None:
                self._handler_retry_after = 0.0

    def _build_slot_mapping(
        self, block_ids: list[int], num_tokens: int
    ) -> torch.Tensor:
        """Build slot mapping from block IDs and token count."""
        block_ids_t = torch.tensor(block_ids)
        num_blocks = block_ids_t.shape[0]
        offsets = torch.arange(0, self._block_size)
        slot_mapping = (
            offsets.reshape((1, self._block_size))
            + block_ids_t.reshape((num_blocks, 1)) * self._block_size
        )
        return slot_mapping.flatten()[:num_tokens]

    @staticmethod
    def _pin_slot_mapping_for_async_h2d(
        slot_mapping: torch.Tensor,
    ) -> torch.Tensor:
        """Return a page-locked CPU slot mapping for asynchronous H2D.

        Callers invoke this helper only after selecting a CUDA load path.
        Keeping the policy outside :meth:`_build_slot_mapping` leaves CPU
        fallbacks and store-only paths unchanged.
        """
        if slot_mapping.device.type != "cpu":
            raise ValueError("slot mapping for H2D must be a CPU tensor")
        if slot_mapping.is_pinned():
            return slot_mapping
        try:
            return slot_mapping.pin_memory()
        except Exception as e:
            # A host allocation before the caller's first copy: it fails as
            # on main, without stopping the worker
            raise MemoryError(f"could not pin a slot mapping: {e}") from e

    def start_load_kv(
        self,
        forward_context: ForwardContext,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Load KV caches from Maru CXL into GPU paged buffers.

        P1 (batch retrieve): all ``(layer x chunk)`` keys of a request are
        fetched with a single batched ``batch_retrieve`` (payload-bounded RPC
        chunks) instead of one RPC per ``(layer, chunk)``. This collapses
        ``num_layers x num_chunks`` single retrieves into a few batched
        calls; that per-op RPC round-trip dominated cache-hit TTFT/TPOT.

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished: vLLM must stop rather than compute into its blocks.
        """
        self._raise_if_stopped()
        self._start_loads(forward_context, metadata)
        self._raise_if_stopped()

    def _start_loads(
        self,
        forward_context: ForwardContext,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """start_load_kv's loads."""
        # Step boundary: per-step store state must not leak into this step,
        # even when this method bails out early below. A carried-over
        # _store_layers_seen would let a later step's packed store fire before
        # its last layers have written the paged cache (stale KV registered as
        # valid); an incomplete fallback slab can never complete once the step
        # that allocated it ended.
        #
        # With DSpark the step's store ends in wait_for_save instead, which
        # drops this state: vLLM 0.29+ makes this call after the forward when
        # the step has no sync load, between the target's save_kv_layer
        # calls and wait_for_save, which completes what they began.
        if not self._store_after_forward:
            self._store_layers_seen.clear()
            self._reclaim_stale_pending_slabs()
        self._trace_fwd = None
        if self._timing:
            self._trace_step = metadata.trace_step
            self._trace_attempts.update(metadata.trace_attempts)
            self._trace_attempts.update(
                (req.req_id, req.trace_attempt)
                for req in metadata.requests
                if not req.is_store
            )

        self._ensure_handler()
        if self._handler is None:
            self._abort_step_loads(metadata)
            return

        attn_metadata = forward_context.attn_metadata
        if attn_metadata is not None:
            self._last_attn_metadata = attn_metadata
        self._release_completed_load_refs()
        if self._multi_group:
            self._start_group_loads(metadata)
            return

        # Attention layers (name, GPU kv tensor, layer index), computed once for
        # this forward pass. Layer index uses the same derivation as the save
        # path so keys match (enumerate index can diverge when
        # no_compile_layers holds non-attention layers).
        layers: list[tuple[str, torch.Tensor, int]] = []
        for layer_name in forward_context.no_compile_layers:
            layer = forward_context.no_compile_layers[layer_name]
            kv_cache_attr = getattr(layer, "kv_cache", None)
            if kv_cache_attr is None:
                continue
            if isinstance(kv_cache_attr, (list, tuple)):
                virtual_engine = getattr(forward_context, "virtual_engine", 0)
                kv_cache_layer = kv_cache_attr[virtual_engine]
            else:
                kv_cache_layer = kv_cache_attr
            layers.append(
                (layer_name, kv_cache_layer, self._get_layer_index(layer_name))
            )
        if not layers:
            self._abort_step_loads(metadata)
            return

        prepared_requests: list[tuple[MaruReqMeta, int, torch.Tensor, list[Any]]] = []
        self._layer_load_events.clear()
        if metadata.layerwise_load_req_ids:
            # Requests whose copies the loader thread already queued hand over
            # their per-layer events; the rest are issued here as before.
            issue_here: set[str] = set()
            with self._async_load_lock:
                for req_id in metadata.layerwise_load_req_ids:
                    pre_issued = self._async_layerwise_events.pop(req_id, None)
                    if pre_issued is None:
                        issue_here.add(req_id)
                        continue
                    for layer_name, event in pre_issued.items():
                        self._layer_load_events.setdefault(layer_name, []).append(event)
            if issue_here:
                self._schedule_async_layerwise_loads(
                    layers,
                    issue_here,
                    attn_metadata,
                )
        if self._timing and self._layer_load_events:
            self._trace_forward_start()

        for req_meta in metadata.requests:
            if self._stopped is not None:
                break
            if req_meta.is_store:
                continue
            if req_meta.num_matched_chunks == 0:
                # A missing match at allocation time leaves zero chunks to
                # load. A request waiting for KV still needs a completion.
                self._handle_unavailable_kv(req_meta)
                continue

            # The loader can copy a chunkwise request as a whole or queue
            # per-layer copies for overlap. Handle other layouts and devices
            # on this thread.
            if (
                req_meta.async_load
                and (not self._use_layerwise or req_meta.layerwise_load)
                and self._try_submit_async_load(req_meta)
            ):
                continue
            if self._node_mode and not self._use_layerwise:
                self._load_leased_request(layers, req_meta, attn_metadata)
                continue

            chunk_keys = self._slice_chunk_keys(req_meta)
            num_chunks = min(req_meta.num_matched_chunks, len(chunk_keys))
            if num_chunks == 0:
                self._handle_unavailable_kv(req_meta)
                continue
            total_tokens = num_chunks * self._kv_chunk_tokens
            slot_mapping = self._build_slot_mapping(req_meta.block_ids, total_tokens)

            # Packed (default): one key per chunk (num_chunks keys). Layerwise:
            # one key per (chunk, layer), layer-major (num_chunks x num_layers).

            if self._node_mode:
                plan = self._node_load_plan(req_meta, chunk_keys[:num_chunks])
                if plan is None:
                    self._handle_unavailable_kv(req_meta)
                    continue
                chunk_keys, slot_mapping = plan
                num_chunks = len(chunk_keys)
            keys = _load_keys(chunk_keys, num_chunks, layers, self._use_layerwise)
            try:
                _t0 = time.monotonic()
                infos = self._batch_retrieve_all(keys)
                if self._timing:
                    _emit_timing(
                        f"retrieve batch {len(keys)} keys = "
                        f"{(time.monotonic() - _t0) * 1000:.2f} ms (req {req_meta.req_id})"
                    )
            except Exception as e:
                logger.error(
                    "Maru batch_retrieve failed for req %s: %s", req_meta.req_id, e
                )
                self._fail_load(req_meta, e)
                continue

            if len(infos) != len(keys):
                if self._node_mode:
                    self._release(infos)
                # A truncated response would otherwise shift every later
                # layer's objects by one position — silent wrong KV.
                logger.error(
                    "Maru retrieve returned %d infos for %d keys — "
                    "recompute for req %s",
                    len(infos),
                    len(keys),
                    req_meta.req_id,
                )
                self._fail_load(
                    req_meta, RuntimeError("retrieve response count mismatch")
                )
                continue

            # All-or-nothing: a miss (chunk evicted between the scheduler's
            # exists-check and this load) aborts the request's load so we never
            # inject a partially-populated (corrupt) KV cache — vLLM recomputes.
            miss = next((i for i, v in enumerate(infos) if v is None), -1)
            if miss >= 0:
                if self._node_mode:
                    # One line, with the reasons, from _fail_load
                    error: Exception = self._load_miss(
                        infos, "objects" if self._use_layerwise else "chunks"
                    )
                else:
                    logger.warning(
                        "Maru load miss: %s — aborting load for req %s (recompute)",
                        keys[miss],
                        req_meta.req_id,
                    )
                    error = RuntimeError(f"retrieved chunk missing: {keys[miss]}")
                if self._node_mode:
                    self._release(infos)
                self._fail_load(req_meta, error)
                continue

            # Packed (default): keep the per-chunk slab infos whole (num_chunks
            # infos). Layerwise: infos are already per-(layer,chunk).
            prepared_requests.append((req_meta, num_chunks, slot_mapping, infos))

        if not prepared_requests or self._kept_if_stopped(prepared_requests):
            return

        # Packed load: one large H2D per contiguous slab, freed per chunk (no
        # GPU-staging retention → no OOM at concurrency, unlike the reverted
        # v2 staging attempt), preserving slab contiguity instead of v1's
        # per-(layer,chunk) copies. See design note "P6 v2 시도 2".
        if not self._use_layerwise:
            _t0 = time.monotonic()
            self._load_packed(layers, prepared_requests, attn_metadata)
            if self._timing:
                _emit_timing(
                    f"packed-load wall {len(prepared_requests)} req = "
                    f"{(time.monotonic() - _t0) * 1000:.2f} ms"
                )
            return

        async_reqs = [e for e in prepared_requests if e[0].async_load]
        sync_reqs = [e for e in prepared_requests if not e[0].async_load]

        if async_reqs:
            self._schedule_async_loads(layers, async_reqs)

        if not sync_reqs:
            return
        if attn_metadata is None:
            # Sync loads always accompany a forward pass; without attention
            # metadata the layout dispatch cannot run.
            logger.error(
                "Maru: %d sync load(s) without attention metadata; skipping",
                len(sync_reqs),
            )
            for req_meta, *_ in sync_reqs:
                self._note_failed_sync_load(req_meta)
            self._release_reads([infos for *_, infos in sync_reqs])
            return

        taken = self._load_sync(layers, sync_reqs, attn_metadata)
        # Its copies are synchronous: the reads can go
        self._release_reads([infos for *_, infos in sync_reqs])

        for req_meta, num_chunks, _, _ in sync_reqs[:taken]:
            logger.info(
                "Maru: batch-loaded %d layers x %d chunks (%d tokens) for req %s",
                len(layers),
                num_chunks,
                num_chunks * self._kv_chunk_tokens,
                req_meta.req_id,
            )

    def _start_group_loads(self, metadata: MaruConnectorMetadata) -> None:
        """Load the hits of a model with several KV cache groups.

        Submit async loads to the loader thread when a CUDA device is
        available. Run the remaining loads here. Every group's objects must
        be in place before the request computes because Mamba layers have
        no per-layer load hook.
        """
        foreground_loads: list[MaruReqMeta] = []
        for req_meta in metadata.requests:
            if self._stopped is not None:
                return
            if req_meta.is_store:
                continue
            if req_meta.num_matched_chunks == 0:
                self._handle_unavailable_kv(req_meta)
                continue
            if req_meta.async_load and self._try_submit_group_load(req_meta):
                continue
            foreground_loads.append(req_meta)
        if not foreground_loads:
            return
        device = self._group_caches[0].tensors[0].device
        stream: torch.cuda.Stream | None = None
        stream_ctx: Any
        if device.type == "cuda" and torch.cuda.is_available():
            if self._load_stream is None or self._load_stream_device != device:
                self._load_stream = torch.cuda.Stream(device=device, priority=-1)
                self._load_stream_device = device
            stream = self._load_stream
            # After vLLM's own pre-forward work on the compute stream, which
            # copies each Mamba state into the block the step ends in.
            self._checked(stream.wait_stream, torch.cuda.current_stream(device))
            stream_ctx = torch.cuda.stream(stream)
        else:
            import contextlib

            stream_ctx = contextlib.nullcontext()
        retained: list[Any] = []
        # Reported only once the copies queued before them have ended
        failures: list[tuple[MaruReqMeta, Exception]] = []
        ready: list[str] = []
        try:
            with stream_ctx:
                for req_meta in foreground_loads:
                    if self._stopped is not None:
                        break
                    if self._node_mode:
                        loaded = self._load_group_leased(
                            req_meta, device, stream, offthread=False
                        )
                        if loaded is None:
                            continue
                        hit, count = loaded
                    else:
                        objects = self._retrieve_group_objects(req_meta)
                        if objects is None:
                            continue
                        retained.append(objects)
                        try:
                            self._place_group_objects(
                                req_meta, objects, device, stage=False, refs=retained
                            )
                        except Exception as e:
                            if self._stop_if_unconfirmed(
                                e, retained, req_id=req_meta.req_id
                            ):
                                break
                            failures.append((req_meta, e))
                            continue
                        hit, count = objects[0], len(objects[1])
                    if req_meta.async_load:
                        ready.append(req_meta.req_id)
                    logger.info(
                        "Maru: loaded %d objects (%d chunks) for req %s",
                        count,
                        hit,
                        req_meta.req_id,
                    )
        finally:
            # The forward reads these blocks next, and the CXL views in
            # `retained` must outlive the copies.
            if stream is not None:
                try:
                    stream.synchronize()
                except Exception as e:
                    if self._stop_if_unconfirmed(
                        e, retained, req_id=_req_ids(foreground_loads)
                    ):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    raise
        for req_meta, e in failures:
            self._fail_load(req_meta, e)
        if ready:
            with self._async_load_lock:
                self._async_load_done.update(ready)

    def _try_submit_group_load(self, req_meta: MaruReqMeta) -> bool:
        """Submit a request's async group load to the loader thread.

        Returns:
            False when there is no CUDA device; the caller loads synchronously.
        """
        device = self._group_caches[0].tensors[0].device
        if device.type != "cuda" or not torch.cuda.is_available():
            return False
        if self._async_load_executor is None:
            self._async_load_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="maru-async-load"
            )
        # The load must land after whatever vLLM already queued for these
        # blocks on the compute stream (copy-on-write copies of a partial
        # prefix hit, say), or that work would overwrite it.
        queued = torch.cuda.Event()
        self._checked(queued.record, torch.cuda.current_stream(device))
        with self._async_load_lock:
            self._inflight_async_load_req_ids.add(req_meta.req_id)
        self._submit_load_job(req_meta, self._group_load_job, req_meta, device, queued)
        return True

    def _submit_load_job(
        self, req_meta: MaruReqMeta, job: Callable[..., None], *args
    ) -> None:
        """Queue ``job`` on the loader thread, counted until it ends."""
        assert self._async_load_executor is not None
        try:
            # A running job must see the corrected count if submit fails.
            with self._loader_jobs_lock:
                self._loader_jobs += 1
                try:
                    self._async_load_executor.submit(
                        self._run_load_job, req_meta, job, *args
                    )
                except BaseException:
                    self._loader_jobs -= 1
                    raise
        except Exception as e:
            self._async_load_accounted(req_meta.req_id)
            self._fail_load(req_meta, e)

    def _run_load_job(
        self, req_meta: MaruReqMeta, job: Callable[..., None], *args
    ) -> None:
        """Run one loader job and settle pending reads after the last job."""
        try:
            job(*args)
        except Exception as e:
            if not self._stop_if_unconfirmed(e, req_id=req_meta.req_id):
                self._fail_load(req_meta, e)
        finally:
            if not any(f.req_meta is req_meta for f in self._node_reads):
                self._async_load_accounted(req_meta.req_id)
            with self._loader_jobs_lock:
                self._loader_jobs -= 1
                last = self._loader_jobs <= 0
            if last:
                self._finish_node_reads()

    def _group_load_job(
        self,
        req_meta: MaruReqMeta,
        device: torch.device,
        queued: torch.cuda.Event,
    ) -> None:
        """Retrieve and place a request's group objects on the loader thread.

        Copies run on the async-load stream after ``queued``, the compute
        stream's work at submission; ``get_finished_loading`` reports the
        request once its own event fires, and vLLM resumes it then. A
        node load waits for its copies here, batch by batch
        (``_load_group_leased``), and is reported once it returns; on
        maru_node its last batch is left copying instead, and the request is
        reported once its copies end (``_settle_copying_async_loads``).
        """
        refs: list[Any] = []
        try:
            objects = None
            if self._stopped is not None:
                return
            # The scheduler hinted this load; the memory side hears it starts
            # now, before the first read (a no-op without read promotes).
            promote = getattr(self._handler, "promote_read", None)
            if promote is not None:
                try:
                    promote(req_meta.req_id)
                except Exception:
                    logger.debug("Maru: read promote not queued", exc_info=True)
            if not self._node_mode:
                objects = self._retrieve_group_objects(req_meta)
                if objects is None:
                    return
            torch.cuda.set_device(device)
            if (
                self._async_load_stream is None
                or self._async_load_stream_device != device
            ):
                self._async_load_stream = torch.cuda.Stream(device=device, priority=-1)
                self._async_load_stream_device = device
            stream = self._async_load_stream
            if self._load_admission_window > 0:
                self._wait_for_load_admission(req_meta.req_id)
            if self._kept_if_stopped(objects):
                return
            stream.wait_event(queued)
            if objects is None:
                with torch.cuda.stream(stream):
                    loaded = self._load_group_leased(
                        req_meta, device, stream, offthread=True
                    )
                if loaded is not None and not self._node_mode:
                    with self._async_load_lock:
                        self._async_load_done.add(req_meta.req_id)
                    logger.info(
                        "Maru: async-loaded %d objects (%d chunks) for req %s",
                        loaded[1],
                        loaded[0],
                        req_meta.req_id,
                    )
                return
            with torch.cuda.stream(stream):
                self._place_group_objects(
                    req_meta, objects, device, stage=True, refs=refs
                )
                event = torch.cuda.Event()
                event.record(stream)
            with self._async_load_lock:
                self._async_load_events[req_meta.req_id] = event
                self._async_load_refs[req_meta.req_id] = [objects, refs]
            logger.info(
                "Maru: async-load scheduled %d objects (%d chunks) for req %s",
                len(objects[1]),
                objects[0],
                req_meta.req_id,
            )
        except Exception as e:
            if self._stop_if_unconfirmed(e, objects, refs, req_id=req_meta.req_id):
                return
            # Copies may be queued against the CXL views; drain them first.
            if self._async_load_stream is not None:
                self._drain_load_stream(
                    self._async_load_stream, objects, refs, req_id=req_meta.req_id
                )
            self._fail_load(req_meta, e)
        finally:
            with self._async_load_lock:
                self._inflight_async_load_req_ids.discard(req_meta.req_id)
                self._abandoned_req_ids.discard(req_meta.req_id)

    def _group_load_plan(
        self, req_meta: MaruReqMeta
    ) -> tuple[int, list[tuple[GroupCache, int, int | None]], list[str]] | None:
        """The objects the request's hit needs, and their keys.

        The scheduler's hit rule decides which: full attention and MLA
        groups every hit chunk, sliding window the chunks its window covers
        at the hit's end, Mamba the last hit chunk. Chunks wholly before
        ``load_start_token``, which vLLM's prefix cache already holds, are
        skipped. An MLA group in layerwise format has one object per layer
        of each chunk.

        Returns:
            ``(hit chunks, [(group, chunk index, layer)], keys)``, where
            layer is the layer's position in an MLA group stored layerwise
            and None otherwise; or None after reporting the failure.
        """
        ct = self._kv_chunk_tokens
        hit = min(req_meta.num_matched_chunks, len(req_meta.token_ids) // ct)
        if hit == 0:
            self._fail_load(req_meta, RuntimeError("no chunk to load"))
            return None
        first = req_meta.load_start_token // ct
        caches = {cache.group.group_id: cache for cache in self._group_caches}
        plan = [
            (caches[group.group_id], ci, layer)
            for group, ci, layer in _group_load_items(
                [cache.group for cache in self._group_caches],
                first,
                hit,
                ct,
                lambda g: (
                    len(caches[g.group_id].spans)
                    if self._use_layerwise and g.kind == GROUP_MLA
                    else 0
                ),
            )
        ]
        chunk_keys = {
            c.group.group_id: self._slice_chunk_keys(req_meta, c.group)
            for c in self._group_caches
        }
        keys = []
        for c, ci, layer in plan:
            key = c.group.object_key(chunk_keys[c.group.group_id][ci], ct)
            keys.append(key if layer is None else _chunk_layer_key(key, layer))
        return hit, plan, keys

    def _retrieve_group_objects(
        self, req_meta: MaruReqMeta
    ) -> tuple[int, list[tuple[GroupCache, int, int | None, Any]]] | None:
        """Fetch every object the request's hit needs, in one batch.

        The objects are those of ``_group_load_plan``. All or nothing: an
        object missing since the scheduler's lookup fails the load, and vLLM
        recomputes.

        Returns:
            ``(hit chunks, [(group, chunk index, layer, object info)])``, or
            None after reporting the failure.
        """
        planned = self._group_load_plan(req_meta)
        if planned is None:
            return None
        hit, plan, keys = planned
        try:
            infos = self._batch_retrieve_all(keys)
        except Exception as e:
            self._fail_load(req_meta, e)
            return None
        missing = len(keys) - sum(info is not None for info in infos)
        if len(infos) != len(keys) or missing:
            self._fail_load(
                req_meta,
                RuntimeError(f"{missing} of {len(keys)} objects missing"),
            )
            return None
        return hit, [
            (c, ci, layer, info)
            for (c, ci, layer), info in zip(plan, infos, strict=True)
        ]

    def _load_group_leased(
        self,
        req_meta: MaruReqMeta,
        device: torch.device,
        stream: torch.cuda.Stream | None,
        offthread: bool,
    ) -> tuple[int, int] | None:
        """Load a node request's objects in leased batches.

        A read lease holds its bytes until it
        is released, so each batch is placed on ``stream``, its copies are
        waited for, and its leases go back before the next batch is read. A
        batch takes at most the slots ``retrieve_capacity`` reports; on the
        loader thread (``offthread``) a load that finds none free waits
        briefly for one, and its slabs are staged on the device first (see
        ``_place_chunk``). All or nothing, as ``_retrieve_group_objects``: a
        batch that cannot be read or placed fails the request, and vLLM
        recomputes it over every block of the load. The leases of a batch
        whose copies cannot be waited for are kept, as a copy may still read
        them. On a maru_node loader thread the last batch is not waited for:
        the load is left copying (``_copying_async_loads``), and its reads go
        back and it is reported once its copies end
        (``_settle_copying_async_loads``); a batch
        short of slots first waits for the copying async loads' copies
        (``_free_async_load_slots``).

        Returns:
            ``(hit chunks, objects placed)``, or None after reporting the
            failure.
        """
        planned = self._group_load_plan(req_meta)
        if planned is None:
            return None
        hit, plan, keys = planned
        handler = self._handler
        assert handler is not None

        leave_copying = offthread and self._node_mode
        start = 0
        batches = 0
        while start < len(keys):
            if self._stopped is not None:
                return None
            if leave_copying:
                wanted = min(
                    self._leased_batch_size(handler, len(keys) - start, False),
                    len(keys) - start,
                )
                if not self._free_async_load_slots(handler, max(1, wanted)):
                    return None
            n = min(
                self._leased_batch_size(handler, len(keys) - start, offthread),
                len(keys) - start,
            )
            if n <= 0:
                self._fail_load(req_meta, RuntimeError("no staging slot free"))
                return None
            batch = slice(start, start + n)
            batches += 1
            infos: list[Any] = []
            refs: list[Any] = []
            event: Any = None
            try:
                infos = list(self._batch_retrieve_all(keys[batch]))
                if self._stopped is not None:
                    self._release(infos, handler)  # kept
                    return None
                missing = n - sum(info is not None for info in infos)
                if len(infos) != n or missing:
                    if self._node_mode and len(infos) == n:
                        raise self._load_miss(infos, "objects")
                    raise RuntimeError(f"{missing} of {n} objects missing")
                placed = list(zip(plan[batch], infos, strict=True))
                self._place_group_objects(
                    req_meta,
                    (
                        hit,
                        [(c, ci, layer, info) for (c, ci, layer), info in placed],
                    ),
                    device,
                    stage=offthread,
                    refs=refs,
                )
                if stream is not None:
                    if leave_copying and start + n == len(keys):
                        event = stream.record_event()
                    else:
                        stream.synchronize()
            except Exception as e:
                if self._stop_if_unconfirmed(e, infos, refs, req_id=req_meta.req_id):
                    return None
                if self._drain_load_stream(stream, infos, refs, req_id=req_meta.req_id):
                    self._release(infos, handler)
                self._fail_load(req_meta, e)
                return None
            if event is not None:
                ct = self._kv_chunk_tokens
                with self._async_load_lock:
                    self._copying_async_loads[req_meta.req_id] = (
                        req_meta,
                        deque([(event, [infos, refs], req_meta)]),
                        self._slice_chunk_keys(req_meta)[
                            req_meta.load_start_token // ct : hit
                        ],
                        batches,
                    )
                self._settle_copying_async_loads()
                break
            self._release(infos, handler)
            start += n
        return hit, len(keys)

    def _place_group_objects(
        self,
        req_meta: MaruReqMeta,
        objects: tuple[int, list[tuple[GroupCache, int, int | None, Any]]],
        device: torch.device,
        stage: bool,
        refs: list[Any],
    ) -> None:
        """Queue the copies of retrieved objects into the request's blocks.

        Runs on the caller's stream; the CXL views must outlive the copies.
        ``stage`` copies each slab to the device before the kernel places it,
        as an async load must (see ``_place_chunk``).
        """
        hit, placed = objects
        for cache, ci, layer, info in placed:
            block_ids = req_meta.group_block_ids[cache.group.group_id]
            if cache.group.kind == GROUP_MAMBA:
                self._place_state(cache, info, block_ids, req_meta, hit, device, refs)
            elif cache.group.kind == GROUP_MLA:
                self._place_group_blocks(
                    cache,
                    ci,
                    info,
                    block_ids,
                    req_meta.load_start_token,
                    device,
                    refs,
                    layer,
                )
            else:
                self._place_chunk(
                    cache,
                    ci,
                    info,
                    block_ids,
                    req_meta.load_start_token,
                    device,
                    stage,
                    refs,
                )

    def _place_chunk(
        self,
        cache: GroupCache,
        chunk: int,
        info: Any,
        block_ids: list[int],
        start: int,
        device: torch.device,
        stage: bool,
        refs: list[Any],
    ) -> None:
        """Write one attention-group slab into the chunk's blocks.

        Skips the positions before ``start``, which vLLM's prefix cache
        already holds (possibly shared with running requests), and those
        where vLLM gave the group no block (id 0: a sliding window holds only
        the hit's window). A chunk written whole goes through the kernel when
        the group has one. The kernel reads a pinned CXL slab in place for an
        sync load, which the step waits for anyway. An async load runs
        beside other requests' decode, so with ``stage`` the slab first goes
        to the device through the copy engine: reading CXL from the kernel
        would hold SMs for the whole read and stall that decode.
        """
        assert cache.layout is not None
        ct = self._kv_chunk_tokens
        per_chunk = ct // cache.group.block_size
        blocks = block_ids[chunk * per_chunk : (chunk + 1) * per_chunk]
        if len(blocks) < per_chunk:
            raise RuntimeError(
                f"group {cache.group.group_id} has {len(block_ids)} blocks, "
                f"too few for chunk {chunk}"
            )
        target = self._group_target(cache)
        slab_bytes = target.layer_bytes * target.num_layers
        slab_host = torch.frombuffer(info.view[:slab_bytes], dtype=target.dtype).view(
            2, target.num_layers, ct, -1
        )
        refs.extend([slab_host, cache.tensors])
        slots = self._build_slot_mapping(blocks, ct)
        keep = (torch.tensor(blocks).repeat_interleave(cache.group.block_size) != 0) & (
            torch.arange(chunk * ct, (chunk + 1) * ct) >= start
        )
        if not bool(keep.any()):
            return
        kernel = self._group_kernel(cache)
        if kernel is not None and bool(keep.all()):
            ops, ptrs, pbs, block_size, head_size, fmt = kernel
            refs.extend([slots, ptrs])
            src = slab_host
            if stage or not slab_host.is_pinned():
                src = slab_host.to(device, non_blocking=True)
            refs.append(src)
            slots_dev = slots.to(device, non_blocking=True)
            refs.append(slots_dev)
            ops.multi_layer_kv_transfer(
                src,
                ptrs,
                slots_dev,
                device,
                pbs,
                ops.TransferDirection.H2D,
                fmt,
                block_size=block_size,
                head_size=head_size,
            )
            return
        slab = slab_host.to(device, non_blocking=True)
        refs.extend([slab, slots])
        # Positions to write, picked by index on the host once: a boolean mask
        # on the device would wait for the GPU at every layer.
        rows: torch.Tensor | None = None
        if bool(keep.all()):
            slots_dev = slots.to(device, non_blocking=True)
        else:
            kept = keep.nonzero().squeeze(1)
            refs.append(kept)
            rows = kept.to(device, non_blocking=True)
            refs.append(rows)
            slots_host = slots[kept]
            refs.append(slots_host)
            slots_dev = slots_host.to(device, non_blocking=True)
        refs.append(slots_dev)
        for i, paged in enumerate(cache.tensors):
            kv = slab[:, i] if rows is None else slab[:, i].index_select(1, rows)
            refs.append(kv)
            _scatter_kv(paged, cache.layout, slots_dev, kv)

    def _place_state(
        self,
        cache: GroupCache,
        info: Any,
        block_ids: list[int],
        req_meta: MaruReqMeta,
        hit: int,
        device: torch.device,
        refs: list[Any],
    ) -> None:
        """Write a Mamba state object into the request's state blocks.

        The state goes to the block where the hit ends, which vLLM gives the
        request for its external tokens. A sync load also writes it to the
        block the step ends in: vLLM copied the (not yet loaded) state there
        before this load ran, and the forward reads it from there.
        """
        group = cache.group
        layers = len(cache.tensors)
        size = layers * group.slot_bytes
        host = torch.frombuffer(info.view[:size], dtype=torch.uint8)
        refs.extend([host, cache.tensors])
        src = host.to(device, non_blocking=True).view(layers, group.slot_bytes)[
            :, : group.state_bytes
        ]
        refs.append(src)
        positions = {hit * self._kv_chunk_tokens // group.block_size - 1}
        if req_meta.num_scheduled_tokens > 0:
            end = req_meta.num_computed_tokens + req_meta.num_scheduled_tokens
            positions.add((end - 1) // group.block_size)
        for position in sorted(positions):
            if position >= len(block_ids) or block_ids[position] == 0:
                raise RuntimeError(
                    f"group {group.group_id} has no block for the Mamba state at "
                    f"position {position}"
                )
            block = block_ids[position]
            for i, states in enumerate(cache.tensors):
                dst, source = states[block], src[i]
                refs.extend([dst, source])
                dst.copy_(source, non_blocking=True)

    def _place_group_blocks(
        self,
        cache: GroupCache,
        chunk: int,
        info: Any,
        block_ids: list[int],
        start: int,
        device: torch.device,
        refs: list[Any],
        layer: int | None = None,
    ) -> None:
        """Write an MLA group's object into the chunk's blocks.

        ``layer`` names the layer of a layerwise object; None for a chunkwise
        object, which holds every layer's bytes of each block. The object
        holds the chunk's last ``stored_blocks`` blocks. Skips the blocks
        before ``start``, which vLLM's prefix cache already holds (possibly
        shared with running requests), and for a sliding window the null
        blocks vLLM gives the tokens its window has left behind.

        Raises:
            RuntimeError: ``start`` falls inside a block, whose tokens from
                ``start`` on nothing would load; the object's size differs
                from the bytes this engine's blocks hold, as when an engine
                with another KV cache layout (GPU architecture or KV cache
                dtype) stored it under the same key; or the chunk lacks a
                block.
        """
        group = cache.group
        if start % group.block_size:
            raise RuntimeError(
                f"group {group.group_id}: the load starts at token {start}, "
                f"inside a {group.block_size}-token block"
            )
        (blocks,) = cache.tensors
        per = self._kv_chunk_tokens // group.block_size
        stored = group.stored_blocks(self._kv_chunk_tokens)
        offset, width = (
            (0, group.group_page_bytes) if layer is None else cache.spans[layer]
        )
        if info.view.nbytes != stored * width:
            raise RuntimeError(
                f"group {group.group_id}: the object holds {info.view.nbytes} "
                f"bytes, not the {stored * width} this engine's blocks hold; "
                "an engine with another KV cache layout stored it"
            )
        host = torch.frombuffer(info.view, dtype=torch.uint8)
        refs.extend([host, blocks])
        src = host.to(device, non_blocking=True).view(stored, width)
        refs.append(src)
        for j in range(stored):
            position = (chunk + 1) * per - stored + j
            if position * group.block_size < start:
                continue
            block = block_ids[position] if position < len(block_ids) else None
            if block == 0 and group.windowed:
                continue
            if not block:
                raise RuntimeError(
                    f"group {group.group_id} has no block at position {position}"
                )
            dst, source = blocks[block, offset : offset + width], src[j]
            refs.extend([dst, source])
            dst.copy_(source, non_blocking=True)

    def _try_submit_async_load(self, req_meta: MaruReqMeta) -> bool:
        """Hand an async load to the background loader thread.

        Returns:
            True when the load was submitted. False when the async path
            cannot run (KV caches not registered yet, non-CUDA or
            multi-device layout) — the caller then falls back to the
            synchronous packed load, which reports the request finished
            immediately.
        """
        if not self._kv_caches or self._num_layers <= 0:
            return False
        if not torch.cuda.is_available():
            return False
        devices = {kv.device for kv in self._kv_caches.values()}
        if len(devices) != 1:
            return False
        device = next(iter(devices))
        if device.type != "cuda":
            return False
        layers = [
            (name, kv_cache, self._get_layer_index(name))
            for name, kv_cache in self._kv_caches.items()
        ]
        if self._async_load_executor is None:
            self._async_load_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="maru-async-load"
            )
        # Marked before the job can run: until it queues its copies there is
        # nothing for handle_preemptions to drain, so an abort arriving in
        # that window is recorded against this id instead.
        with self._async_load_lock:
            self._inflight_async_load_req_ids.add(req_meta.req_id)
            if self._leased_load(req_meta):
                self._loaded_request_keys[req_meta.req_id] = (req_meta, set())
        if self._timing:
            self._trace_worker_req("retrieve_submit", req_meta.req_id)
        self._submit_load_job(req_meta, self._async_load_job, req_meta, layers, device)
        return True

    def _async_load_job(
        self,
        req_meta: MaruReqMeta,
        layers: list[tuple[str, torch.Tensor, int]],
        device: torch.device,
    ) -> None:
        """Prepare one request's KV on the loader thread.

        Runs on the async-load thread. The Maru RPC client serializes
        socket use internally, so retrieving here while the engine thread
        stores is safe. The default mode also performs H2D and records a CUDA
        event. With layerwise overlap, queue per-layer copies and report the
        load ready at the configured release layer. At TP=1 the resumed
        forward can issue the copies if the loader could not queue them.
        """
        refs: list[Any] = []  # what the queued copies use
        try:
            if self._stopped is not None:
                return
            if self._timing:
                self._trace_worker_req("job_start", req_meta.req_id)
            handler = self._handler
            if self._leased_load(req_meta):
                # Batches of leased staging slots: each batch is released once
                # its copies are done; the request resumes after the last one.
                if handler is None:
                    self._handle_unavailable_kv(req_meta)
                    return
                torch.cuda.set_device(device)
                if (
                    self._async_load_stream is None
                    or self._async_load_stream_device != device
                ):
                    self._async_load_stream = torch.cuda.Stream(
                        device=device, priority=-1
                    )
                    self._async_load_stream_device = device
                if self._node_mode and self._load_admission_window > 0:
                    wait_ms = self._wait_for_load_admission(req_meta.req_id)
                    if self._timing:
                        self._trace_worker_req(
                            "admit", req_meta.req_id, wait_ms=f"{wait_ms:.3f}"
                        )
                    if self._stopped is not None:
                        return
                self._load_leased_request(
                    layers,
                    req_meta,
                    self._last_attn_metadata,
                    stream=self._async_load_stream,
                )
                return
            # Loads left with a READ in flight go first
            self._finish_node_reads()
            chunk_keys = self._slice_chunk_keys(req_meta)
            num_chunks = min(req_meta.num_matched_chunks, len(chunk_keys))
            if handler is None or num_chunks == 0:
                self._handle_unavailable_kv(req_meta)
                return
            if self._use_layerwise and not req_meta.layerwise_load:
                # The whole-request branch below only understands chunkwise
                # slabs; the submit gate never sends this combination, so a
                # request reaching it means a wiring bug — recompute instead,
                # and say so: silently failing here would present as a
                # cache-hit-rate drop with no diagnostic.
                logger.error(
                    "Maru wiring bug: layerwise-format async load for req %s "
                    "reached the off-thread job without layerwise_load; "
                    "recomputing",
                    req_meta.req_id,
                )
                self._handle_unavailable_kv(req_meta)
                return
            # The scheduler hinted this load; the memory side hears it starts
            # now (cxl backend with read hints; a no-op otherwise).
            try:
                handler.promote_read(req_meta.req_id)
            except Exception:
                logger.debug("Maru: read promote not queued", exc_info=True)
            if self._node_mode:
                plan = self._node_load_plan(req_meta, chunk_keys[:num_chunks])
                if plan is None:
                    self._handle_unavailable_kv(req_meta)
                    return
                chunk_keys, slot_mapping = plan
                num_chunks = len(chunk_keys)
            else:
                slot_mapping = self._build_slot_mapping(
                    req_meta.block_ids, num_chunks * self._kv_chunk_tokens
                )
            # Layerwise keys come back layer-major in this job's own layer
            # order — consumers index the retained dict by true layer index,
            # never by list position.
            keys = _load_keys(chunk_keys, num_chunks, layers, self._use_layerwise)

            _t0 = time.monotonic()
            infos = self._batch_retrieve_all(keys)
            refs.append(infos)
            if self._timing:
                rpc_ms = (time.monotonic() - _t0) * 1000
                _emit_timing(
                    f"async retrieve batch {len(keys)} keys = "
                    f"{rpc_ms:.2f} ms (req {req_meta.req_id})"
                )
                self._trace_worker_req(
                    "maru_rpc", req_meta.req_id, keys=len(keys), rpc_ms=f"{rpc_ms:.3f}"
                )
            if len(infos) != len(keys):
                # A truncated response would otherwise pass the None scan and
                # leave staging-buffer tails uninitialized — silent corruption.
                logger.error(
                    "Maru async retrieve returned %d infos for %d keys — "
                    "recompute for req %s",
                    len(infos),
                    len(keys),
                    req_meta.req_id,
                )
                self._release_reads(infos)
                self._handle_unavailable_kv(req_meta)
                return
            miss = next((i for i, v in enumerate(infos) if v is None), -1)
            if miss >= 0:
                error: Exception | None = None
                if self._node_mode:
                    # One line, with the reasons, from _fail_load
                    error = self._load_miss(
                        infos, "objects" if self._use_layerwise else "chunks"
                    )
                else:
                    logger.warning(
                        "Maru async load miss: %s — recompute for req %s",
                        keys[miss],
                        req_meta.req_id,
                    )
                self._release_reads(infos)
                self._handle_unavailable_kv(req_meta, error)
                return
            if self._kept_if_stopped(infos):
                return  # never queued

            if req_meta.layerwise_load:
                # The RPC/mmap part is complete. Either queue the per-layer
                # copies here, while the request still waits for its async
                # load, or (at TP=1) retain the CXL views so the resumed
                # forward issues them.
                # Either way the keys/pages are preserved and the bulk load
                # overlaps the request's own compute.
                payload: Any = infos
                if self._use_layerwise:
                    # Key by true layer index: the resumed forward walks its
                    # own no_compile_layers order, which need not match this
                    # job's layer list.
                    payload = {
                        true_idx: infos[li * num_chunks : (li + 1) * num_chunks]
                        for li, (_, _, true_idx) in enumerate(layers)
                    }
                events = self._issue_layerwise_copies_offthread(
                    req_meta, num_chunks, slot_mapping, payload, layers, device
                )
                if events is None and self._kept_if_stopped(refs):
                    return
                if events is None and (
                    self._state_shard.parts > 1
                    or self._state_shard.splits_layers
                    or self._node_mode
                ):
                    # The resumed forward would issue the copies in the step
                    # that computes the request, where a rank whose copies
                    # failed is the only one that knows (xcena-dev/maru#135),
                    # and under async scheduling vLLM has already scheduled
                    # the request's next step. Under TP, and on maru_node, the
                    # load fails while waiting for KV instead, so vLLM merges the
                    # failure with the other ranks' results and recomputes the
                    # request on all of them. Under PP the other stages
                    # likewise merge it before the next stage computes.
                    logger.warning(
                        "Maru: could not queue the layerwise-overlap copies of "
                        "req %s (TP rank %d, layers %r); failing its load for "
                        "recompute",
                        req_meta.req_id,
                        self._state_shard.part,
                        self._state_shard.suffix,
                    )
                    self._release_reads(infos)
                    self._handle_unavailable_kv(req_meta)
                    return
                gate = (
                    self._async_load_gate_event(events, layers)
                    if events is not None
                    else None
                )
                if self._timing and events and gate is not None:
                    self._trace_queued_load(req_meta.req_id, events, layers, gate)
                with self._async_load_lock:
                    # Checked and published under one lock: a drain running in
                    # between would otherwise mark the request abandoned after
                    # this thread had already decided it was live.
                    abandoned = req_meta.req_id in self._abandoned_req_ids
                    self._abandoned_req_ids.discard(req_meta.req_id)
                    if not abandoned:
                        if events is not None:
                            self._async_layerwise_events[req_meta.req_id] = events
                            if gate is not None:
                                # Hold the request until enough layers have
                                # landed. get_finished_loading promotes it when
                                # the gate event fires, so nothing blocks the
                                # loader thread.
                                self._async_load_events[req_meta.req_id] = gate
                        else:
                            self._async_layerwise_loads[req_meta.req_id] = (
                                req_meta,
                                num_chunks,
                                slot_mapping,
                                payload,
                            )
                        if events is None or gate is None:
                            self._async_load_done.add(req_meta.req_id)
                if abandoned:
                    # The request was aborted while this load ran, so no
                    # forward will wait per layer and the completion report is
                    # what frees its blocks. The copies finish first, on this
                    # thread rather than the engine's.
                    logger.info(
                        "Maru: draining abandoned layerwise load for req %s",
                        req_meta.req_id,
                    )
                    error = _drain_events(events.values() if events else ())
                    if error is not None:
                        self._stop_if_unconfirmed(error, refs, req_id=req_meta.req_id)
                        return
                    if events is None:
                        # Never queued: nothing reads them (queued copies hold
                        # theirs until their own event, _active_load_refs)
                        self._release_reads(infos)
                    with self._async_load_lock:
                        self._async_load_done.add(req_meta.req_id)
                    return
                lo, hi = self._rows(req_meta, 0, slot_mapping.numel())
                logger.info(
                    "Maru: async retrieve ready for layerwise-overlap load "
                    "%d chunks (%d tokens) for req %s (%s)",
                    num_chunks,
                    hi - lo,
                    req_meta.req_id,
                    "copies queued off-thread"
                    if events is not None
                    else "issue in resumed forward",
                )
                return

            slot_mapping = self._pin_slot_mapping_for_async_h2d(slot_mapping)
            torch.cuda.set_device(device)
            if (
                self._async_load_stream is None
                or self._async_load_stream_device != device
            ):
                # These copies delay the request's first token.
                self._async_load_stream = torch.cuda.Stream(device=device, priority=-1)
                self._async_load_stream_device = device
            stream = self._async_load_stream

            if self._load_admission_window > 0:
                wait_ms = self._wait_for_load_admission(req_meta.req_id)
                if self._timing:
                    self._trace_worker_req(
                        "admit",
                        req_meta.req_id,
                        wait_ms=f"{wait_ms:.3f}",
                    )
            if self._kept_if_stopped(refs):
                return  # never queued

            attn = self._last_attn_metadata
            # Content-identical to _packed_load_kernel_ctx, but built from the
            # registered KV caches and cached across calls.
            kernel = self._packed_store_kernel_ctx(attn)
            dtype = layers[0][1].dtype
            ct = self._kv_chunk_tokens
            num_layers = len(layers)
            copy_timing = _CopyTiming() if self._timing else None
            nbytes = 0
            with torch.cuda.stream(stream):
                refs.append(slot_mapping)
                slot_gpu = slot_mapping.to(device, non_blocking=True)
                refs.append(slot_gpu)
                for ci in range(num_chunks):
                    chunk_slots = slot_gpu[ci * ct : (ci + 1) * ct]
                    slab_host = torch.frombuffer(infos[ci].view, dtype=dtype).view(
                        self._kv_planes, num_layers, ct, -1
                    )
                    if self._timing:
                        nbytes += slab_host.numel() * slab_host.element_size()
                    # The kernel needs a slot per slab token: a short last
                    # chunk (vLLM keeps the final block) goes per layer.
                    if kernel is not None and chunk_slots.numel() == ct:
                        # Stage the slab through the copy engine (async DMA —
                        # the CXL mapping is cudaHostRegister'ed by the
                        # mapper), then scatter the device-resident slab with
                        # one brief kernel. Running the UVA kernel directly on
                        # the host slab would occupy SMs for the whole
                        # CXL-read duration and stall concurrent decode — the
                        # very stall this async path exists to remove
                        # (measured: TPOT stuck at the sync path's level,
                        # while MP's media-invariant TPOT shows its bulk
                        # bytes ride the copy engine).
                        ops, ptrs, pbs, block_size, head_size, fmt = kernel
                        if copy_timing is not None:
                            copy_timing.begin(self._trace_poller, stream)
                        slab_dev = slab_host.to(device, non_blocking=True)
                        refs.append(slab_dev)
                        ops.multi_layer_kv_transfer(
                            slab_dev,
                            ptrs,
                            chunk_slots,
                            device,
                            pbs,
                            ops.TransferDirection.H2D,
                            fmt,
                            block_size=block_size,
                            head_size=head_size,
                        )
                        refs.pop()  # reused only in the stream's order
                    else:
                        self._inject_slab_layers(
                            slab_host,
                            device,
                            stream,
                            layers,
                            chunk_slots,
                            attn,
                            non_blocking=True,
                            allow_copy_ahead=kernel is None,
                            trace=copy_timing,
                            refs=refs,
                        )
                event = (
                    self._trace_poller.event(stream, reusable=False)
                    if self._timing
                    else None
                )
                if event is None:
                    event = torch.cuda.Event()
                    event.record(stream)
            if copy_timing is not None and copy_timing.start is not None:
                self._trace_whole_load(req_meta, copy_timing, event, nbytes, num_layers)
            # Publish completion only after enqueue is traced: the engine
            # can immediately observe a completed copy on another thread.
            with self._async_load_lock:
                self._async_load_events[req_meta.req_id] = event
                self._async_load_refs[req_meta.req_id] = [
                    infos,
                    slot_mapping,
                    slot_gpu,
                ]
            logger.info(
                "Maru: async-load scheduled %d layers x %d chunks "
                "(%d tokens) for req %s (packed, off-thread)",
                num_layers,
                num_chunks,
                slot_mapping.numel(),
                req_meta.req_id,
            )
        except Exception as e:
            self._async_load_failed(req_meta, e, refs)
        finally:
            # One left with a READ in flight is accounted for once its answer
            # is taken (_finish_node_read)
            if not any(f.req_meta is req_meta for f in self._node_reads):
                self._async_load_accounted(req_meta.req_id)

    def _async_load_failed(
        self, req_meta: MaruReqMeta, error: Exception, refs: list[Any]
    ) -> None:
        """Fail a loader job's request once its streams are drained; a CUDA
        error stops the worker instead."""
        if self._stop_if_unconfirmed(error, refs, req_id=req_meta.req_id):
            return
        logger.error("Maru async load failed for req %s: %s", req_meta.req_id, error)
        if isinstance(error, _QueuedCopyError):
            self._handle_unavailable_kv(req_meta, error)
            return
        # Copies may still read the CXL views: on the async-load or a layerwise
        # stream, or on a copy-ahead stream whose consumer never got to wait
        # for it. Drain them all before reporting so no copy reads freed
        # memory.
        consumers = [self._async_load_stream, *self._layerwise_streams]
        with self._copy_ahead_lock:
            copy_streams = [
                ahead.stream
                for (_, handle, _), ahead in self._copy_ahead.items()
                if any(s is not None and s.cuda_stream == handle for s in consumers)
            ]
        drained = [
            queue is None
            or self._drain_load_stream(queue, refs, req_id=req_meta.req_id)
            for queue in [*consumers, *copy_streams]
        ]
        if all(drained):
            # Releasing twice does nothing, so reads held elsewhere are fine
            self._release_reads(refs)
        self._handle_unavailable_kv(req_meta)

    def _async_load_accounted(self, req_id: str) -> None:
        """This load is accounted for now, however it ended. An abort
        arriving after this point finds the queued copies themselves."""
        with self._async_load_lock:
            self._inflight_async_load_req_ids.discard(req_id)
            self._abandoned_req_ids.discard(req_id)

    def _wait_for_load_admission(self, req_id: str) -> float:
        """Block until fewer than the admission window of loads are in flight.

        Runs on the loader thread just before a request's GPU enqueue. Counts
        the async loads whose completion event has not fired yet, the
        copying maru_node async loads whose copies have not all ended and those whose
        READ is in flight, and, while the count is at or above
        ``maru_load_admission_window``, waits on the oldest one (a copying
        load's oldest batch first; with none copying, the oldest READ in
        flight is taken and its copies queued). The async-load stream is FIFO,
        so dict insertion order is completion order and waiting on the oldest
        event is the shortest wait. The gated GPU work is already enqueued
        and depends on nothing from this thread, so the wait always
        terminates. A CUDA error from a query or the wait stops the worker
        and ends the wait; what that load uses stays in ``_async_load_refs`` or
        ``_copying_async_loads``, which a stopped worker never empties.

        Args:
            req_id: Request whose enqueue is being admitted (log label only).
        """
        wait_t0 = time.monotonic()
        waited = False
        while self._stopped is None:
            if self._copying_async_loads:
                self._settle_copying_async_loads()
            with self._async_load_lock:
                pending: list[tuple[str, Any]] = []
                try:
                    for queued_id, event in self._async_load_events.items():
                        if not event.query():
                            pending.append((queued_id, event))
                except Exception as e:
                    # Stopped before the lock goes, so vLLM's poll cannot
                    # report this load in between
                    held = self._async_load_refs.get(queued_id)
                    if not self._stop_if_unconfirmed(e, held, req_id=queued_id):
                        raise
                    break
                copying = len(self._copying_async_loads)
            fetching = len(self._node_reads)
            if len(pending) + copying + fetching < self._load_admission_window:
                break
            waited = True
            if fetching and not copying:
                self._finish_node_read(self._node_reads.popleft())
                continue
            if copying:
                self._settle_copying_async_loads(wait=True)
                continue
            oldest_id, oldest = pending[0]
            try:
                oldest.synchronize()
            except Exception as e:
                # Unless vLLM's poll found its copies ended first: a query that
                # succeeds means they ended, whichever thread asks
                with self._async_load_lock:
                    held = self._async_load_refs.get(oldest_id)
                    if not self._stop_if_unconfirmed(e, held, req_id=oldest_id):
                        raise
        wait_ms = (time.monotonic() - wait_t0) * 1000
        if self._timing and waited:
            _emit_timing(f"admission wait {wait_ms:.2f} ms (req {req_id})")
        return wait_ms

    def _async_load_gate_event(
        self,
        events: dict[str, torch.cuda.Event],
        layers: list[tuple[str, torch.Tensor, int]],
    ) -> torch.cuda.Event | None:
        """Pick the layer whose arrival releases the request, or None.

        Waking a request the moment its copies are queued pushes the whole
        transfer into the forward, where every request in the batch waits for
        it. Holding it until every layer has landed is the background path and
        overlaps nothing. Releasing after a fraction of the layers keeps the
        part that cannot hide behind compute in the async-load wait, where it
        blocks nobody, and lets only the tail overlap.

        Args:
            events: layer_name -> completion event for this request.
            layers: (layer_name, kv tensor, layer index) for every layer;
                the index gives execution order, which the dict does not.

        Returns:
            The event to gate on, or None to release immediately.
        """
        if not events:
            return None
        ordered = [name for name, _, _ in sorted(layers, key=lambda item: item[2])]
        ordered = [name for name in ordered if name in events]
        if not ordered:
            return None
        count = min(self._release_after, len(ordered))
        return events[ordered[count - 1]]

    @_best_effort
    def _trace_whole_load(self, req_meta, copy_timing, event, nbytes, num_layers):
        self._trace_worker_req(
            "enqueue", req_meta.req_id, layers=num_layers, bytes=nbytes
        )
        self._trace_poller.add_load(
            req_meta.req_id,
            copy_timing.start,
            event,
            event,
            nbytes,
            num_layers,
            attempt=req_meta.trace_attempt,
        )

    @_best_effort
    def _trace_worker_req(self, event: str, req_id: str, **fields: Any) -> None:
        """``_trace_req`` with this worker's TP rank appended as ``rank``.

        Above TP=1 every rank loads its own slice of a request, so each writes
        the worker-side events of the same request id. Under PP each stage
        does too, and ``pp_layers`` names the stage's layers.
        """
        fields.setdefault("attempt", self._trace_attempts.get(req_id, 0))
        fields.setdefault("tp_size", self._state_shard.parts)
        fields.setdefault("dp_rank", self._dp_rank)
        shard = self._state_shard
        if shard.splits_layers:
            fields.setdefault("pp_layers", f"{shard.layer_start}-{shard.layer_end}")
        _trace_req(event, req_id, **fields, rank=self._state_shard.part)

    @_best_effort
    def _trace_queued_load(
        self,
        req_id: str,
        events: dict[str, torch.cuda.Event],
        layers: list[tuple[str, torch.Tensor, int]],
        gate: torch.cuda.Event,
    ) -> None:
        """Log ``enqueue`` for a load's queued per-layer copies and track them.

        Args:
            req_id: Request whose copies were queued.
            events: layer_name -> timing event after that layer's copy.
            layers: (layer_name, kv tensor, layer index) for every layer.
            gate: The event ``_async_load_gate_event`` picked to release the request.
        """
        start, nbytes = getattr(events, "start", None), getattr(events, "nbytes", 0)
        if start is None or self._trace_poller is None:
            return
        ordered = [
            name
            for name, _, _ in sorted(layers, key=lambda item: item[2])
            if name in events
        ]
        gate_layer = next(
            (i + 1 for i, name in enumerate(ordered) if events[name] is gate),
            len(ordered),
        )
        self._trace_worker_req("enqueue", req_id, layers=len(ordered), bytes=nbytes)
        self._trace_poller.add_load(
            req_id,
            start,
            gate,
            next(reversed(events.values())),
            nbytes,
            gate_layer,
            attempt=self._trace_attempts.get(req_id, 0),
        )

    def _layerwise_stream_for(self, device: torch.device) -> torch.cuda.Stream:
        """Hand out one of the pooled layerwise streams, round-robin.

        Requests need independent ordering: on a shared stream, a request
        queued second would not reach its layer 0 until the first request's
        layer 31 had finished, which defeats the pipeline. Only the loader
        thread calls this, so the round-robin cursor needs no lock.
        """
        if self._layerwise_stream_device != device or not self._layerwise_streams:
            self._layerwise_streams = [
                torch.cuda.Stream(device=device, priority=-1)
                for _ in range(_LAYERWISE_STREAM_COUNT)
            ]
            self._layerwise_stream_device = device
            self._layerwise_stream_rr = 0
        stream = self._layerwise_streams[
            self._layerwise_stream_rr % len(self._layerwise_streams)
        ]
        self._layerwise_stream_rr += 1
        return stream

    def _issue_layerwise_copies_offthread(
        self,
        req_meta: MaruReqMeta,
        num_chunks: int,
        slot_mapping: torch.Tensor,
        infos: list[Any] | dict[int, list[Any]],
        layers: list[tuple[str, torch.Tensor, int]],
        device: torch.device,
    ) -> dict[str, torch.cuda.Event] | None:
        """Queue a request's per-layer H2D copies from the loader thread.

        The request waits in WAITING_FOR_REMOTE_KVS with its blocks
        already allocated, so its paged KV can be written now — this is what
        the default async path does for the whole request. Here the copies
        are issued layer by layer with an event after each, so the resumed
        forward waits per layer instead of issuing anything itself. The
        transfer also gets a head start over the forward.

        Args:
            req_meta: Metadata for the request waiting for KV.
            num_chunks: Chunks matched for this request.
            slot_mapping: Host slot mapping covering those chunks.
            infos: Retrieved CXL views — a flat per-chunk list of chunkwise
                slabs, or (under ``maru_use_layerwise``) a dict keyed by true
                layer index holding that layer's per-chunk objects.
            layers: (layer_name, paged kv tensor, layer index) for every layer.
            device: CUDA device holding the paged KV.

        Returns:
            layer_name -> event, or None when the copies could not be queued.
            On None the caller retains the CXL views so the resumed forward
            issues them the old way, or under TP fails the load; unless the
            worker stopped.
        """
        if self._stopped is not None:
            return None
        stream: torch.cuda.Stream | None = None
        refs: list[Any] = [infos]  # what the queued copies use
        try:
            torch.cuda.set_device(device)
            stream = self._layerwise_stream_for(device)
            pinned = self._pin_slot_mapping_for_async_h2d(slot_mapping)
            refs.append(pinned)
            attn = self._last_attn_metadata
            a, b = self._rows(req_meta, 0, num_chunks * self._kv_chunk_tokens)
            _t0 = time.monotonic()
            events = _LayerLoadEvents()
            nbytes = 0
            ordered_layers = sorted(layers, key=lambda item: item[2])
            gate_index = min(self._release_after, len(ordered_layers)) - 1
            with torch.cuda.stream(stream):
                slot_gpu = pinned.to(device, non_blocking=True)
                refs.append(slot_gpu)
                if self._timing:
                    events.start = self._trace_poller.event(stream)
                for li, (layer_name, kv_cache_layer, true_idx) in enumerate(
                    ordered_layers
                ):
                    if self._use_layerwise:
                        layer_dev = self._copy_layerwise_layer_to_device(
                            infos[true_idx], num_chunks, kv_cache_layer, refs
                        )
                    else:
                        layer_dev = self._copy_chunkwise_layer_to_device(
                            infos, num_chunks, true_idx, kv_cache_layer, stream, refs
                        )
                    self._inject_kv_into_layer(
                        kv_cache_layer,
                        layer_dev,
                        slot_gpu[a:b],
                        attn,
                        layer_name,
                        num_chunks=num_chunks,
                        **self._node_rows(a, b),
                    )
                    refs.pop()  # reused by the caching allocator in stream order
                    if self._timing:
                        nbytes += layer_dev.numel() * layer_dev.element_size()
                    event = (
                        self._trace_poller.event(stream, reusable=False)
                        if self._timing and li in (gate_index, len(ordered_layers) - 1)
                        else None
                    )
                    if event is None:
                        event = torch.cuda.Event()
                        event.record(stream)
                    events[layer_name] = event
            if self._timing:
                events.nbytes = nbytes
            # The CXL views and slot mappings must outlive the queued copies;
            # release rides on the last layer's completion.
            done_event = torch.cuda.Event()
            done_event.record(stream)
            with self._async_load_lock:
                self._active_load_refs.append((done_event, refs))
            if self._timing:
                _emit_timing(
                    f"offthread layerwise issue {len(layers)}L x 1r = "
                    f"{(time.monotonic() - _t0) * 1000:.2f} ms "
                    f"(req {req_meta.req_id})"
                )
            return events
        except Exception as e:
            if self._stop_if_unconfirmed(e, refs, req_id=req_meta.req_id):
                return None
            logger.error(
                "Maru off-thread layerwise issue failed for req %s: %s",
                req_meta.req_id,
                e,
            )
            if (
                stream is not None
                and not self._drain_load_stream(stream, refs, req_id=req_meta.req_id)
                and self._node_mode
            ):
                # Copies may still read the node's pages: the load fails
                # without giving them back
                raise _QueuedCopyError(str(e)) from e
            return None

    def _schedule_async_layerwise_loads(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        req_ids: set[str],
        attn_metadata: AttentionMetadata | None,
    ) -> None:
        """Activate retained CXL views as a layer-major H2D pipeline.

        The background loader already completed Maru RPC/mmap lookup. This
        method runs at the beginning of the resumed forward: for layer k it
        copies only that layer's KV — sliced from every chunkwise CXL slab, or
        (under ``maru_use_layerwise``) gathered from that layer's own chunk
        objects — into paged KV on ``_load_stream``, and records an event.
        Attention layer k waits for only that event, leaving layer k+1
        transfer queued in parallel with layer k compute. No device-wide
        synchronize is used.
        """
        if self._stopped is not None:
            return
        entries: list[
            tuple[MaruReqMeta, int, torch.Tensor, list[Any] | dict[int, list[Any]]]
        ] = []
        missing: list[str] = []
        with self._async_load_lock:
            for req_id in req_ids:
                entry = self._async_layerwise_loads.pop(req_id, None)
                if entry is None:
                    missing.append(req_id)
                else:
                    entries.append(entry)
        if missing:
            logger.warning(
                "Maru layerwise-overlap activation missing retained load(s): %s",
                ", ".join(sorted(missing)),
            )
        if not entries:
            return

        devices = {layer.device for _, layer, _ in layers}
        device = next(iter(devices)) if len(devices) == 1 else None
        if device is None or device.type != "cuda" or not torch.cuda.is_available():
            # Correctness fallback for CPU layouts. It preserves the
            # storage format but cannot overlap because there is no common
            # CUDA stream.
            for req_meta, num_chunks, slot_mapping, infos in entries:
                if self._kept_if_stopped(entries):
                    return
                refs: list[Any] = [infos, slot_mapping]  # what the copies use
                try:
                    for layer_name, kv_cache_layer, true_idx in layers:
                        for ci in range(num_chunks):
                            if self._use_layerwise:
                                layer_host = torch.frombuffer(
                                    infos[true_idx][ci].view,
                                    dtype=kv_cache_layer.dtype,
                                )
                            else:
                                layer_host = torch.frombuffer(
                                    infos[ci].view, dtype=kv_cache_layer.dtype
                                ).view(
                                    self._kv_planes,
                                    self._num_layers,
                                    self._kv_chunk_tokens,
                                    -1,
                                )[:, true_idx]
                            chunk_start = ci * self._kv_chunk_tokens
                            a, b = self._rows(
                                req_meta, chunk_start, self._kv_chunk_tokens
                            )
                            if a == b:
                                continue
                            chunk_slots = slot_mapping[
                                chunk_start + a : chunk_start + b
                            ]
                            src = layer_host.to(kv_cache_layer.device)
                            slots = chunk_slots.to(kv_cache_layer.device)
                            refs[2:] = [src, slots]
                            self._inject_kv_into_layer(
                                kv_cache_layer,
                                src,
                                slots,
                                attn_metadata,
                                layer_name,
                                **self._node_rows(a, b),
                            )
                except Exception as e:
                    if self._stop_if_unconfirmed(e, refs, req_id=req_meta.req_id):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    # Resumed already: not reported finished a second time
                    self._fail_load(replace(req_meta, async_load=False), e)
                    self._unsound_kv_req_ids.add(req_meta.req_id)
            # Its copies are synchronous: the reads can go
            self._release_reads([infos for *_, infos in entries])
            return

        if self._load_stream is None or self._load_stream_device != device:
            self._load_stream = torch.cuda.Stream(device=device, priority=-1)
            self._load_stream_device = device
        load_stream = self._load_stream
        self._checked(
            load_stream.wait_stream, torch.cuda.current_stream(device), held=entries
        )
        entries = [
            (
                req_meta,
                num_chunks,
                self._pin_slot_mapping_for_async_h2d(slot_mapping),
                infos,
            )
            for req_meta, num_chunks, slot_mapping, infos in entries
        ]

        _t0 = time.monotonic()
        # Collected locally and published only once every layer is queued.
        # _layer_load_events already holds the events of requests whose copies
        # the loader thread issued ahead of this forward, and a failure here
        # says nothing about those: they are loading correctly and their
        # forward must still wait on them.
        issued: dict[str, torch.cuda.Event] = {}
        # What the queued copies use, the layer in copy included
        refs: list[Any] = [infos for _, _, _, infos in entries]
        refs.extend(slot_mapping for _, _, slot_mapping, _ in entries)
        try:
            with torch.cuda.stream(load_stream):
                slot_mappings_gpu = [
                    slot_mapping.to(device, non_blocking=True)
                    for _, _, slot_mapping, _ in entries
                ]
                refs.extend(slot_mappings_gpu)
                for layer_name, kv_cache_layer, true_idx in layers:
                    for (req_meta, num_chunks, _, infos), slot_gpu in zip(
                        entries, slot_mappings_gpu, strict=True
                    ):
                        if self._use_layerwise:
                            layer_dev = self._copy_layerwise_layer_to_device(
                                infos[true_idx], num_chunks, kv_cache_layer, refs
                            )
                        else:
                            layer_dev = self._copy_chunkwise_layer_to_device(
                                infos,
                                num_chunks,
                                true_idx,
                                kv_cache_layer,
                                load_stream,
                                refs,
                            )
                        a, b = self._rows(
                            req_meta, 0, num_chunks * self._kv_chunk_tokens
                        )
                        self._inject_kv_into_layer(
                            kv_cache_layer,
                            layer_dev,
                            slot_gpu[a:b],
                            attn_metadata,
                            layer_name,
                            num_chunks=num_chunks,
                            **self._node_rows(a, b),
                        )
                        refs.pop()  # reused only in the stream's order
                    event = torch.cuda.Event()
                    event.record(load_stream)
                    issued[layer_name] = event
        except Exception as e:
            if self._stop_if_unconfirmed(e, refs, req_id=_req_ids(entries)):
                return
            logger.error("Maru layerwise-overlap activation failed: %s", e)
            drained = self._drain_load_stream(
                load_stream, refs, req_id=_req_ids(entries)
            )
            if self._stopped is not None:
                return
            if drained:
                self._release_reads([infos for *_, infos in entries])
            for req_meta, *_ in entries:
                # Resumed already: not reported finished a second time
                self._fail_load(replace(req_meta, async_load=False), e)
            self._unsound_kv_req_ids.update(req_meta.req_id for req_meta, *_ in entries)
            return

        for layer_name, event in issued.items():
            self._layer_load_events.setdefault(layer_name, []).append(event)

        # CXL views and slot mappings must outlive the queued H2D copies: a
        # batch event recorded after every copy gates the release of these
        # refs (next start_load_kv). CUDA's caching allocator tracks the
        # short-lived layer_dev tensors on load_stream, allowing their storage
        # to be safely reused in stream order without retaining
        # num_layers x num_chunks device buffers.
        try:
            batch_event = torch.cuda.Event()
            batch_event.record(load_stream)
        except Exception as e:
            # Without the event the copies' end is unknown
            if self._stop_if_unconfirmed(e, refs, req_id=_req_ids(entries)):
                return
            raise
        self._active_load_refs.append((batch_event, refs))
        logger.info(
            "Maru: layerwise-overlap scheduled %d layers x %d requests on load stream",
            len(layers),
            len(entries),
        )
        if self._timing:
            _emit_timing(
                f"layerwise-overlap schedule {len(layers)}L x {len(entries)}r = "
                f"{(time.monotonic() - _t0) * 1000:.2f} ms"
            )

    def _copy_chunkwise_layer_to_device(
        self,
        infos: list[Any],
        num_chunks: int,
        layer_idx: int,
        kv_cache_layer: torch.Tensor,
        stream: torch.cuda.Stream,
        refs: list[Any] | None = None,
    ) -> torch.Tensor:
        """DMA one layer from chunkwise pages into one device tensor.

        A chunkwise page packs every layer of one chunk into
        ``[2, layers, tokens, hidden]`` (one plane for an MLA latent), so one
        layer is strided. For a contiguous page run, each layer's K (or V)
        plane is a fixed-width row separated by one page pitch. One
        ``cudaMemcpy2DAsync`` call per plane gathers every chunk directly from
        registered CXL into ``[chunks, 2, tokens, hidden]``. The caller can
        then inject all chunks with one kernel. Gapped page allocations become
        multiple pitched runs but keep the same output. ``refs`` gets the
        device tensor before the first copy into it is queued.
        """
        if not infos or num_chunks <= 0:
            raise ValueError("packed layer copy requires at least one chunk")
        copy_2d = _get_cuda_memcpy2d_async()
        if copy_2d is None:
            raise RuntimeError("cudaMemcpy2DAsync is unavailable")

        planes = self._kv_planes
        first_slab = torch.frombuffer(infos[0].view, dtype=kv_cache_layer.dtype).view(
            planes, self._num_layers, self._kv_chunk_tokens, -1
        )
        hidden = first_slab.shape[-1]
        layer_dev = torch.empty(
            (num_chunks, planes, self._kv_chunk_tokens, hidden),
            dtype=kv_cache_layer.dtype,
            device=kv_cache_layer.device,
        )
        if refs is not None:
            refs.append(layer_dev)
        plane_bytes = self._kv_chunk_tokens * hidden * kv_cache_layer.element_size()
        slab_bytes = planes * self._num_layers * plane_bytes
        destination_pitch = planes * plane_bytes

        for chunk_start, run_chunks, run_view in self._chunk_runs(infos[:num_chunks]):
            run_host = torch.frombuffer(run_view, dtype=kv_cache_layer.dtype)
            source_pitch = (
                self._effective_page_size_bytes
                if run_chunks > 1 and self._effective_page_size_bytes is not None
                else slab_bytes
            )
            for kv_idx in range(planes):
                destination = (
                    layer_dev.data_ptr()
                    + chunk_start * destination_pitch
                    + kv_idx * plane_bytes
                )
                source = (
                    run_host.data_ptr()
                    + (kv_idx * self._num_layers + layer_idx) * plane_bytes
                )
                error = copy_2d(
                    destination,
                    destination_pitch,
                    source,
                    source_pitch,
                    plane_bytes,
                    run_chunks,
                    1,  # cudaMemcpyHostToDevice
                    stream.cuda_stream,
                )
                if error != 0:
                    raise RuntimeError(
                        f"CUDA error: cudaMemcpy2DAsync failed with code {error}"
                    )
        return layer_dev

    def _copy_layerwise_layer_to_device(
        self,
        layer_infos: list[Any],
        num_chunks: int,
        kv_cache_layer: torch.Tensor,
        refs: list[Any] | None = None,
    ) -> torch.Tensor:
        """Gather one layer's per-(chunk,layer) objects into one flat tensor.

        Layerwise objects are single-layer and contiguous, so no pitched copy
        is needed: each ``_chunk_runs`` run becomes one contiguous H2D copy.
        ``copy_`` enqueues on the current stream, so CUDA callers must run
        inside a ``torch.cuda.stream(...)`` context. The flat
        ``num_chunks x object`` result is what ``_inject_kv_into_layer``
        expects with ``num_chunks=num_chunks`` (the same contract as the
        sync layerwise load path). ``refs`` gets the result before the first
        copy into it is queued.
        """
        if not layer_infos or num_chunks <= 0:
            raise ValueError("layerwise layer copy requires at least one chunk")
        if len(layer_infos) < num_chunks:
            # Writing fewer runs than num_chunks would leave uninitialized
            # tails in the staging tensor and inject them as KV.
            raise ValueError(
                f"layerwise layer copy got {len(layer_infos)} objects "
                f"for {num_chunks} chunks"
            )
        dtype = kv_cache_layer.dtype
        obj_elems = layer_infos[0].view.nbytes // kv_cache_layer.element_size()
        out = torch.empty(
            num_chunks * obj_elems, dtype=dtype, device=kv_cache_layer.device
        )
        if refs is not None:
            refs.append(out)
        for chunk_start, run_chunks, run_view in self._chunk_runs(
            layer_infos[:num_chunks]
        ):
            out[chunk_start * obj_elems : (chunk_start + run_chunks) * obj_elems].copy_(
                torch.frombuffer(run_view, dtype=dtype), non_blocking=True
            )
        return out

    def _load_leased_request(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        req_meta: MaruReqMeta,
        attn_metadata: Any,
        stream: Any = None,
    ) -> None:
        """Load a maru_node request's externally
        allocated token range.

        Runs on the engine thread for synchronous loads and on the loader
        thread for asynchronous ones (``maru_async_load``).

        Args:
            layers: ``(name, kv_cache, layer index)`` per attention layer.
            req_meta: The request, with its external token range.
            attn_metadata: The step's attention metadata.
            stream: The loader thread's CUDA stream, or None on the engine
                thread (the load stream, ordered after the compute stream).
        """
        with self._async_load_lock:
            if req_meta.req_id not in self._inflight_async_load_req_ids:
                self._loaded_request_keys[req_meta.req_id] = (req_meta, set())
            # An off-thread load was registered before submission. If its
            # request ended meanwhile, do not recreate the removed entry.
        ct = self._kv_chunk_tokens
        chunk_keys = self._slice_chunk_keys(req_meta)
        num_chunks = min(req_meta.num_matched_chunks, len(chunk_keys))
        start, end = self._node_load_range(req_meta)
        first_chunk = start // ct
        last_chunk = (end + ct - 1) // ct
        if num_chunks == 0 or last_chunk > num_chunks:
            self._handle_unavailable_kv(req_meta)
            return
        slot_mapping = self._build_slot_mapping(req_meta.block_ids, num_chunks * ct)
        self._load_leased(
            layers,
            req_meta,
            chunk_keys[first_chunk:last_chunk],
            slot_mapping,
            attn_metadata,
            stream,
        )

    def _load_leased(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        req_meta: MaruReqMeta,
        chunk_keys: list[str],
        slot_mapping: torch.Tensor,
        attn_metadata: Any,
        stream: Any = None,
    ) -> None:
        """Load the external range in batches. The engine thread copies each
        batch synchronously. The node loader overlaps READs across batches
        and loads, and returns leases once their copies finish.
        """
        handler = self._handler
        assert handler is not None
        if self._stopped is not None:
            return
        # The scheduler hinted this load; the memory side hears it starts now.
        promote = getattr(handler, "promote_read", None)
        if promote is not None:
            try:
                promote(req_meta.req_id)
            except Exception:
                logger.debug("Maru: read promote not queued", exc_info=True)
        ct = self._kv_chunk_tokens
        start, end = self._node_load_range(req_meta)
        first = start // ct
        pipelined = stream is not None
        if pipelined and not self._free_async_load_slots(
            handler, min(len(chunk_keys), _LOAD_PIPELINE_CHUNKS)
        ):
            return
        # A pipelined load reads _LOAD_PIPELINE_CHUNKS at a time: it waits
        # for no more slots than its first batch takes
        wanted = len(chunk_keys)
        if pipelined:
            wanted = min(wanted, _LOAD_PIPELINE_CHUNKS)
        step = self._leased_batch_size(handler, wanted, pipelined)
        if step <= 0:
            logger.warning(
                "Maru: no staging slot free for req %s (recompute)", req_meta.req_id
            )
            self._handle_unavailable_kv(req_meta)
            return
        # A loader thread reads batch b+1 while batch b's copies run on its
        # stream; a batch's leases go back once an event says its copies ended.
        if pipelined:
            step = min(step, _LOAD_PIPELINE_CHUNKS)
            # Pinned once here, not once per batch in _load_packed.
            slot_mapping = self._pin_slot_mapping_for_async_h2d(slot_mapping)
        load = _LeasedLoad(
            req_meta, layers, chunk_keys, slot_mapping, attn_metadata, stream, handler
        )
        fetches = pipelined and self._node_mode
        b = 0
        try:
            while b < len(chunk_keys):
                if self._stopped is not None:
                    return
                n = min(step, len(chunk_keys) - b)
                if load.window:
                    capacity = handler.retrieve_capacity(n)
                    if capacity is not None and capacity < n:
                        if not self._take_leased_read(load, *load.window.popleft()):
                            return
                if pipelined and not self._free_async_load_slots(handler, n):
                    return
                if load.pending:
                    # The batches still copying hold their slots: wait for
                    # the oldest ones rather than read a short batch.
                    unconfirmed = self._settle_leased(load, False) or self._leased_room(
                        load, n
                    )
                    if unconfirmed is not None:
                        self._fail_leased(load, unconfirmed)
                        return
                if b > 0:
                    capacity = handler.retrieve_capacity(n)
                    if capacity == 0 and pipelined:
                        capacity = self._leased_batch_size(handler, n, True)
                    elif capacity == 0:
                        self._fail_leased(
                            load,
                            replace(
                                req_meta,
                                load_start_token=max(start, (first + b) * ct),
                                load_end_token=end,
                            ),
                        )
                        return
                    if capacity is not None and 0 < capacity < n:
                        n = capacity  # another load holds the rest
                batch = _LeasedBatch(
                    chunk_keys[b : b + n],
                    max(start, (first + b) * ct),
                    min(end, (first + b + n) * ct),
                    replace(
                        req_meta,
                        load_start_token=max(start, (first + b) * ct),
                        load_end_token=end,
                    ),
                )
                b += n
                load.batches += 1
                try:
                    if fetches:
                        started = handler.start_retrieve(batch.keys)
                    else:
                        infos = self._batch_retrieve_all(batch.keys)
                except Exception as e:
                    logger.error(
                        "Maru batch_retrieve failed for req %s: %s", req_meta.req_id, e
                    )
                    if self._drain_read_window(load, 0):
                        self._fail_leased(load, batch.rest)
                    return
                if fetches:
                    load.window.append((batch, started))
                    if not self._advance_read_window(load, last=b == len(chunk_keys)):
                        return
                elif not self._issue_leased_batch(load, batch, infos):
                    return
            if load.window:
                self._node_reads.append(_NodeRead(load, *load.window.popleft()))
            else:
                self._end_leased_load(load)
        except BaseException:
            # The caller drains the stream and recomputes the request.
            if self._stopped is None:
                try:
                    self._settle_leased(load, True)
                except Exception:
                    logger.error("Maru: could not release load batches", exc_info=True)
            raise
        finally:
            self._cancel_read_window(load)

    def _advance_read_window(self, load: _LeasedLoad, last: bool) -> bool:
        """Make room for the next post, taking older loads' answers first."""
        keep = self._load_read_depth - 1
        if last:
            with self._loader_jobs_lock:
                if self._loader_jobs <= 1:
                    keep = 0
        self._finish_node_reads(max(0, keep - len(load.window)))
        return self._drain_read_window(load, min(1, keep) if last else keep)

    def _drain_read_window(self, load: _LeasedLoad, keep: int) -> bool:
        """Take FIFO answers until at most ``keep`` unanswered batches remain."""
        while load.window:
            if self._stopped is not None:
                return False
            batch, started = load.window[0]
            try:
                if len(load.window) <= keep and not started.done():
                    break
            except Exception as e:
                self._fail_leased(load, batch.rest, e)
                return False
            if not self._take_leased_read(load, *load.window.popleft()):
                return False
        return True

    def _take_leased_read(
        self, load: _LeasedLoad, batch: _LeasedBatch, started: Any
    ) -> bool:
        if self._kept_if_stopped(load, started):
            return False
        try:
            infos = list(started.result())
        except Exception as e:
            logger.error(
                "Maru batch_retrieve failed for req %s: %s", load.req_meta.req_id, e
            )
            self._fail_leased(load, batch.rest, e)
            return False
        return self._issue_leased_batch(load, batch, infos)

    def _cancel_read_window(self, load: _LeasedLoad) -> None:
        for _, started in load.window:
            if self._kept_if_stopped(load):
                return
            try:
                started.cancel()
            except Exception:
                _KEPT_UNTIL_EXIT.append((self, (started,)))
                logger.exception(
                    "Maru: could not cancel READ of req %s", load.req_meta.req_id
                )
        if not self._kept_if_stopped(load):
            load.window.clear()

    def _settle_leased(
        self, load: _LeasedLoad, block: bool, oldest: bool = False
    ) -> MaruReqMeta | None:
        """Give back the batches whose copies ended (all of them if
        ``block``, only the oldest if ``oldest`` too).

        Returns:
            The range to recompute if waiting failed; the slots of the
            batches not confirmed then stay taken. A CUDA error stops the
            worker and keeps them.
        """
        pending = load.pending
        while pending:
            event, held, from_here = pending[0]
            try:
                if not block and not event.query():
                    return None
                event.synchronize()
            except Exception as e:
                if not self._stop_if_unconfirmed(
                    e, list(pending), req_id=load.req_meta.req_id
                ):
                    logger.error(
                        "Maru: could not wait for queued load copies", exc_info=True
                    )
                pending.clear()
                return from_here
            self._release(held, load.handler)
            pending.popleft()
            if oldest:
                return None
        return None

    def _leased_room(self, load: _LeasedLoad, n: int) -> MaruReqMeta | None:
        """Wait for the oldest batches until ``n`` slots are free or none of
        the load's batches is left; same return as ``_settle_leased``."""
        while load.pending:
            capacity = load.handler.retrieve_capacity(n)
            if capacity is None or capacity >= n:
                return None
            if (
                unconfirmed := self._settle_leased(load, True, oldest=True)
            ) is not None:
                return unconfirmed
        return None

    def _fail_leased(
        self, load: _LeasedLoad, rest: MaruReqMeta, error: Exception | None = None
    ) -> None:
        """Fail a leased load from ``rest`` once its batches ended, or from
        the first batch not confirmed ended."""
        self._cancel_read_window(load)
        if self._stopped is not None:
            return
        unconfirmed = self._settle_leased(load, True)
        if unconfirmed is not None:
            self._handle_unavailable_kv(unconfirmed)
        else:
            self._handle_unavailable_kv(rest, error)

    def _issue_leased_batch(
        self, load: _LeasedLoad, batch: _LeasedBatch, infos: list[Any]
    ) -> bool:
        """Queue the copies of one leased batch whose reads are in hand.

        Returns:
            Whether the load goes on: False once it failed or the worker
            stopped, which keeps what its batches use.
        """
        req_meta, pending, stream = load.req_meta, load.pending, load.stream
        pipelined = stream is not None
        if self._kept_if_stopped(infos, list(pending)):
            return False  # never queued
        rest = batch.rest
        queued = False
        miss: _LoadMissError | None = None
        try:
            if self._timing:
                _emit_timing(
                    f"batch creation to result {len(batch.keys)} keys = "
                    f"{(time.monotonic() - batch.started_at) * 1000:.2f} ms "
                    f"(req {req_meta.req_id})"
                )
            if len(infos) != len(batch.keys) or any(i is None for i in infos):
                # A miss (chunk gone since the scheduler's check) or a
                # truncated reply: never inject a partial batch.
                if self._node_mode and len(infos) == len(batch.keys):
                    # One line, with the reasons, from _fail_load
                    miss = self._load_miss(infos, "chunks")
                else:
                    logger.warning(
                        "Maru load miss for req %s (%d of %d chunks) - recompute",
                        req_meta.req_id,
                        sum(i is not None for i in infos),
                        len(batch.keys),
                    )
                failed = {req_meta.req_id}
            else:
                # One batch of the async load, not a sync load. With
                # async_load=False, _load_packed only copies it and does not
                # report the load finished; the loader thread does that once
                # every batch's copy has ended.
                part = replace(
                    req_meta,
                    load_start_token=batch.lo,
                    load_end_token=batch.hi,
                    async_load=False,
                )
                try:
                    failed = self._load_packed(
                        load.layers,
                        [(part, len(batch.keys), load.slot_mapping, infos)],
                        load.attn_metadata,
                        stream=stream,
                        wait=not pipelined,
                    )
                    if pipelined and not failed:
                        pending.append((stream.record_event(), infos, rest))
                        queued = True
                    elif pipelined:
                        # _load_packed logged it; copies of the batch's
                        # first chunks may still be queued.
                        raise _QueuedCopyError
                except Exception as e:
                    if self._stop_if_unconfirmed(
                        e, infos, list(pending), req_id=req_meta.req_id
                    ):
                        return False
                    # Copies may still be queued on the stream: the slots go
                    # back only once they have finished.
                    if not isinstance(e, _QueuedCopyError):
                        logger.error(
                            "Maru load copy failed for req %s: %s", req_meta.req_id, e
                        )
                    if not self._drain_load_stream(
                        stream, infos, list(pending), req_id=req_meta.req_id
                    ):
                        # Keep the slots, as a copy may still read them, and
                        # recompute from the first batch not confirmed.
                        infos = []
                        if pending:
                            rest = pending[0][2]
                        pending.clear()
                    failed = {req_meta.req_id}
        finally:
            if not queued:
                self._release(infos, load.handler)
        if failed:
            self._fail_leased(load, rest, miss)
            return False
        return True

    def _end_leased_load(self, load: _LeasedLoad) -> None:
        """Finish a leased load whose every batch is queued: a maru_node
        loader thread keeps it waiting for KV until its copies end; otherwise
        its copies are waited for here."""
        req_meta = load.req_meta
        if load.stream is not None and self._node_mode:
            # The next async load starts now; this one finishes as its
            # copies end.
            with self._async_load_lock:
                self._copying_async_loads[req_meta.req_id] = (
                    req_meta,
                    deque(load.pending),
                    load.chunk_keys,
                    load.batches,
                )
            load.pending.clear()
            self._settle_copying_async_loads()
            return
        unconfirmed = self._settle_leased(load, True)
        if unconfirmed is not None:
            self._handle_unavailable_kv(unconfirmed)
            return
        self._leased_load_done(req_meta, load.chunk_keys, load.batches)

    def _leased_load_done(
        self, req_meta: MaruReqMeta, chunk_keys: list[str], batches: int
    ) -> None:
        """Record a leased load whose every READ and GPU copy succeeded, and
        report an async one finished."""
        ct = self._kv_chunk_tokens
        start, end = self._node_load_range(req_meta)
        first = start // ct
        # Boundary chunks were loaded only in part; leave them eligible for
        # the existing store path.
        full_first = (start + ct - 1) // ct - first
        full_end = end // ct - first
        with self._async_load_lock:
            loaded = self._loaded_request_keys.get(req_meta.req_id)
            if loaded is not None and loaded[0] is req_meta:
                loaded[1].update(chunk_keys[full_first:full_end])
        if req_meta.async_load:
            logger.info(
                "Maru: async load of %d chunks in %d batch(es) for req %s",
                len(chunk_keys),
                batches,
                req_meta.req_id,
            )
            with self._async_load_lock:
                self._async_load_done.add(req_meta.req_id)

    def _free_async_load_slots(self, handler: Any, n: int) -> bool:
        """Give back the copying async loads' batches whose copies ended and, while
        fewer than ``n`` slots are free, wait for the oldest of them; with
        none copying, take the oldest READ in flight (loader thread). False
        once the worker stopped."""
        if not (self._copying_async_loads or self._node_reads):
            return self._stopped is None
        self._settle_copying_async_loads()
        while (self._copying_async_loads or self._node_reads) and self._stopped is None:
            capacity = handler.retrieve_capacity(n)
            if capacity is None or capacity >= n:
                break
            if not self._copying_async_loads:
                self._finish_node_read(self._node_reads.popleft())
            elif not self._settle_copying_async_loads(wait=True):
                break
        return self._stopped is None

    def _finish_node_reads(self, keep: int = 0) -> None:
        """Take the answers of the loads left with a READ in flight (loader
        thread): those answered, then the oldest until ``keep`` are left."""
        while self._node_reads:
            error = None
            for fetch in self._node_reads:
                try:
                    if self._stopped is not None or fetch.started.done():
                        break
                except Exception as e:
                    error = e
                    break
            else:
                if len(self._node_reads) <= keep:
                    return
                fetch = self._node_reads[0]
            self._node_reads.remove(fetch)
            self._finish_node_read(fetch, error)

    def _finish_node_read(
        self, fetch: _NodeRead, error: Exception | None = None
    ) -> None:
        """Take a previous load's last READ and account for that load."""
        load, batch = fetch.load, fetch.batch
        req_meta = load.req_meta
        try:
            if self._stopped is not None:
                return
            if error is not None:
                load.window.append((batch, fetch.started))
                self._fail_leased(load, batch.rest, error)
            elif self._take_leased_read(load, batch, fetch.started):
                self._end_leased_load(load)
        except Exception as e:
            if self._stopped is not None:
                return
            try:
                self._async_load_failed(req_meta, e, [load.pending])
            except Exception:
                if self._stopped is None:
                    raise
                logger.exception(
                    "Maru: READ cleanup failed for req %s", req_meta.req_id
                )
        finally:
            self._kept_if_stopped(fetch)
            self._async_load_accounted(req_meta.req_id)

    def _settle_copying_async_loads(self, wait: bool = False) -> bool:
        """Give back the batches of copying async loads whose copies ended, oldest
        first, and report each request once its last batch has.

        Args:
            wait: Wait first for the oldest batch still copying.

        Returns:
            Whether a batch was waited for. A CUDA error from a wait or query
            stops the worker, and every copying async load keeps its batches; a
            stopped worker gives none back.
        """
        if self._stopped is not None:
            return False
        waited = False
        if wait:
            with self._async_load_lock:
                oldest = next(
                    (
                        (req_id, load[1][0])
                        for req_id, load in self._copying_async_loads.items()
                        if load[1]
                    ),
                    None,
                )
            if oldest is None:
                return False
            req_id, batch = oldest
            try:
                batch[0].synchronize()
            except Exception as e:
                self._copying_async_load_failed(req_id, e, batch)
                return False
            waited = True
        released: list[Any] = []
        finished = []
        failed = None
        with self._async_load_lock:
            for req_id, load in list(self._copying_async_loads.items()):
                pending = load[1]
                try:
                    while pending and self._stopped is None and pending[0][0].query():
                        released.append(pending.popleft()[1])
                except Exception as e:
                    failed = (req_id, e, pending[0])
                    break
                if self._stopped is not None:
                    break
                if not pending:
                    finished.append(self._copying_async_loads.pop(req_id))
        self._release_reads(released)
        for req_meta, _, chunk_keys, batches in finished:
            self._leased_load_done(req_meta, chunk_keys, batches)
        if failed is not None:
            self._copying_async_load_failed(*failed)
            return False
        return waited

    def _copying_async_load_failed(
        self, req_id: str, error: BaseException, batch: tuple[Any, list[Any], Any]
    ) -> None:
        """A wait or query of a copying ``batch`` of ``req_id`` failed. A CUDA
        error stops the worker: none of the copying async loads is known to have
        ended, and all keep their batches. Otherwise, as a leased batch's
        failed wait, the load is recomputed from that batch and its batches
        keep their slots."""
        if self._stop_if_unconfirmed(error, batch, req_id=req_id):
            return
        logger.error(
            "Maru: could not wait for queued load copies of req %s: %s", req_id, error
        )
        with self._async_load_lock:
            load = self._copying_async_loads.pop(req_id, None)
        if load is None:
            return
        req_meta, pending, *_ = load
        rest = pending[0][2] if pending else req_meta
        pending.clear()
        self._handle_unavailable_kv(rest)

    def _leased_batch_size(self, handler: Any, chunks: int, offthread: bool) -> int:
        """Chunks the next leased batch may hold without waiting."""
        capacity = handler.retrieve_capacity(chunks)
        return chunks if capacity is None else int(capacity)

    def _drain_load_stream(
        self, stream: Any, *held: Any, req_id: str | None = None
    ) -> bool:
        """Wait for the copies queued on a load stream (None: the load stream).

        Returns:
            False if waiting failed. After a CUDA error the copies are
            unconfirmed: the worker stops and keeps ``held``.
        """
        target = stream if stream is not None else self._load_stream
        if target is None:
            return True
        try:
            target.synchronize()
        except Exception as e:
            if not self._stop_if_unconfirmed(e, *held, req_id=req_id):
                logger.error(
                    "Maru: could not wait for queued load copies", exc_info=True
                )
            return False
        return True

    def _stop_if_unconfirmed(
        self, error: BaseException, *held: Any, req_id: str | None = None
    ) -> bool:
        """Stop the worker if ``error`` is a CUDA error from a GPU copy or a
        wait: the copies may still run. ``held`` (what they may use beyond
        the worker's own state) and the worker are kept until the process
        exits, and every later connector call raises _UnconfirmedCopyError.

        Every copy, kernel launch, pointer table upload, event record or query
        and stream wait goes through here: an except on its path, ``_checked``
        where none surrounds it, or ``_trace_error`` for timing event records,
        queries and waits. Calls that queue and wait for nothing need not:
        stream and event creation (the timing clock's included),
        ``set_device``, ``current_stream``, and pinning a slot mapping (a host
        allocation before the path's first copy, see
        ``_pin_slot_mapping_for_async_h2d``).

        Returns:
            Whether the worker stopped; other errors are the caller's.
        """
        if not _unconfirmed(error):
            return False
        _KEPT_UNTIL_EXIT.append((self, held))
        of = f" of req {req_id}" if req_id else ""
        with self._stop_lock:
            if self._stopped is not None:
                return True
            self._stopped = f"GPU copies{of} could not be confirmed finished ({error})"
        if self._node_mode and self._handler is not None:
            self._handler.stop()
        logger.error(
            "Maru: %s; stopping the worker, as vLLM would reuse blocks the copies "
            "may still use (what they use is kept)",
            self._stopped,
        )
        return True

    def _checked(self, call: Callable[..., Any], *args: Any, held: Any = None) -> Any:
        """``call(*args)``, a CUDA call that no classifying except surrounds;
        a CUDA error stops the worker and keeps ``held``."""
        try:
            return call(*args)
        except Exception as e:
            if self._stop_if_unconfirmed(e, held):
                raise _UnconfirmedCopyError(self._stopped) from e
            raise

    def _trace_error(self, error: Exception) -> None:
        """An error a timing event's record, query or wait raised: a CUDA
        error stops the worker, as earlier copies are unconfirmed."""
        self._stop_if_unconfirmed(error)

    def _kept_if_stopped(self, *objects: Any) -> bool:
        """Gate of everything that gives something back: pages, read leases,
        staging, stores, refs, reports. Once the worker stopped, ``objects``
        are kept until the process exits instead.

        A call already past its own stop check finishes its one issue, and
        what that issue uses meets this gate when given back. A give-back
        that runs after its own copies' wait succeeded is safe even if
        another thread stops the worker meanwhile, as those copies ended, so
        no lock orders the two.
        """
        if self._stopped is None:
            return False
        _KEPT_UNTIL_EXIT.append((self, objects))
        return True

    def _raise_if_stopped(self) -> None:
        if self._stopped is not None:
            raise _UnconfirmedCopyError(self._stopped)

    def _release(self, infos: Any, handler: Any = None) -> None:
        """Give back the read leases of ``infos``; kept once stopped."""
        if not self._kept_if_stopped(infos):
            (handler or self._handler).release_retrieved(infos)

    def _store_objects(
        self, keys: list[str], handles: list, handler: Any = None
    ) -> list[bool]:
        """``batch_store`` of ``keys``; once stopped nothing is stored and
        the handles are kept."""
        if self._kept_if_stopped(handles):
            return [False] * len(keys)
        return list((handler or self._handler).batch_store(keys, handles))

    def _handle_unavailable_kv(
        self, req_meta: MaruReqMeta, error: Exception | None = None
    ) -> None:
        """Mark an async load as failed so the scheduler recomputes it.

        The request's blocks are reported through
        ``get_block_ids_with_load_errors`` (vLLM resets its computed-token
        count), or with several groups its id (``_report_failed_load``), and
        the request id through ``get_finished_loading`` (vLLM resumes it from
        WAITING_FOR_REMOTE_KVS). maru_node sync loads also
        report errors, but only for their externally allocated blocks.
        ``error``: why, for those (a maru_node read miss, ``_LoadMissError``).
        A stopped worker reports nothing.
        """
        if self._stopped is not None:
            return
        self._trace_load_failed(req_meta)
        self._note_failed_sync_load(req_meta)
        if self._node_mode and not req_meta.is_store:
            what = "KV not readable" if self._node_mode else "CPU replica unavailable"
            self._fail_load(req_meta, error or RuntimeError(f"{what} during load"))
            return
        if not req_meta.async_load:
            return
        with self._async_load_lock:
            self._report_failed_load(req_meta, self._loaded_blocks(req_meta))
            self._async_load_done.add(req_meta.req_id)

    def _report_failed_load(self, req_meta: MaruReqMeta, blocks: list[int]) -> None:
        """Record a failed load for vLLM; the caller holds ``_async_load_lock``.

        An async load of a model with several KV cache groups is reported by
        its request id (``get_transfer_results``): block ids are unique only
        within a group, and vLLM 0.32 stops the engine on a block-level
        failure with several groups. vLLM 0.30 takes either and recomputes
        such a request from its first token. Other loads report their blocks.
        """
        if req_meta.async_load and req_meta.group_block_ids:
            self._failed_recv_req_ids.add(req_meta.req_id)
        else:
            self._failed_load_blocks.update(blocks)

    def _loaded_blocks(self, req_meta: MaruReqMeta) -> list[int]:
        """Blocks a failed load of ``req_meta`` should have filled.

        With several groups: every group's blocks over the tokens Maru loads,
        ``[load_start_token, end)``. Never the null block (id 0), which every
        request holds; nor a block vLLM's own prefix cache already filled,
        which other requests may share; nor one this step computes. vLLM
        recomputes every request that holds a reported block.
        """
        if not req_meta.group_block_ids:
            return req_meta.block_ids
        end = req_meta.load_end_token
        if end is None:
            end = req_meta.num_matched_chunks * self._kv_chunk_tokens
        first = req_meta.load_start_token // self._block_size
        last = -(-end // self._block_size)
        return [b for ids in req_meta.group_block_ids for b in ids[first:last] if b]

    def _node_load_range(self, req_meta: MaruReqMeta) -> tuple[int, int]:
        """Only externally allocated tokens may be copied or invalidated."""
        end = req_meta.load_end_token
        if end is None:
            end = req_meta.num_matched_chunks * self._kv_chunk_tokens
        return req_meta.load_start_token, min(
            end, len(req_meta.block_ids) * self._block_size
        )

    def _fail_load(self, req_meta: MaruReqMeta, exc: Exception) -> None:
        """Contain one request's load failure instead of letting it raise.

        vLLM calls ``start_load_kv`` outside its own try, so an exception
        from a load path (e.g. an unrecognized-layout refusal from inject)
        would kill the engine. Report the affected blocks, or the request
        ID for an async load with several KV cache groups. For an async
        load, also signal receive completion so vLLM can apply its load
        failure policy.
        """
        if self._stopped is not None:
            return
        self._trace_load_failed(req_meta)
        # A node read that missed for an expected reason is a warning
        expected = isinstance(exc, _LoadMissError) and exc.expected
        logger.log(
            logging.WARNING if expected else logging.ERROR,
            "Maru load failed for req %s (%s); recomputing",
            req_meta.req_id,
            exc,
        )
        self._note_failed_sync_load(req_meta)
        with self._async_load_lock:
            blocks = self._loaded_blocks(req_meta)
            # Several groups' blocks are already those of the load range.
            if self._node_mode and not req_meta.group_block_ids:
                start, end = self._node_load_range(req_meta)
                blocks = blocks[
                    start // self._block_size : (end + self._block_size - 1)
                    // self._block_size
                ]
            self._report_failed_load(req_meta, blocks)
            if req_meta.async_load:
                self._async_load_done.add(req_meta.req_id)

    def _note_failed_sync_load(self, req_meta: MaruReqMeta) -> None:
        """Stop storing a request whose sync load failed.

        A sync load fills its request's KV in the step that computes it, so
        after a failure the forward pass reads blocks the load never filled.
        An async load fails before its request computes anything, and vLLM
        recomputes the request, so what it stores afterwards is sound; a
        layerwise-overlap activation records its own failures.

        The loader thread copies an async load in batches through
        ``_load_packed``, the routine sync loads use. ``_load_packed`` reports
        a request with ``async_load`` finished when it returns, so each batch
        goes with ``async_load=False`` and the loader thread reports the load
        once every batch's copy has ended. A failed batch thus looks like a
        sync load here; its request's id, whose async load is in flight, tells
        it apart.
        """
        if req_meta.is_store or req_meta.async_load:
            return
        with self._async_load_lock:
            if req_meta.req_id in self._inflight_async_load_req_ids:
                return
        self._unsound_kv_req_ids.add(req_meta.req_id)

    def use_scheduler_layout(self, layout_suffix: str | None) -> None:
        """Store and load under the key suffix the scheduler looks chunks up
        under (cxl). Its namespace names the settings the scheduler holds,
        and a model can rewrite them where a worker loads it, as DeepSeek-V4.1
        writes its packed fp8_ds_mla into the KV cache dtype. None on
        maru_node, whose scheduler takes the workers' namespace instead."""
        if layout_suffix is None or layout_suffix == self._layout_suffix:
            return
        logger.info(
            "Maru stores under the scheduler's cxl key suffix %s, not %s, which "
            "this worker computed from its settings after the model loaded",
            layout_suffix,
            self._layout_suffix,
        )
        self._layout_suffix = layout_suffix

    def want_step_credit(self, metadata: MaruConnectorMetadata) -> None:
        """Ask the node, before the step's forward pass, for the pages its
        stores take, so the credit is at hand when they come (maru_node).
        Write-behind stores a prompt's chunks in the step that completes it."""
        self._raise_if_stopped()
        if not self._node_mode or self._handler is None or not self._stores_anything():
            return
        ct = self._kv_chunk_tokens
        step = behind = requests = 0
        for req_meta in self._store_entries(metadata):
            total = len(req_meta.token_ids) // ct
            chunks = _step_chunks(req_meta, ct, total)
            step += len(chunks)
            requests += len(chunks) > 0
            if chunks and chunks.stop >= total:
                behind += max(0, chunks.stop - req_meta.store_start_token // ct)

        # Write-behind holds a prompt's chunks for its last step on the store
        # kernel only; the per-layer path stores each step's chunks
        behind_ok = self._write_behind and not self._store_kernel_unusable

        def count(full: bool) -> int:
            return behind if behind_ok and full else step

        if self._multi_group:
            caches = {c.group.group_id: c for c in self._group_caches}
            pages = sum(
                requests
                if g.kind == GROUP_MAMBA
                else count(g.kind == GROUP_FULL)
                * self._group_chunk_pages(g, len(caches[g.group_id].spans))
                for g in self._kv_groups
                if g.kind != GROUP_SKIP and self._stores(g) and g.group_id in caches
            )
        elif self._use_layerwise:
            pages = step * (self._num_layers + 1)
        else:
            pages = count(True)
        if pages:
            try:
                self._handler.want_credit(pages)
            except Exception:
                logger.debug("asking for the step's credit failed", exc_info=True)

    def _store_entries(self, metadata: MaruConnectorMetadata) -> list[MaruReqMeta]:
        """The store entries of ``metadata``, but none of a request whose load
        failed in the step it computes in."""
        return [
            r
            for r in metadata.requests
            if r.is_store and r.req_id not in self._unsound_kv_req_ids
        ]

    def _abort_step_loads(self, metadata: MaruConnectorMetadata) -> None:
        """Handle loads the worker could not start in this step.

        With no handler or attention layers, a request waiting for KV still
        needs a receive completion. With several groups, report every matched
        load that failed because vLLM already counted its tokens as computed.

        Args:
            metadata: The step's connector metadata.
        """
        for req_meta in metadata.requests:
            if (
                self._multi_group
                and not req_meta.is_store
                and req_meta.num_matched_chunks > 0
            ):
                self._fail_load(
                    req_meta, RuntimeError("worker MaruHandler unavailable")
                )
            else:
                self._handle_unavailable_kv(req_meta)

    def _schedule_async_loads(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        entries: list[tuple[MaruReqMeta, int, torch.Tensor, list[Any]]],
    ) -> None:
        """Run between-step loads on the dedicated stream, one event per request.

        These requests wait in WAITING_FOR_REMOTE_KVS, so the copies
        never compete with the current batch's compute; completion is polled
        via ``get_finished_loading``. CPU or heterogeneous device layouts fall back to
        an immediate synchronous load reported as instantly finished.
        """
        attn_metadata = self._last_attn_metadata
        devices = {layer.device for _, layer, _ in layers}
        device = next(iter(devices)) if len(devices) == 1 else None
        if device is None or device.type != "cuda" or not torch.cuda.is_available():
            self._load_sync(layers, entries, attn_metadata)
            self._release_reads([infos for *_, infos in entries])  # copied
            with self._async_load_lock:
                for req_meta, *_ in entries:
                    self._async_load_done.add(req_meta.req_id)
            return

        if self._load_stream is None or self._load_stream_device != device:
            # Highest priority: cache-hit loads gate TTFT directly.
            self._load_stream = torch.cuda.Stream(device=device, priority=-1)
            self._load_stream_device = device
        load_stream = self._load_stream

        for req_meta, num_chunks, slot_mapping, infos in entries:
            if self._kept_if_stopped(infos):
                continue  # never queued
            slot_mapping = self._pin_slot_mapping_for_async_h2d(slot_mapping)
            refs: list[Any] = [infos, slot_mapping]  # what the queued copies use
            try:
                with torch.cuda.stream(load_stream):
                    slot_mapping_gpu = slot_mapping.to(device, non_blocking=True)
                    refs.append(slot_mapping_gpu)
                    for li, (layer_name, kv_cache_layer, _) in enumerate(layers):
                        base = li * num_chunks
                        for chunk_start, run_chunks, run_view in self._chunk_runs(
                            infos[base : base + num_chunks]
                        ):
                            chunk_tensor = torch.frombuffer(
                                run_view, dtype=kv_cache_layer.dtype
                            )
                            token_start = chunk_start * self._kv_chunk_tokens
                            a, b = self._rows(
                                req_meta,
                                token_start,
                                run_chunks * self._kv_chunk_tokens,
                            )
                            if a == b:
                                continue
                            src = chunk_tensor.to(device, non_blocking=True)
                            refs.append(src)
                            self._inject_kv_into_layer(
                                kv_cache_layer,
                                src,
                                slot_mapping_gpu[token_start + a : token_start + b],
                                attn_metadata,
                                layer_name,
                                num_chunks=run_chunks,
                                **self._node_rows(a, b),
                            )
                            refs.pop()  # reused only in the stream's order
                    event = torch.cuda.Event()
                    event.record(load_stream)
            except Exception as e:
                if self._stop_if_unconfirmed(e, refs, req_id=req_meta.req_id):
                    continue
                # Copies queued before the failure end before it is reported
                if self._drain_load_stream(load_stream, refs, req_id=req_meta.req_id):
                    self._release_reads(infos)
                self._fail_load(req_meta, e)
                continue
            with self._async_load_lock:
                self._async_load_events[req_meta.req_id] = event
                self._async_load_refs[req_meta.req_id] = [
                    infos,
                    slot_mapping,
                    slot_mapping_gpu,
                ]
            logger.info(
                "Maru: async-load scheduled %d layers x %d chunks "
                "(%d tokens) for req %s",
                len(layers),
                num_chunks,
                num_chunks * self._kv_chunk_tokens,
                req_meta.req_id,
            )

    def get_finished_loading(self) -> set[str] | None:
        """Return req ids whose async loads completed since the last call.

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished.
        """
        self._raise_if_stopped()
        # Also when no step loads: a read goes back once its copies end
        self._release_completed_load_refs()
        self._settle_copying_async_loads()
        self._raise_if_stopped()  # an async load's query may have stopped it
        released: list[Any] = []
        with self._async_load_lock:
            # Also a stop made while this thread waited for the lock
            self._raise_if_stopped()
            done = set(self._async_load_done)
            self._async_load_done.clear()
            for req_id, event in list(self._async_load_events.items()):
                # A query that succeeds means the copies ended, whichever
                # thread asks: what they used can go
                if self._copies_ended(event, req_id):
                    done.add(req_id)
                    del self._async_load_events[req_id]
                    released.append(self._async_load_refs.pop(req_id, None))
        self._release_reads(released)
        if self._timing:
            self._poll_trace()
            self._raise_if_stopped()  # a timing query may have stopped it
            for req_id in done:
                key = (req_id, self._trace_attempts.get(req_id, 0))
                self._trace_worker_req(
                    "recv_reported",
                    req_id,
                    batch=len(done),
                    success=int(key not in self._trace_failed),
                )
                self._trace_failed.discard(key)
                self._trace_attempts.pop(req_id, None)
        return done or None

    @_best_effort
    def _trace_forget_finished(self, finished_req_ids):
        if not self._timing:
            return
        with self._async_load_lock:
            active = (
                self._inflight_async_load_req_ids
                | self._async_load_events.keys()
                | self._copying_async_loads.keys()
                | self._async_load_done
            )
        stale = finished_req_ids - active
        for req_id in stale:
            self._trace_attempts.pop(req_id, None)
        self._trace_failed.difference_update(
            {key for key in self._trace_failed if key[0] in stale}
        )

    @_best_effort
    def _poll_trace(self):
        if self._trace_poller is not None:
            self._trace_poller.poll()

    @_best_effort
    def _trace_load_failed(self, req_meta: MaruReqMeta) -> None:
        if not self._timing or req_meta.is_store:
            return
        key = (req_meta.req_id, req_meta.trace_attempt)
        if key not in self._trace_failed:
            self._trace_failed.add(key)
            self._trace_worker_req(
                "load_failed", req_meta.req_id, attempt=req_meta.trace_attempt
            )

    def get_finished_saving(self, finished_req_ids: set[str]) -> set[str] | None:
        """Return finished requests whose write-behind stores have drained.

        ``request_finished`` transfers ownership of a finished request's GPU
        blocks to the connector. A request ID may be presented only once by
        vLLM, so remember it until every key associated with that request has
        finished its D2H and ``batch_store`` registration. Store failures also
        release the request: they make that cache entry unavailable, but must
        never leak GPU blocks.

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished; no queued store is issued then.
        """
        self._raise_if_stopped()
        self._trace_forget_finished(finished_req_ids)
        recv_only = self._recv_only_finished_req_ids & finished_req_ids
        self._recv_only_finished_req_ids.difference_update(recv_only)
        finished_req_ids = finished_req_ids - recv_only
        if not self._write_behind:
            with self._async_load_lock:
                for req_id in finished_req_ids | recv_only:
                    self._loaded_request_keys.pop(req_id, None)
            return None
        queued = self._queued_store_batches
        self._queued_store_batches = []
        for kernel, metadata in queued:
            self._store_packed_slabs_write_behind(kernel, metadata)
        with self._async_load_lock:
            for req_id in finished_req_ids | recv_only:
                self._loaded_request_keys.pop(req_id, None)
        with self._store_lock:
            self._finished_store_requests.update(finished_req_ids)
            done = {
                req_id
                for req_id in self._finished_store_requests
                if req_id not in self._request_pending_store_keys
            }
            self._finished_store_requests.difference_update(done)
        return done or None

    def handle_preemptions(self, metadata: MaruConnectorMetadata) -> None:
        """Drain transfers before the scheduler reclaims the blocks they write.

        vLLM calls this before the step's forward and before
        ``get_finished_loading``, so it covers both ways vLLM can reclaim a
        request's blocks during an async load:

        - Preemption returns the blocks to the pool right away.
        - A request that finished or was aborted during its async load keeps its blocks
          until the connector reports its load complete, and vLLM frees them
          the moment that report arrives.

        Metadata registration may continue in the background because it no
        longer reads the GPU cache. Only the store stream must be complete at
        this boundary.

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished, here too if a load copy into reclaimed blocks or a
                store copy from preempted blocks cannot be waited for.
        """
        self._raise_if_stopped()
        # Async receives have no new store reads; stores from before a
        # preemption were drained at that preemption. Do not synchronize the
        # shared store stream for recv-only aborts (it may serve other requests).
        self._recv_only_finished_req_ids.update(metadata.recv_only_finished_req_ids)
        with self._async_load_lock:
            for req_id in (
                metadata.preempted_req_ids
                | metadata.finished_req_ids
                | metadata.recv_only_finished_req_ids
            ):
                self._loaded_request_keys.pop(req_id, None)
        # A preempted request loads again when it resumes.
        self._unsound_kv_req_ids.difference_update(
            metadata.preempted_req_ids | metadata.finished_req_ids
        )
        if (
            self._write_behind
            and metadata.preempted_req_ids
            and self._store_stream is not None
        ):
            try:
                self._store_stream.synchronize()
            except Exception as e:
                # They may still read the preempted blocks
                if self._stop_if_unconfirmed(e, self._store_staging):
                    raise _UnconfirmedCopyError(self._stopped) from e
                raise

        if not self._layerwise_overlap:
            return
        if metadata.preempted_req_ids:
            self._drain_layerwise_copies(metadata.preempted_req_ids, report=False)
        if metadata.finished_req_ids:
            self._drain_layerwise_copies(metadata.finished_req_ids, report=True)

    def _drain_layerwise_copies(self, req_ids: set[str], report: bool) -> None:
        """Complete the queued copies of requests losing their blocks.

        Entries whose copies were never issued are simply dropped — a
        preempted request redoes the match/load handshake on fresh blocks, and
        a finished one wants nothing. Copies already queued off-thread are
        writing into blocks about to be reassigned, so they are drained first.
        Preemption and abort are both rare, so paying a synchronize is the
        right trade.

        Args:
            req_ids: Requests whose blocks the scheduler is reclaiming.
            report: Whether the reclaim is waiting on a completion report.
                The gate releases a request once its first layer lands, so a
                request that will never run a forward still owes its remaining
                layers before that report may go out. The report is still
                owed — withholding it strands the blocks — so it is queued
                here, now that the copies are complete. A request whose gate
                fired in an earlier step is drained without reporting again:
                vLLM has already freed it and would reject a second report.
                A load still running on the background thread has no copies to
                drain yet, so the abort is recorded against it instead and the
                loader honours it once it has queued them.
        """
        drain: list[torch.cuda.Event] = []
        owed: set[str] = set()
        dropped: list[Any] = []
        with self._async_load_lock:
            for req_id in req_ids:
                dropped.append(self._async_layerwise_loads.pop(req_id, None))
                pre_issued = self._async_layerwise_events.pop(req_id, None)
                if not pre_issued:
                    if report and req_id in self._inflight_async_load_req_ids:
                        self._abandoned_req_ids.add(req_id)
                    continue
                drain.extend(pre_issued.values())
                if report and self._async_load_events.pop(req_id, None) is not None:
                    dropped.append(self._async_load_refs.pop(req_id, None))
                    owed.add(req_id)
        error = _drain_events(drain)
        if error is not None:
            # The blocks go to other requests: stop before vLLM runs them
            self._stop_if_unconfirmed(error, dropped, req_id=", ".join(sorted(req_ids)))
            raise _UnconfirmedCopyError(self._stopped) from error
        # Never issued, or their copies ended: the reads can go
        self._release_reads(dropped)
        if owed:
            with self._async_load_lock:
                self._async_load_done |= owed

    def take_failed_load_blocks(self) -> set[int]:
        """Return (and clear) block ids whose load failed."""
        self._raise_if_stopped()
        with self._async_load_lock:
            failed = self._failed_load_blocks
            self._failed_load_blocks = set()
        return failed

    def take_failed_recv_req_ids(self, finished: set[str]) -> set[str]:
        """Return (and clear) the failed async loads among ``finished``.

        A failure is recorded with its completion (``_async_load_done``) under
        one lock, so one recorded after ``finished`` was taken is reported
        with the completion that follows: vLLM wants a failed request in
        the same report as its completion.
        """
        self._raise_if_stopped()
        with self._async_load_lock:
            failed = self._failed_recv_req_ids & finished
            self._failed_recv_req_ids -= failed
        return failed

    def handshake_metadata(self) -> MaruHandshakeMetadata | None:
        """The namespace and transfer modes this node worker uses.

        A cxl worker sends nothing: it stores under the key suffix its
        scheduler sends with each step (use_scheduler_layout).
        """
        if self._node_mode:
            return MaruHandshakeMetadata(
                self._extra_config["maru_cache_namespace"],
                async_load=self._async_load,
                async_store=self._write_behind,
                group_formats=tuple(g.node_format_suffix for g in self._kv_groups)
                if self._multi_group
                else (),
            )
        return None

    def _load_sync(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        prepared_requests: list[tuple[MaruReqMeta, int, torch.Tensor, list[Any]]],
        attn_metadata: AttentionMetadata,
    ) -> int:
        """Inject prepared CXL chunks synchronously on the current stream.

        Returns:
            How many of the requests it took: the rest once the worker stops.

        Raises:
            _UnconfirmedCopyError: A copy raised a CUDA error; the worker
                stopped.
        """
        for n, (req_meta, num_chunks, slot_mapping, infos) in enumerate(
            prepared_requests
        ):
            if self._stopped is not None:
                return n
            refs: list[Any] = [infos]  # what the queued copies use
            try:
                for li, (layer_name, kv_cache_layer, _) in enumerate(layers):
                    base = li * num_chunks
                    for ci in range(num_chunks):
                        info = infos[base + ci]
                        chunk_tensor = torch.frombuffer(
                            info.view, dtype=kv_cache_layer.dtype
                        )
                        chunk_start = ci * self._kv_chunk_tokens
                        a, b = self._rows(req_meta, chunk_start, self._kv_chunk_tokens)
                        if a == b:
                            continue
                        chunk_slots = slot_mapping[chunk_start + a : chunk_start + b]
                        src = chunk_tensor.to(kv_cache_layer.device)
                        slots = chunk_slots.to(kv_cache_layer.device)
                        refs[1:] = [src, slots]
                        self._inject_kv_into_layer(
                            kv_cache_layer,
                            src,
                            slots,
                            attn_metadata,
                            layer_name,
                            **self._node_rows(a, b),
                        )
            except Exception as e:
                if self._stop_if_unconfirmed(e, refs, req_id=req_meta.req_id):
                    raise _UnconfirmedCopyError(self._stopped) from e
                self._fail_load(req_meta, e)
        return len(prepared_requests)

    def _load_packed(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        prepared_requests: list[tuple[MaruReqMeta, int, torch.Tensor, list[Any]]],
        attn_metadata: AttentionMetadata,
        stream: Any = None,
        wait: bool = True,
    ) -> set[str]:
        """Load packed slabs directly when pinned, or through a device copy.

        The KV_2LTD slab (``[2, num_layers, chunk_tokens, hidden]``) is handed
        whole to ``multi_layer_kv_transfer``, which reads the pinned
        CXL host memory directly (UVA) and scatters all layers into the paged
        GPU cache in one kernel per chunk — the same no-staging path LMCache's
        ``VLLMPagedMemGPUConnectorV2.to_gpu`` uses. This avoids both v1's
        per-(layer, chunk) copies and the reverted GPU-staging OOM. A slab
        whose region failed CUDA registration is first copied to the device,
        one chunk at a time, and then placed by the same kernel. If the kernel
        is available, a partial chunk is copied on the load stream and placed
        per layer. Without a kernel, the load copies each slab to the device
        and injects its per-layer slices. A pinned slab can be copied ahead on
        a side stream, overlapping the previous chunk's injects (see
        ``_CopyAhead``).

        Async (between-step) requests are marked finished immediately (the
        transfer completes on the current stream before this returns), so
        they take ``wait=True``.

        Args:
            layers: ``(name, kv_cache, layer index)`` per attention layer.
            prepared_requests: ``(request, chunks, slot mapping, infos)``.
            attn_metadata: The step's attention metadata.
            stream: The loader thread's CUDA stream. It can copy directly
                into the waiting request's blocks. None queues copies on
                the load stream after the compute stream.
            wait: Wait for the copies before returning. A loader thread that
                pipelines its batches passes False and waits on an event.

        Returns:
            Ids of the requests whose copy failed. With ``wait`` they are
            reported here once the copies ended; otherwise the caller reports
            them after its own drain.

        Raises:
            _UnconfirmedCopyError: A copy or the wait for them raised a CUDA
                error; the worker stopped and keeps what they use.
        """
        assert wait or not any(r.async_load for r, *_ in prepared_requests)
        attn = attn_metadata if attn_metadata is not None else self._last_attn_metadata
        num_layers = len(layers)
        ct = self._kv_chunk_tokens
        kernel = (
            self._loader_kernel_ctx(layers, attn, stream)
            if stream is not None
            else self._checked(self._packed_load_kernel_ctx, layers, attn)
        )

        # Queue all per-chunk transfers on a dedicated high-priority stream and
        # sync once at the end — mirrors LMCache batched_to_gpu (per-chunk
        # multi_layer_kv_transfer on its load_stream, one synchronize). Keeps
        # the per-chunk launches pipelined instead of serializing on the compute
        # stream. Falls back to the current stream on CPU/non-CUDA.
        dev = layers[0][1].device
        use_stream = kernel is not None or (
            dev.type == "cuda" and torch.cuda.is_available()
        )
        load_stream = None
        if use_stream:
            if stream is not None:
                load_stream = stream
            else:
                if self._load_stream is None or self._load_stream_device != dev:
                    self._load_stream = torch.cuda.Stream(device=dev, priority=-1)
                    self._load_stream_device = dev
                load_stream = self._load_stream
                self._checked(load_stream.wait_stream, torch.cuda.current_stream(dev))
            stream_ctx = torch.cuda.stream(load_stream)
        else:
            import contextlib

            stream_ctx = contextlib.nullcontext()

        dtype = layers[0][1].dtype
        failed: set[str] = set()
        # Reported only once the copies queued before them have ended
        failures: list[tuple[MaruReqMeta, Exception]] = []
        ready: list[str] = []
        # What the queued copies use: the reads, slot mappings and the device
        # slab in use (one dropped after its copy is queued is reused by the
        # caching allocator only in its stream's order)
        refs: list[Any] = [infos for *_, infos in prepared_requests]
        if kernel is not None:
            # Its pointer table: uploaded on the caller's stream, read on the
            # load stream
            refs.append(kernel)
        loaded: list[tuple[str, int, Counter[str]]] = []
        copied_ahead: set[_CopyAhead] = set()
        with stream_ctx:
            for req_meta, num_chunks, slot_mapping, slab_infos in prepared_requests:
                if self._stopped is not None:
                    break
                chunks: Counter[str] = Counter()
                try:
                    if use_stream:
                        slot_mapping = self._pin_slot_mapping_for_async_h2d(
                            slot_mapping
                        )
                    refs.append(slot_mapping)
                    slot_gpu = slot_mapping.to(dev, non_blocking=use_stream)
                    refs.append(slot_gpu)
                    for ci in range(num_chunks):
                        slab_view = slab_infos[ci].view
                        chunk_index = ci
                        ranged = self._node_mode
                        if ranged:
                            start, end = self._node_load_range(req_meta)
                            chunk_index += start // ct
                        chunk_slots = slot_gpu[
                            chunk_index * ct : (chunk_index + 1) * ct
                        ]
                        # KV_2LTD host tensor aliasing CXL:
                        # [2, L, tokens, h], [1, L, tokens, h] for MLA
                        slab_host = torch.frombuffer(slab_view, dtype=dtype).view(
                            self._kv_planes, num_layers, ct, -1
                        )
                        if ranged:
                            lo = max(start - chunk_index * ct, 0)
                            hi = min(end - chunk_index * ct, ct)
                            chunk_slots = chunk_slots[lo:hi]
                            slab_host = slab_host[:, :, lo:hi]
                        # The kernel needs a slot per slab token: a ranged
                        # slice or a short last chunk goes per layer.
                        chunk_tokens = chunk_slots.numel()
                        if kernel is not None and chunk_tokens == ct:
                            ops, ptrs, pbs, block_size, head_size, fmt = kernel
                            # Registration can fail independently for each
                            # region; kernel availability alone does not make
                            # a host slab accessible to the GPU. Stage such a
                            # slab like the async path does, keeping one
                            # placement launch per chunk.
                            slab_src = slab_host
                            # A maru_node loader thread's kernel would hold
                            # SMs for its whole read of host memory and
                            # stall the forward beside it: the copy engine
                            # moves the slab first, as the async-load path does.
                            dma = stream is not None and self._node_mode
                            if dma or not slab_host.is_pinned():
                                slab_src = slab_host.to(dev, non_blocking=True)
                                chunks["staged"] += 1
                            refs.append(slab_src)
                            ops.multi_layer_kv_transfer(
                                slab_src,
                                ptrs,
                                chunk_slots,
                                dev,
                                pbs,
                                ops.TransferDirection.H2D,
                                fmt,
                                block_size=block_size,
                                head_size=head_size,
                            )
                            refs.pop()
                            chunks["kernel"] += 1
                        else:
                            # Fallback: per-layer slice -> inject (same slab).
                            if self._inject_slab_layers(
                                slab_host,
                                dev,
                                load_stream,
                                layers,
                                chunk_slots,
                                attn,
                                non_blocking=use_stream,
                                allow_copy_ahead=kernel is None,
                                copied_ahead=copied_ahead,
                                refs=refs,
                            ):
                                chunks["copied_ahead"] += 1
                            chunks["per_layer"] += 1
                        chunks["tokens"] += chunk_tokens
                except Exception as e:
                    if self._stop_if_unconfirmed(e, refs, req_id=req_meta.req_id):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    failures.append((req_meta, e))
                    failed.add(req_meta.req_id)
                    continue
                loaded.append((req_meta.req_id, num_chunks, chunks))
                if req_meta.async_load:
                    ready.append(req_meta.req_id)
        try:
            if not use_stream or failures:
                # Nothing waits for these copies on the stream the caller
                # syncs (if any), or a failed stage left one unlinked; the
                # caller releases the host slabs on return.
                for ahead in copied_ahead:
                    ahead.synchronize()
            if use_stream and wait:
                # Loads must complete before the forward pass reads the paged
                # cache (packed makes wait_for_layer_load a no-op).
                assert load_stream is not None
                load_stream.synchronize()
        except Exception as e:
            if self._stop_if_unconfirmed(e, refs, req_id=_req_ids(prepared_requests)):
                raise _UnconfirmedCopyError(self._stopped) from e
            raise
        for req_meta, e in failures:
            if wait:
                self._fail_load(req_meta, e)
            else:
                logger.error("Maru load copy failed for req %s: %s", req_meta.req_id, e)
        if ready:
            with self._async_load_lock:
                self._async_load_done.update(ready)

        for req_id, num_chunks, chunks in loaded:
            if chunks["kernel"] and chunks["per_layer"]:
                mode = f"kernel, {chunks['per_layer']} per layer"
            elif chunks["kernel"]:
                mode = "kernel"
            elif chunks["per_layer"]:
                mode = "fallback"
            else:
                mode = "0 chunks placed"
            if chunks["staged"]:
                mode += f", {chunks['staged']} chunks staged"
            if chunks["copied_ahead"]:
                mode += ", copied ahead"
            if not wait:
                mode += ", queued"
            (logger.info if wait else logger.debug)(
                "Maru: packed-loaded %d layers x %d chunks (%d tokens) for req %s (%s)",
                num_layers,
                num_chunks,
                chunks["tokens"],
                req_id,
                mode,
            )
            if self._timing:
                _emit_timing(
                    f"packed-load {mode} {num_layers}L x {num_chunks}c (req {req_id})"
                )
        return failed

    def _inject_slab_layers(
        self,
        slab_host: torch.Tensor,
        device: torch.device,
        load_stream: torch.cuda.Stream | None,
        layers: list[tuple[str, torch.Tensor, int]],
        chunk_slots: torch.Tensor,
        attn_metadata: Any,
        non_blocking: bool,
        copied_ahead: set[_CopyAhead] | None = None,
        trace: _CopyTiming | None = None,
        refs: list[Any] | None = None,
        *,
        allow_copy_ahead: bool = True,
    ) -> bool:
        """Copy one chunk slab to the device and inject it layer by layer.

        Loads without a placement kernel can overlap copies on a side stream
        (see ``_CopyAhead``). A partial chunk in a kernel load is copied in
        line on the load stream.

        Args:
            slab_host: The chunk's ``[2, num_layers, tokens, hidden]`` slab,
                ``[1, ...]`` for an MLA latent.
            device: The paged KV cache's device.
            load_stream: The stream the injects run on, or None for the
                current stream.
            layers: ``(name, kv_cache, layer index)`` per attention layer.
            chunk_slots: The chunk's slot mapping, on the device.
            attn_metadata: The step's attention metadata.
            non_blocking: Copy in line without waiting for the host.
            copied_ahead: Gets the ring before the slab's copy is queued on
                it, so that the caller can wait for the copy before it
                releases the slab, even if an inject fails.
            refs: The load's refs: holds the device slab while its injects
                are queued, so that a failure keeps it.
            allow_copy_ahead: Whether this load can use the copy-ahead ring.

        Returns:
            Whether the slab was copied ahead.
        """
        ahead = (
            self._copy_ahead_for(device, slab_host, load_stream)
            if allow_copy_ahead
            else None
        )
        if trace is not None:
            trace.begin(
                self._trace_poller,
                ahead.stream
                if ahead is not None
                else load_stream or torch.cuda.current_stream(device),
            )
        if ahead is None:
            slab_dev = slab_host.to(device, non_blocking=non_blocking)
            slot = None
        else:
            if copied_ahead is not None:
                copied_ahead.add(ahead)
            slab_dev, slot = ahead.stage(slab_host)
        if refs is not None:
            refs.append(slab_dev)
        try:
            for layer_name, kv_cache_layer, true_idx in layers:
                self._inject_kv_into_layer(
                    kv_cache_layer,
                    slab_dev[:, true_idx],
                    chunk_slots,
                    attn_metadata,
                    layer_name,
                    num_chunks=1,
                )
        finally:
            if ahead is not None:
                ahead.done(slot)
        if refs is not None:
            refs.pop()  # reused by the caching allocator only in stream order
        return ahead is not None

    def _copy_ahead_for(
        self,
        device: torch.device,
        slab: torch.Tensor,
        load_stream: torch.cuda.Stream | None,
    ) -> _CopyAhead | None:
        """The copy-ahead ring for a slab the fallback injects, or None.

        Only a whole, page-locked slab on a CUDA device is copied ahead. A
        pageable slab is staged by the driver, so its copy overlaps nothing,
        and part of a chunk is a strided slice. The ring belongs to the
        stream the injects run on, the load stream or else the current one,
        and to the calling thread: without a load stream, the engine and
        loader threads may both inject on the default stream.

        Args:
            device: The paged KV cache's device.
            slab: The host slab of one chunk.
            load_stream: The stream the load runs on, or None for the
                current stream.
        """
        if (
            self._load_copy_ahead == 0
            or device.type != "cuda"
            or not slab.is_contiguous()
            or not slab.is_pinned()
        ):
            return None
        consumer = load_stream or torch.cuda.current_stream(device)
        key = (device, consumer.cuda_stream, threading.get_ident())
        with self._copy_ahead_lock:
            ahead = self._copy_ahead.get(key)
            if ahead is None:
                ahead = _CopyAhead(device, consumer, self._load_copy_ahead)
                self._copy_ahead[key] = ahead
        return ahead

    def _loader_kernel_ctx(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        attn_metadata: Any,
        stream: Any,
    ) -> tuple | None:
        """Packed load args for a loader thread, built once per KV cache set.

        Building them uploads the layer pointer table to the GPU. On a loader
        thread that upload ran on its default stream, where it waited for the
        forward on the compute stream before every load could start. The
        table changes only when vLLM's KV caches do, so it is uploaded once,
        on the loader's stream, and the cache keeps the device copy alive for
        every later load.

        Args:
            layers: ``(name, kv_cache, layer index)`` per attention layer.
            attn_metadata: The step's attention metadata.
            stream: The loader thread's CUDA stream.

        Returns:
            The arguments of :meth:`_packed_load_kernel_ctx`, or None.
        """
        key = (
            layers[0][1].device,
            tuple((idx, kv.data_ptr()) for _, kv, idx in layers),
        )
        cached = self._loader_kernel_cache
        if cached is not None and cached[0] == key:
            return cached[1]
        with torch.cuda.stream(stream):
            ctx = self._packed_load_kernel_ctx(layers, attn_metadata)
        if self._node_mode and self._handler is None:
            return ctx  # page-locking unknown until connected: decide again
        self._loader_kernel_cache = (key, ctx)
        return ctx

    def _packed_load_kernel_ctx(
        self,
        layers: list[tuple[str, torch.Tensor, int]],
        attn_metadata: Any,
        layout: KVLayout | None = None,
    ) -> tuple | None:
        """Prepare multi_layer_kv_transfer args, or None to use the fallback.

        Returns ``(ops, kv_cache_pointers, page_buffer_size, block_size,
        head_size, engine_kv_format)`` when the fused no-staging kernel is
        usable: Flash layout, CUDA, and a built ``maru_kv_ops``. This is
        the DEFAULT packed load whenever available — it is not gated on any
        configuration knob. The pointer table is indexed by each layer's true
        ``_get_layer_index`` so it aligns with the slab's layer dimension.
        Works with whatever paged axis order vLLM chose: dimensions and the
        engine KV format both come from the layout resolved at registration,
        or from ``layout`` for one KV cache group's layers, whose third tuple
        item is then the layer's position in the group. vLLM 0.29+'s logical
        page has no ``EngineKVFormat``; its format is the pages' strides
        (``maru_kv_ops.LogicalPageFormat``), which the same entry point takes.
        """
        if self._node_mode and not self._lease_buffers_gpu_accessible():
            # A failed CUDA registration leaves node buffers pageable.
            return None
        device = layers[0][1].device
        if device.type != "cuda" or not torch.cuda.is_available():
            return None
        # No resolved layout, or one with no kernel form (the fused orders),
        # means we must not hand raw pointers to the kernel.
        layout = layout or self._kv_layout
        if layout is None or (layout.format_name is None and not layout.kv_packed):
            return None
        # No MLA, and no Triton but on a logical page (see _kernel_refused_by).
        # An MLA latent has no K/V planes for the kernel, also when no
        # metadata says MLA yet.
        if self._use_mla:
            return None
        from vllm.model_executor.layers.attention.mla_attention import (
            MLACommonMetadata,
        )
        from vllm.v1.attention.backends.triton_attn import TritonAttentionMetadata

        layer_meta = (
            attn_metadata[layers[0][0]]
            if isinstance(attn_metadata, dict)
            else attn_metadata
        )
        if isinstance(layer_meta, MLACommonMetadata):
            return None
        if isinstance(layer_meta, TritonAttentionMetadata) and not layout.kv_packed:
            return None
        # Resolve the placement kernels lazily.
        if self._kv_ops is None:
            ops_module = _resolve_kv_ops()
            if ops_module is None:
                return None
            self._kv_ops = ops_module
        # Dimensions and format come from one layout, so they cannot disagree.
        # The kernel takes raw pointers, so torch would not catch it if they did.
        block_size = layout.block_size
        head_size = layout.head_size
        page_buffer_size = layout.page_buffer_size
        # Pointer table indexed by true layer index (== slab layer dim).
        ptrs = torch.empty(len(layers), dtype=torch.int64, device="cpu")
        for _, kv_cache_layer, true_idx in layers:
            ptrs[true_idx] = kv_cache_layer.data_ptr()
        ops = self._kv_ops
        # A kernel build predating a format cannot place it; take the per-layer
        # fallback rather than raising out of the load path.
        if layout.kv_packed:
            kv_format = _logical_page_format(
                getattr(ops, "LogicalPageFormat", None),
                [kv_cache_layer for _, kv_cache_layer, _ in layers],
                layout,
            )
        else:
            assert layout.format_name is not None  # refused above otherwise
            kv_format = getattr(ops.EngineKVFormat, layout.format_name, None)
        if kv_format is None:
            what = layout.format_name or f"logical page {layout.shape}"
            if what not in _kv_format_warned:  # a sync load asks every step
                _kv_format_warned.add(what)
                logger.warning(
                    "Maru packed load: kernel has no format for %s; using "
                    "per-layer inject fallback",
                    what,
                )
            return None
        return (
            ops,
            ptrs.to(device),
            page_buffer_size,
            block_size,
            head_size,
            kv_format,
        )

    def _chunk_runs(self, infos: list[Any]) -> list[tuple[int, int, memoryview]]:
        """Return contiguous page runs as combined memoryviews.

        Chunked prefill commonly stores a layer in two or more allocation
        bursts. Within each burst the `(layer, chunk)` pages are consecutive,
        so one large H2D copy can replace one copy per chunk. A run is combined
        only when each KV object exactly fills its CXL page; otherwise page
        padding would appear between objects and each chunk is returned alone.

        Returns:
            ``(chunk_start, run_chunks, view)`` tuples covering every info.
        """
        if not infos:
            return []
        page_size = self._effective_page_size_bytes
        runs: list[tuple[int, int, memoryview]] = []
        start = 0
        while start < len(infos):
            first = infos[start]
            run_end = start + 1
            # Only CXL page views name their page; others go one by one
            if (
                page_size is not None
                and first.view.nbytes == page_size
                and getattr(first, "page_index", None) is not None
            ):
                while run_end < len(infos):
                    prev = infos[run_end - 1]
                    current = infos[run_end]
                    if (
                        current.region_id != first.region_id
                        or current.page_index != prev.page_index + 1
                        or current.view.nbytes != page_size
                        or current.view.obj is not first.view.obj
                    ):
                        break
                    run_end += 1

            run_chunks = run_end - start
            run_view = first.view
            if run_chunks > 1:
                assert page_size is not None
                try:
                    region_view = memoryview(first.view.obj).cast("B")
                    byte_start = first.page_index * page_size
                    byte_end = byte_start + run_chunks * page_size
                    combined = region_view[byte_start:byte_end]
                    if combined.nbytes == run_chunks * page_size:
                        run_view = combined
                    else:
                        run_chunks = 1
                        run_end = start + 1
                except (TypeError, ValueError):
                    run_chunks = 1
                    run_end = start + 1

            runs.append((start, run_chunks, run_view))
            start = run_end
        return runs

    def wait_for_layer_load(self, layer_name: str) -> None:
        """Make the model stream wait for an asynchronously loaded layer.

        One event per request contributed a copy for this layer, so all of
        them are awaited. Enqueuing a wait costs far less than issuing the
        copy itself, which is what lets this path run with several requests
        loading at once.
        """
        self._raise_if_stopped()
        events = self._layer_load_events.get(layer_name)
        if not events:
            return
        stream = torch.cuda.current_stream()
        trace = self._trace_fwd
        before = self._trace_wait_start(trace, events, stream)
        self._raise_if_stopped()  # a timing query may have stopped it
        for event in events:
            self._checked(stream.wait_event, event)
        if trace is not None and before is not None:
            after = self._trace_poller.event(stream)
            if before is not None and after is not None:
                trace.waits.append((before, after))
            self._raise_if_stopped()

    def wait_for_draft_layer_loads(self) -> None:
        """Make the model stream wait for every layer load of the step, with DSpark.

        vLLM runs DSpark's drafter after ``finish_forward``. A draft layer
        waits for its load in ``wait_for_layer_load`` only when the drafter
        runs eagerly, as it does under the piecewise CUDA graphs that an
        overlapping load makes vLLM use; a draft step replayed as a full CUDA
        graph calls no hook. The waits are therefore also enqueued here,
        before drafting, rather than left to vLLM's choice of graph mode. A
        target layer's load was already awaited, so waiting again on it costs
        nothing.

        Raises:
            _UnconfirmedCopyError: A wait raised a CUDA error; the worker is
                stopped.
        """
        if not self._store_after_forward or not self._layer_load_events:
            return
        stream = torch.cuda.current_stream()
        for events in self._layer_load_events.values():
            for event in events:
                self._checked(stream.wait_event, event)

    @_best_effort
    def _trace_wait_start(self, trace, events, stream):
        # An already complete copy cannot block the later model stream.
        if trace is not None and not self._trace_poller.ended(*events):
            return self._trace_poller.event(stream)
        return None

    @_best_effort
    def _trace_forward_start(self) -> None:
        """Start tracing this step's forward: it waits for layers still in flight."""
        self._trace_wstep += 1
        start = self._trace_poller.event(torch.cuda.current_stream())
        if start is None:
            return
        self._trace_fwd = _StepTiming(
            self._trace_wstep, self._trace_step, _mono_ms(), start, None, []
        )

    @_best_effort
    def trace_forward_end(self) -> None:
        """Hand this step's traced forward to the poller; runs after the forward."""
        fwd, self._trace_fwd = self._trace_fwd, None
        if fwd is None or self._trace_poller is None:
            return
        fwd.end = self._trace_poller.event(torch.cuda.current_stream())
        self._trace_poller.add_forward(fwd)

    def _release_completed_load_refs(self) -> None:
        """Drop load-batch refs whose queued copies have completed.

        Each ``_active_load_refs`` entry pairs the refs of one scheduled load
        batch with the event recorded after that batch's last copy. Entries
        whose event has not completed are retained: under vLLM async
        scheduling this method (called from the next step's
        ``start_load_kv``) can run while the previous step's copies are still
        queued, and the pinned slot mappings and CXL mmap views must outlive
        those copies. The node reads among the refs go back with them.
        """
        done: list[tuple[Any, list[Any]]] = []
        with self._async_load_lock:
            if not self._active_load_refs or self._stopped is not None:
                return  # a stopped worker keeps them
            keep: list[tuple[Any, list[Any]]] = []
            for entry in self._active_load_refs:
                (done if self._copies_ended(entry[0]) else keep).append(entry)
            self._active_load_refs = keep
        self._release_reads([refs for _, refs in done])

    def _copies_ended(self, event: Any, req_id: str | None = None) -> bool:
        """Whether the copies before ``event`` ended.

        Raises:
            _UnconfirmedCopyError: The query raised a CUDA error; the worker
                stopped, and what the copies use stays where it is.
        """
        try:
            return bool(event.query())
        except Exception as e:
            if self._stop_if_unconfirmed(e, req_id=req_id):
                raise _UnconfirmedCopyError(self._stopped) from e
            raise

    def _release_reads(self, refs: Any) -> None:
        """Give back the node read leases in ``refs`` (nested lists, tuples
        and dicts of retrieved objects) once nothing reads their bytes; kept
        once stopped (``_release``). Only maru_node reads are given back
        here; releasing one twice does nothing."""
        if not self._node_mode or self._handler is None:
            return
        reads: list[Any] = []

        def walk(item: Any) -> None:
            if isinstance(item, torch.Tensor):
                return
            if isinstance(item, ReadLease):
                reads.append(item)
            elif isinstance(item, list | tuple | deque):
                for each in item:
                    walk(each)
            elif isinstance(item, dict):
                for each in item.values():
                    walk(each)

        walk(refs)
        if reads:
            try:
                self._release(reads)
            except Exception as e:
                logger.warning("Maru: releasing %d reads failed: %s", len(reads), e)

    def _node_load_plan(
        self, req_meta: MaruReqMeta, chunk_keys: list[str]
    ) -> tuple[list[str], torch.Tensor] | None:
        """The chunks holding the external tokens ``[start, end)``, and the
        slots from the first one's start to ``end``; None if there are none.
        Only rows ``_rows`` gives are written: vLLM's prefix cache holds the
        tokens before, and nothing was allocated after."""
        ct = self._kv_chunk_tokens
        start, end = self._node_load_range(req_meta)
        first, last = start // ct, -(-end // ct)
        if end <= start or last > len(chunk_keys):
            return None
        slots = self._build_slot_mapping(req_meta.block_ids, end)
        return chunk_keys[first:last], slots[first * ct :]

    def _rows(self, req_meta: MaruReqMeta, offset: int, count: int) -> tuple[int, int]:
        """Rows ``[a, b)`` of ``count`` loaded tokens at ``offset`` from the
        first loaded chunk that a load writes: all on cxl, only the external
        range on maru_node (``_node_load_plan``). Their slots are at the same
        offsets of the plan's slot mapping."""
        if not self._node_mode:
            return 0, count
        start, end = self._node_load_range(req_meta)
        base = start - start % self._kv_chunk_tokens + offset
        a = min(max(start - base, 0), count)
        return a, max(min(end - base, count), a)

    def _node_rows(self, a: int, b: int) -> dict[str, Any]:
        """``_inject_kv_into_layer``'s ``rows`` on maru_node; none elsewhere,
        where a load writes every row it read."""
        return {"rows": (a, b)} if self._node_mode else {}

    def _leased_load(self, req_meta: MaruReqMeta) -> bool:
        """Whether a request loads in leased batches (_load_leased_request):
        a chunkwise load that is not a layerwise overlap."""
        return self._node_mode and not (self._use_layerwise or req_meta.layerwise_load)

    def _lease_buffers_gpu_accessible(self) -> bool:
        """Whether node buffers are page-locked for GPU kernels."""
        if not self._node_mode or self._handler is None:
            return False
        return bool(self._handler.storage_gpu_accessible())

    def _load_miss(self, infos: list, what: str) -> _LoadMissError:
        """The keys a maru_node retrieve just returned None for on this
        thread, with the reasons the handler recorded for them."""
        record = getattr(self._handler, "last_retrieve_misses", None)
        reasons = dict(sorted(record().items())) if record is not None else {}
        missing = sum(info is None for info in infos)
        return _LoadMissError(missing, len(infos), what, reasons)

    def _batch_retrieve_all(self, keys: list[str], batch_size: int = 1024) -> list:
        """``batch_retrieve`` over ``keys`` in payload-bounded chunks (ordered).

        A single request can produce num_layers x num_chunks keys (thousands),
        so the batch RPC is split into ``batch_size``-key chunks to bound
        payload while keeping RPC count ~O(len(keys) / batch_size).
        """
        handler = self._handler
        assert handler is not None
        # maru_node batches by itself and gives back every pin if one fails
        if self._node_mode or (len(keys) <= batch_size):
            return list(handler.batch_retrieve(keys))
        out: list[Any] = []
        for i in range(0, len(keys), batch_size):
            out.extend(handler.batch_retrieve(keys[i : i + batch_size]))
        return out

    def save_kv_layer(
        self,
        layer_name: str,
        kv_layer: torch.Tensor,
        attn_metadata: AttentionMetadata,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Save KV cache to Maru CXL in chunk granularity.

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished, here too if a copy of this call raises a CUDA error.
        """
        self._raise_if_stopped()
        self._ensure_handler()
        if self._handler is None:
            return
        if attn_metadata is not None:
            self._last_attn_metadata = attn_metadata
        if self._multi_group:
            # Several groups store after the forward (wait_for_save): Mamba
            # layers have no save hook, and their state is final only then.
            return
        if not self._stores():
            # Another rank holds the same KV and stores it under the same
            # key. Skipping here queues nothing, so get_finished_saving still
            # reports this rank's finished requests at once.
            return
        if self._store_after_forward:
            # wait_for_save stores the layers that make no call in this step.
            self._saved_layers.add(layer_name)

        if not self._use_layerwise:
            self._save_kv_layer_packed(layer_name, kv_layer, attn_metadata, metadata)
            return
        self._save_kv_layer_layerwise(layer_name, kv_layer, attn_metadata, metadata)

    def _save_kv_layer_layerwise(
        self,
        layer_name: str,
        kv_layer: torch.Tensor,
        attn_metadata: AttentionMetadata,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Store one layer of each chunk the step completed as its own object.

        A chunk's ``_DONE`` marker is written once every registered layer of
        it is stored.

        Raises:
            _UnconfirmedCopyError: A copy raised a CUDA error; the worker
                is stopped.
        """
        if self._node_mode:
            self._save_layer_on_node(layer_name, kv_layer, attn_metadata, metadata)
            return
        layer_idx = self._get_layer_index(layer_name)

        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta)
            if not chunk_keys:
                continue

            # Store every chunk this step completed (see _step_chunks).
            # req_meta.block_ids covers the request from token 0, so slots
            # are indexed by absolute token position.
            chunks = _step_chunks(req_meta, self._kv_chunk_tokens, len(chunk_keys))
            if not chunks:
                continue
            start_chunk, end_chunk = chunks.start, chunks.stop

            needed_tokens = end_chunk * self._kv_chunk_tokens
            slot_mapping = self._build_slot_mapping(req_meta.block_ids, needed_tokens)
            if slot_mapping.shape[0] < needed_tokens:
                logger.error(
                    "Maru store: block_ids covers %d tokens but chunks up to "
                    "%d need %d for req %s; skipping store this step",
                    slot_mapping.shape[0],
                    end_chunk,
                    needed_tokens,
                    req_meta.req_id,
                )
                continue

            # P2 (batch store) — Phase 1: extract each chunk's KV into a
            # freshly-alloc'd CXL page (GPU->CXL copy), collecting
            # (key, base_key, handle) for one batched register instead of a
            # store RPC per chunk.
            pending_keys: list[str] = []
            pending_bases: list[str] = []
            pending_handles: list = []
            for ci in range(start_chunk, end_chunk):
                if self._stopped is not None:
                    break
                base_key = chunk_keys[ci]
                maru_key = _chunk_layer_key(base_key, layer_idx)
                if self._is_stored(maru_key):
                    # Counted too: a chunk whose layers are all in may lack
                    # its marker (it was deleted, or its store failed).
                    self._count_stored_layer(base_key, layer_idx)
                    continue

                # Extract this chunk's slots (absolute token positions)
                chunk_start = ci * self._kv_chunk_tokens
                chunk_end = chunk_start + self._kv_chunk_tokens
                chunk_slots = slot_mapping[chunk_start:chunk_end]

                handle = kv_contig = None
                try:
                    chunk_slots_gpu = chunk_slots.to(kv_layer.device)
                    kv_data = self._extract_kv_from_layer(
                        kv_layer,
                        chunk_slots_gpu,
                        attn_metadata,
                        layer_name,
                    )
                    kv_contig = kv_data.detach().contiguous()
                    nbytes = kv_contig.nelement() * kv_contig.element_size()

                    # Zero-copy path: alloc CXL page, GPU→CXL direct copy
                    handle = self._handler.alloc(nbytes)
                    dst = torch.frombuffer(
                        handle.buf[:nbytes], dtype=kv_contig.dtype
                    ).reshape(kv_contig.shape)
                    dst.copy_(kv_contig)  # GPU→CXL mmap (single cudaMemcpy)
                except Exception as e:
                    if self._stop_if_unconfirmed(e, handle, kv_contig):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    logger.error("Maru save prepare error: %s: %s", maru_key, e)
                    if handle is not None:
                        self._free_handles_best_effort([handle])
                    continue

                pending_keys.append(maru_key)
                pending_bases.append(base_key)
                pending_handles.append(handle)

            if not pending_keys:
                continue

            # Phase 2: single batched register. batch_store takes ownership of
            # every handle (it frees duplicates/failures internally); it only
            # raises before consuming any, so the except path frees them all.
            try:
                results = self._store_objects(pending_keys, pending_handles)
            except Exception as e:
                logger.error(
                    "Maru batch_store failed for req %s: %s", req_meta.req_id, e
                )
                self._free_handles_best_effort(pending_handles)
                continue

            # Phase 3: mark stored; write each chunk's _DONE marker once all
            # layers for that chunk have been stored.
            for maru_key, base_key, ok in zip(
                pending_keys, pending_bases, results, strict=False
            ):
                if not ok:
                    logger.warning("Maru store failed: %s", maru_key)
                    continue
                self._record_stored(maru_key)
                self._count_stored_layer(base_key, layer_idx)

    def _count_stored_layer(self, base_key: str, layer_idx: int) -> None:
        """Count one layer of a chunk as stored, by this step or an earlier
        one; with the chunk's last layer, write its ``_DONE`` marker.

        A chunk whose marker this worker stored is not counted, and its
        marker is not written again. Like any key a store skips, the marker
        is checked with MaruServer after the step
        (``confirm_skipped_stores``), so a chunk whose marker alone was
        deleted gets it back the next time the chunk is computed, without
        its layers being copied again.
        """
        if self._is_stored(_chunk_done_key(base_key)):
            self._chunk_layer_progress.pop(base_key, None)
            return
        progress = self._chunk_layer_progress.setdefault(base_key, set())
        progress.add(layer_idx)
        if self._num_layers > 0 and len(progress) >= self._num_layers:
            del self._chunk_layer_progress[base_key]
            self._write_done_marker(base_key)

    def _save_layer_on_node(
        self,
        layer_name: str,
        kv_layer: torch.Tensor,
        attn_metadata: AttentionMetadata,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Layerwise store on maru_node, a chunk at a time.

        A chunk's layers come in over the step's ``save_kv_layer`` calls. It
        is published once all are written, and its ``_DONE`` marker after
        them on a page reserved with its first layer. A chunk with a layer
        that cannot be written is dropped for the rest of the step and its
        pages go back, so no part of a chunk is ever published. A CUDA error
        of a copy stops the worker and keeps what it uses.
        """
        handler = self._handler
        assert handler is not None
        if self._num_layers <= 0:
            return
        layer_idx = self._get_layer_index(layer_name)
        ct = self._kv_chunk_tokens
        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta)
            chunks = _step_chunks(req_meta, ct, len(chunk_keys)) if chunk_keys else None
            if not chunks:
                continue
            slot_mapping = self._build_slot_mapping(
                req_meta.block_ids, chunks.stop * ct
            )
            if slot_mapping.shape[0] < chunks.stop * ct:
                logger.error(
                    "Maru store: block_ids cover %d tokens but chunks up to %d "
                    "need %d for req %s; skipping",
                    slot_mapping.shape[0],
                    chunks.stop,
                    chunks.stop * ct,
                    req_meta.req_id,
                )
                continue

            for ci in chunks:
                if self._stopped is not None:
                    return
                base_key = chunk_keys[ci]
                if base_key in self._skipped_slabs:
                    continue
                entry = self._pending_layer_objects.get(base_key)
                if entry is None:
                    if self._store_pending(_chunk_done_key(base_key)):
                        continue  # stored by an earlier step, or on its way
                    try:
                        marker = handler.alloc(1)
                    except Exception as e:
                        self._note_store_skip(base_key, e, "layerwise save")
                        self._skipped_slabs.add(base_key)
                        continue
                    entry = self._pending_layer_objects[base_key] = (marker, {})
                layers = entry[1]
                if layer_idx in layers:
                    continue  # another request of this step shares the chunk
                handle = kv = None
                try:
                    kv = (
                        self._extract_kv_from_layer(
                            kv_layer,
                            slot_mapping[ci * ct : (ci + 1) * ct].to(kv_layer.device),
                            attn_metadata,
                            layer_name,
                        )
                        .detach()
                        .contiguous()
                    )
                    nbytes = kv.nelement() * kv.element_size()
                    handle = handler.alloc(nbytes)
                    torch.frombuffer(handle.buf[:nbytes], dtype=kv.dtype).reshape(
                        kv.shape
                    ).copy_(kv)
                except Exception as e:
                    if self._stop_if_unconfirmed(e, handle, kv, entry):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    self._note_store_skip(base_key, e, "layerwise save")
                    if handle is not None:
                        self._free_handles_best_effort([handle])
                    self._drop_layer_objects(base_key)
                    continue
                layers[layer_idx] = (_chunk_layer_key(base_key, layer_idx), handle)
                if len(layers) >= self._num_layers:
                    del self._pending_layer_objects[base_key]
                    self._publish_chunk_layers(base_key, *entry)

    def _drop_layer_objects(self, base_key: str) -> None:
        """Give back a chunk's marker and layer pages; skip it this step."""
        self._skipped_slabs.add(base_key)
        entry = self._pending_layer_objects.pop(base_key, None)
        if entry is not None:
            marker, layers = entry
            self._free_handles_best_effort(
                [marker, *(handle for _, handle in layers.values())]
            )

    def _publish_chunk_layers(
        self, base_key: str, marker: Any, layers: dict[int, tuple[str, Any]]
    ) -> None:
        """Publish a chunk's layers, then its ``_DONE`` marker on its page."""
        done_key = _chunk_done_key(base_key)
        with self._store_lock:
            self._pending_store_keys.add(done_key)

        def write_marker(_keys: list[str], results: list[bool]) -> None:
            if all(results):
                self._publish_on_node([done_key], [marker])
            else:
                # Layers already accepted stay without _DONE: no lookup finds
                # them and eviction takes them back
                self._free_handles_best_effort([marker])
                self._complete_write_behind_keys([done_key], [False], reported=True)

        ordered = [layers[i] for i in sorted(layers)]
        self._publish_on_node(
            [key for key, _ in ordered], [handle for _, handle in ordered], write_marker
        )

    def _publish_on_node(
        self,
        keys: list[str],
        handles: list,
        on_done: Callable[[list[str], list[bool]], None] | None = None,
    ) -> None:
        """Publish written objects on maru_node without waiting (WRITE_DONE).

        The keys stay pending until MaruServer answers. That answer completes
        them on a client thread and calls ``on_done(keys, results)`` there,
        which must not block. A stopped worker publishes nothing and keeps
        the pages.
        """
        if not keys:
            return
        handler = self._handler
        with self._store_lock:
            self._pending_store_keys.update(keys)
        if self._kept_if_stopped(handles):
            self._finish_node_store(keys, [False] * len(keys), on_done)
            return
        try:
            if handler is None:
                raise StorageUnavailableError("the worker handler is closed")
            future = handler.store_async(keys, handles)
        except Exception as e:
            logger.error("Maru store of %d objects failed: %s", len(keys), e)
            self._free_handles_best_effort(handles)
            self._finish_node_store(keys, [False] * len(keys), on_done)
            return
        with self._store_lock:
            self._node_store_futures.add(future)

        def done(f: Future) -> None:
            try:
                results = list(f.result())
            except Exception as e:
                logger.error("Maru store of %d objects failed: %s", len(keys), e)
                results = []
            results = (results + [False] * len(keys))[: len(keys)]
            self._finish_node_store(keys, results, on_done)
            with self._node_stores_done:
                self._node_store_futures.discard(f)
                self._node_stores_done.notify_all()

        future.add_done_callback(done)

    def _finish_node_store(
        self,
        keys: list[str],
        results: list[bool],
        on_done: Callable[[list[str], list[bool]], None] | None,
    ) -> None:
        self._complete_write_behind_keys(keys, results)
        if on_done is not None:
            try:
                on_done(keys, results)
            except Exception:
                logger.exception("Maru: after a store on the node")

    def _save_kv_layer_packed(
        self,
        layer_name: str,
        kv_layer: torch.Tensor,
        attn_metadata: AttentionMetadata,
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Store all layers of a chunk in one CXL object (P6, default).

        vLLM calls this once per layer. Each chunk completed in this step is
        written as one slab in **KV_2LTD layout** ``[2, num_layers,
        chunk_tokens, hidden]`` — the format the vendored
        ``multi_layer_kv_transfer`` consumes on load, so the packed load can
        hand the whole slab to that kernel (no GPU staging). The slab (one key
        = ``base_key``) is registered once complete, so its key presence is
        the completion marker (no ``_DONE``).

        Two paths fill the slab:

        - **Kernel (default when usable)**: every per-layer call only records
          its layer index until the step has seen all of them — i.e. the
          physically last call, whatever the order — when the whole step's KV
          is already in the paged buffers; ``_store_packed_slabs`` then
          writes each chunk's slab with one ``multi_layer_kv_transfer(D2H)``
          — the store-side mirror of ``_load_packed``, collapsing
          ``(chunk x layer)`` GPU->CXL copies into one transfer per chunk.
        - **Fallback** (non-Flash layout, CPU, or an unbuilt ``maru_kv_ops``): each
          layer's Flash extract ``[2, chunk_tokens, hidden]`` is written to
          ``slab[0, layer_idx]`` and ``slab[1, layer_idx]``, one contiguous
          copy per K/V plane. An MLA model's latent ``[chunk_tokens, hidden]``
          is the one plane of a ``[1, num_layers, chunk_tokens, hidden]``
          slab; the kernel does not take it. Other extracts have a
          different rank and will raise (caught below → chunk skipped →
          recompute).
        """
        if self._num_layers <= 0:
            return
        handler = self._handler
        assert handler is not None
        layer_idx = self._get_layer_index(layer_name)

        kernel = self._checked(
            self._packed_store_kernel_ctx,
            attn_metadata if attn_metadata is not None else self._last_attn_metadata,
        )
        if kernel is not None:
            # Order-independent dispatch (mirrors the fallback's per-slab
            # `written` set): fire once the step has seen every distinct layer
            # index, whatever the physical call order. A mis-indexed layer
            # name collapses indices so the set never completes — the step's
            # store is silently skipped (recompute on retrieve) instead of
            # firing early on a stale paged cache.
            self._store_layers_seen.add(layer_idx)
            if len(self._store_layers_seen) >= self._num_layers:
                self._store_layers_seen.clear()
                if self._write_behind:
                    # Launch after the forward in get_finished_saving(), not
                    # from the final attention layer. This keeps store work off
                    # the current step's first-token critical path.
                    self._queued_store_batches.append((kernel, metadata))
                else:
                    self._store_packed_slabs(kernel, metadata)
            return

        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta)
            if not chunk_keys:
                continue

            chunks = _step_chunks(req_meta, self._kv_chunk_tokens, len(chunk_keys))
            if not chunks:
                continue
            start_chunk, end_chunk = chunks.start, chunks.stop

            needed_tokens = end_chunk * self._kv_chunk_tokens
            slot_mapping = self._build_slot_mapping(req_meta.block_ids, needed_tokens)
            if slot_mapping.shape[0] < needed_tokens:
                logger.error(
                    "Maru packed store: block_ids covers %d tokens but chunks up "
                    "to %d need %d for req %s; skipping",
                    slot_mapping.shape[0],
                    end_chunk,
                    needed_tokens,
                    req_meta.req_id,
                )
                continue

            ready_keys: list[str] = []
            ready_handles: list = []
            for ci in range(start_chunk, end_chunk):
                if self._stopped is not None:
                    break
                base_key = chunk_keys[ci]
                if self._is_stored(base_key) or base_key in self._skipped_slabs:
                    continue

                chunk_slots = slot_mapping[
                    ci * self._kv_chunk_tokens : (ci + 1) * self._kv_chunk_tokens
                ]
                kv_contig = None
                try:
                    chunk_slots_gpu = chunk_slots.to(kv_layer.device)
                    kv_data = self._extract_kv_from_layer(
                        kv_layer, chunk_slots_gpu, attn_metadata, layer_name
                    )
                    kv_contig = kv_data.detach().contiguous()
                    # Flash extract: [2, chunk_tokens, hidden] → KV_2LTD slab.
                    # An MLA latent [chunk_tokens, hidden] is its one plane.
                    if self._use_mla:
                        kv_contig = kv_contig.unsqueeze(0)
                    kv2, ntok, hidden = kv_contig.shape
                    layer_bytes = kv_contig.nelement() * kv_contig.element_size()

                    pending = self._pending_slabs.get(base_key)
                    if pending is None:
                        handle = handler.alloc(
                            layer_bytes * self._num_layers,
                        )
                        written: set[int] = set()
                        self._pending_slabs[base_key] = (handle, written)
                    else:
                        handle, written = pending

                    # Whole slab as [2, num_layers, tokens, hidden]; write this
                    # layer's K and V planes.
                    slab_bytes = layer_bytes * self._num_layers
                    slab = torch.frombuffer(
                        handle.buf[:slab_bytes], dtype=kv_contig.dtype
                    ).view(kv2, self._num_layers, ntok, hidden)
                    # K and V planes are each contiguous in the slab; copying
                    # them separately avoids a strided cross-device copy.
                    for plane in range(kv2):
                        slab[plane, layer_idx].copy_(kv_contig[plane])  # GPU->slab
                    written.add(layer_idx)
                except Exception as e:
                    # A stopped worker keeps the slab (_free_slab_handle)
                    if self._stop_if_unconfirmed(e, kv_contig):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    self._note_store_skip(base_key, e)
                    self._discard_pending_slab(base_key)
                    continue

                if len(written) >= self._num_layers:
                    ready_keys.append(base_key)
                    ready_handles.append(handle)
                    del self._pending_slabs[base_key]

            if not ready_keys:
                continue
            if self._node_mode:
                self._register_objects_behind(ready_keys, ready_handles)
                continue
            try:
                results = self._store_objects(ready_keys, ready_handles, handler)
            except Exception as e:
                logger.error(
                    "Maru packed batch_store failed for req %s: %s", req_meta.req_id, e
                )
                self._free_handles_best_effort(ready_handles)
                continue
            for base_key, ok in zip(ready_keys, results, strict=False):
                if ok:
                    self._record_stored(base_key)
                else:
                    logger.warning("Maru packed store failed: %s", base_key)

    def wait_for_save(self, metadata: MaruConnectorMetadata) -> None:
        """Store this step's objects of every KV cache group (several groups).

        Runs after the forward, when every attention layer's KV and every
        Mamba state of the step are final. Sliding-window and Mamba objects
        are copied before this returns: vLLM frees their blocks while the
        request still runs. Full-attention objects may be written behind
        (``maru_async_store``) like a single-group model's, since their
        blocks stay until the request finishes. Everything stored now is
        registered with one ``batch_store``, including what a group gathered
        before it failed, unless its copies could not be confirmed
        (``_gather_packed_slabs``). With ``maru_async_store``
        that ``batch_store``, which writes the staged objects by RDMA, runs
        on the write-behind thread (``_register_objects_behind``).

        A single-group model stores here only with DSpark, and only the
        layers that did not call ``save_kv_layer`` in the step
        (``stores_after_forward``; see ``_store_single_group_after_forward``).

        Raises:
            _UnconfirmedCopyError: Once a GPU copy could not be confirmed
                finished, here too if a group's copy raises a CUDA error;
                nothing is stored then.
        """
        self._raise_if_stopped()
        if not self._multi_group:
            if self._store_after_forward:
                self._store_single_group_after_forward(metadata)
            return
        if not self._group_caches:
            return
        if not self._store_entries(metadata):
            return
        self._ensure_handler()
        if self._handler is None:
            return
        keys: list[str] = []
        handles: list = []
        refs: list[Any] = []
        # Layerwise: each (chunk, group) object key -> its layers' keys, whose
        # _DONE marker goes in once they are all registered.
        markers: dict[str, list[str]] = {}
        for cache in self._group_caches:
            if self._stopped is not None:
                break
            group = cache.group
            if not self._stores(group):
                # Another rank holds the same KV heads and stores them. Each
                # rank holds its own part of a Mamba state, so it stores that.
                continue
            try:
                if group.kind == GROUP_MAMBA:
                    self._gather_states(cache, metadata, keys, handles, refs)
                    continue
                if group.kind == GROUP_MLA:
                    self._gather_group_blocks(
                        cache, metadata, keys, handles, markers, refs
                    )
                    continue
                target = self._group_target(cache)
                kernel = self._group_kernel(cache)
                if kernel is None:
                    self._copy_group_slabs(cache, target, metadata, keys, handles, refs)
                elif self._write_behind and group.kind == GROUP_FULL:
                    self._store_packed_slabs_write_behind(kernel, metadata, target)
                else:
                    self._gather_packed_slabs(kernel, metadata, target, keys, handles)
            except Exception as e:
                # Copies of the step may still run: a stop keeps its objects
                self._stop_if_unconfirmed(e, keys, handles, refs)
                logger.error(
                    "Maru store of KV cache group %d failed: %s", group.group_id, e
                )
        self._register_objects(keys, handles, "group")
        self._register_done_markers(markers)
        self._raise_if_stopped()

    @property
    def stores_after_forward(self) -> bool:
        """Whether this single-group model also stores in ``wait_for_save``."""
        return self._store_after_forward

    def _store_single_group_after_forward(
        self, metadata: MaruConnectorMetadata
    ) -> None:
        """Store what the step's ``save_kv_layer`` calls left out, with DSpark.

        DSpark's draft layers (on Qwen3, for one) are registered beside the
        target's. vLLM's V2 model runner replays the draft step as a full
        CUDA graph unless ``--enforce-eager``, and a replay calls no
        ``save_kv_layer``, so a chunk that waits for every registered layer
        would never be complete. vLLM calls ``wait_for_save`` after the
        drafter, so every layer's KV of the step is in the paged buffers
        here, and each layer that made no call is stored as from its call:

        - The layerwise format stores those layers' objects, which completes
          the chunk's ``_DONE`` marker. The target's layers stored theirs
          from their calls.
        - The chunkwise fallback writes those layers into the chunk's slab,
          which the target's layers began from their calls.
        - The chunkwise kernel stores the whole chunk here, as it does from
          the last call of a step in which every layer calls.

        A step in which every layer called (the drafter ran eagerly) is
        already stored. One in which none did (the forward was a full CUDA
        graph too) is stored whole.

        The step's store ends here, whatever was stored: the layers recorded
        for it are dropped, a write-behind store that its last call queued
        is launched, and a slab that is still incomplete is freed.
        """
        missing = [
            (name, kv_layer)
            for name, kv_layer in self._kv_caches.items()
            if name not in self._saved_layers
        ]
        # The step's store ends in this call: its save_kv_layer calls must
        # not count for the next step (_start_loads leaves that to here).
        self._saved_layers.clear()
        self._store_layers_seen.clear()
        # A store that the step's last save_kv_layer call queued is launched
        # now. vLLM 0.33+ calls get_finished_saving before the drafter, so a
        # store queued by the drafter's last layer would wait for the next
        # step, and a request preempted in between would have another's KV
        # in its blocks by then.
        queued = self._queued_store_batches
        self._queued_store_batches = []
        for kernel, queued_metadata in queued:
            self._store_packed_slabs_write_behind(kernel, queued_metadata)
        if missing and self._stores() and self._store_entries(metadata):
            self._ensure_handler()
            if self._handler is not None:
                self._store_layers_after_forward(missing, metadata)
        # A slab still incomplete here can never be completed.
        self._reclaim_stale_pending_slabs()

    def _store_layers_after_forward(
        self,
        layers: list[tuple[str, torch.Tensor]],
        metadata: MaruConnectorMetadata,
    ) -> None:
        """Store ``layers``, which made no ``save_kv_layer`` call in the step."""
        attn_metadata = self._last_attn_metadata
        if self._use_layerwise:
            for layer_name, kv_layer in layers:
                self._save_kv_layer_layerwise(
                    layer_name, kv_layer, attn_metadata, metadata
                )
            return
        kernel = self._checked(self._packed_store_kernel_ctx, attn_metadata)
        if kernel is None:
            # The per-layer fallback fills each chunk's slab layer by layer.
            for layer_name, kv_layer in layers:
                self._save_kv_layer_packed(
                    layer_name, kv_layer, attn_metadata, metadata
                )
        elif self._write_behind:
            # Launched now rather than queued for get_finished_saving, which
            # vLLM may already have called this step: it reserves the keys
            # before the request can be reported finished.
            self._store_packed_slabs_write_behind(kernel, metadata)
        else:
            self._store_packed_slabs(kernel, metadata)

    def _register_done_markers(self, markers: dict[str, list[str]]) -> None:
        """Register the ``_DONE`` marker of each chunk whose layers are stored.

        The markers go in one ``batch_store`` after the layers' own. The
        scheduler looks a layerwise chunk up by its marker, so a marker never
        names a chunk with a layer missing. A stopped worker stores none.
        """
        if self._stopped is not None:
            return
        handler = self._handler
        assert handler is not None
        keys: list[str] = []
        handles: list = []
        for base, layer_keys in markers.items():
            if not all(self._is_stored(key, recheck=False) for key in layer_keys):
                continue
            handle = None
            try:
                handle = handler.alloc(1)
            except Exception as e:
                logger.warning("Maru _DONE marker alloc failed for %s: %s", base, e)
                continue
            keys.append(_chunk_done_key(base))
            handles.append(handle)
        self._register_objects(keys, handles, "layerwise marker")

    def _register_objects_behind(self, keys: list[str], handles: list) -> None:
        """Publish copied node objects without waiting for COMMIT."""
        if keys:
            self._publish_on_node(keys, handles)

    def _store_pending(self, key: str) -> bool:
        """Whether ``key`` is registered or queued for registration.

        Pending first: the write-behind thread commits a key before it
        leaves the pending set, so no key is seen as neither.
        """
        with self._store_lock:
            if key in self._pending_store_keys:
                return True
        return self._is_stored(key)

    def _group_target(self, cache: GroupCache) -> _SlabTarget:
        """The slab of one attention group: its layers, in group order."""
        first = cache.tensors[0]
        assert cache.layout is not None
        per_token = (
            first.numel() * first.element_size() // cache.layout.page_buffer_size
        )
        return _SlabTarget(
            len(cache.tensors),
            per_token * self._kv_chunk_tokens,
            first.dtype,
            first.device,
            cache.group,
            self._kv_chunk_tokens,
        )

    def _slice(self, group: KVGroup | None) -> KVShard:
        """The slice this rank holds of ``group``, or of a one-group model."""
        if group is not None and group.kind == GROUP_MAMBA:
            return self._state_shard
        return self._kv_shard

    def _stores(self, group: KVGroup | None = None) -> bool:
        """Whether this rank stores its slice of ``group``, or of a one-group
        model. Ranks holding the same KV share its name and only the lowest
        stores it; every rank stores its own part of a Mamba-type state. Each
        store path checks this before it queues anything."""
        return self._slice(group).is_writer

    def _stores_anything(self) -> bool:
        """Whether this rank stores any object: a rank that only loads an MLA
        latent or replicated KV heads does not, unless the model has a
        Mamba-type group, whose state every rank stores its own part of."""
        if self._multi_group:
            return any(self._stores(group) for group in self._kv_groups)
        return self._stores()

    def _slice_chunk_keys(
        self, req_meta: MaruReqMeta, group: KVGroup | None = None
    ) -> list[str]:
        """Single-group object keys, or sliced hashes for a multi-group key."""
        ct = self._kv_chunk_tokens
        suffix = self._layout_suffix + self._slice(group).suffix
        memo = req_meta._chunk_keys_memo
        scope = (ct, suffix, not self._multi_group and not self._node_mode)
        if scope in memo:
            return memo[scope]
        bare = (ct, "", False)
        if bare not in memo:
            memo[bare] = _chunk_keys(req_meta.token_ids, ct)
        if scope != bare:
            if self._multi_group:
                memo[scope] = [key + suffix for key in memo[bare]]
            else:
                memo[scope] = [
                    single_group_object_key(key, suffix, ct, node_mode=self._node_mode)
                    for key in memo[bare]
                ]
        return memo[scope]

    def _group_kernel(self, cache: GroupCache) -> tuple | None:
        """Kernel ctx for an attention group's stores and loads.

        Normally decided at registration from the group's attention backend.
        When vLLM's layers were not available then, it is decided from the
        attention metadata of a forward; before any forward has run, this
        call goes without the kernel and nothing is cached.
        """
        gid = cache.group.group_id
        if gid in self._group_kernels:
            return self._group_kernels[gid]
        if self._last_attn_metadata is None:
            return None
        if self._node_mode and self._handler is None:
            return None  # page-locking unknown until connected
        ctx = self._build_group_kernel(cache, self._last_attn_metadata)
        self._group_kernels[gid] = ctx
        return ctx

    def _build_group_kernel(
        self, cache: GroupCache, attn_metadata: Any
    ) -> tuple | None:
        """Build an attention group's kernel ctx, or None when it cannot run.

        The pointer table is indexed by each layer's position in the group,
        which is its plane in the group's slab. A tensor with padding between
        its blocks (a padded page) gets none from a format kernel, which would
        read the padding as KV. A logical page is addressed by its strides,
        which step over the padding, so it keeps the kernel.
        """
        packed = cache.layout is not None and cache.layout.kv_packed
        if not packed and not _is_dense(cache.tensors[0]):
            return None
        layers = [
            (name, tensor, i)
            for i, (name, tensor) in enumerate(
                zip(cache.group.layer_names, cache.tensors, strict=True)
            )
        ]
        return self._packed_load_kernel_ctx(layers, attn_metadata, cache.layout)

    def _copy_group_slabs(
        self,
        cache: GroupCache,
        target: _SlabTarget,
        metadata: MaruConnectorMetadata,
        keys: list[str],
        handles: list,
        refs: list[Any],
    ) -> None:
        """Gather an attention group's completed chunks without the kernel.

        Used where ``maru_kv_ops`` has no format for the layout (a fused K/V
        row that does not split into two heads, for one), the attention
        backend is refused (see ``_kernel_refused_by``), a format kernel's
        pages are padded, or there is no CUDA device. Each chunk's layers are gathered into one slab on their
        device and copied to CXL at once. Appends to the caller's ``keys``
        and ``handles``.
        """
        handler = self._handler
        assert handler is not None and cache.layout is not None
        ct = self._kv_chunk_tokens
        slab_bytes = target.layer_bytes * target.num_layers
        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta, target.group)
            chunks = _step_chunks(req_meta, ct, len(chunk_keys))
            if not chunks:
                continue
            needed_tokens = chunks.stop * ct
            slot_mapping = self._build_slot_mapping(
                target.block_ids(req_meta), needed_tokens
            )
            if slot_mapping.shape[0] < needed_tokens:
                logger.error(
                    "Maru group store: block_ids cover %d tokens but chunks up to "
                    "%d need %d for req %s; skipping",
                    slot_mapping.shape[0],
                    chunks.stop,
                    needed_tokens,
                    req_meta.req_id,
                )
                continue
            for ci in chunks:
                if self._stopped is not None:
                    return
                key = target.key(chunk_keys[ci])
                if self._store_pending(key) or key in keys:
                    continue
                handle = None
                held: list[Any] = [cache.tensors, slot_mapping]
                refs.append(held)
                try:
                    handle = handler.alloc(slab_bytes)
                    slab = torch.frombuffer(
                        handle.buf[:slab_bytes], dtype=target.dtype
                    ).view(2, target.num_layers, ct, -1)
                    held.append(slab)
                    slots_host = slot_mapping[ci * ct : (ci + 1) * ct]
                    held.append(slots_host)
                    slots = slots_host.to(target.device)
                    held.append(slots)
                    source = torch.stack(
                        [_gather_kv(t, cache.layout, slots) for t in cache.tensors],
                        dim=1,
                    )
                    held.append(source)
                    slab.copy_(source)
                except Exception as e:
                    if self._stop_if_unconfirmed(e, handle, refs):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    self._note_store_skip(key, e, "group store")
                    if handle is not None:
                        self._free_handles_best_effort([handle])
                    refs.pop()
                    continue
                refs.pop()  # the blocking copy finished
                keys.append(key)
                handles.append(handle)

    def _gather_states(
        self,
        cache: GroupCache,
        metadata: MaruConnectorMetadata,
        keys: list[str],
        handles: list,
        refs: list[Any],
    ) -> None:
        """Copy the Mamba state of every request whose step ended a chunk.

        In align mode vLLM keeps a state only in the block where a scheduler
        step ends, so a chunk gets a state object only when this step ended
        exactly at its end. vLLM frees that block after the next step, so the
        copy completes here. The object holds each layer's state at a stride
        of one block slot; the rest of each slot keeps whatever the CXL page
        held, since a load reads only ``state_bytes`` per layer. Appends to
        the caller's ``keys`` and ``handles``.
        """
        handler = self._handler
        assert handler is not None
        group = cache.group
        ct = self._kv_chunk_tokens
        size = group.object_bytes(ct)
        for req_meta in self._store_entries(metadata):
            if self._stopped is not None:
                return
            if req_meta.num_scheduled_tokens <= 0:
                continue
            end = req_meta.num_computed_tokens + req_meta.num_scheduled_tokens
            if end % ct or end > len(req_meta.token_ids):
                continue
            block_ids = req_meta.group_block_ids[group.group_id]
            position = end // group.block_size - 1
            if position >= len(block_ids) or block_ids[position] == 0:
                continue
            block = block_ids[position]
            key = group.object_key(
                self._slice_chunk_keys(req_meta, group)[end // ct - 1],
                ct,
            )
            if self._store_pending(key) or key in keys:
                continue
            handle = None
            held: list[Any] = [cache.tensors]
            refs.append(held)
            try:
                handle = handler.alloc(size)
                obj = torch.frombuffer(handle.buf[:size], dtype=torch.uint8)
                dst = obj.view(len(cache.tensors), group.slot_bytes)[
                    :, : group.state_bytes
                ]
                source = torch.stack([states[block] for states in cache.tensors])
                held.extend([obj, dst, source])
                dst.copy_(source)
            except Exception as e:
                if self._stop_if_unconfirmed(e, handle, refs):
                    raise _UnconfirmedCopyError(self._stopped) from e
                self._note_store_skip(key, e, "Mamba state store")
                if handle is not None:
                    self._free_handles_best_effort([handle])
                refs.pop()
                continue
            refs.pop()  # the blocking copy finished
            keys.append(key)
            handles.append(handle)

    def _gather_group_blocks(
        self,
        cache: GroupCache,
        metadata: MaruConnectorMetadata,
        keys: list[str],
        handles: list,
        markers: dict[str, list[str]],
        refs: list[Any],
    ) -> None:
        """Copy the blocks of every chunk an MLA group's step completed.

        Chunkwise, the object holds the chunk's blocks in order, each in the
        layout vLLM gives the group in that block (DeepSeek-V4.1's compressed
        KV and indexer keys side by side), not laid out token by token.
        Layerwise, the i-th layer of the group gets its own object, keyed
        ``<object key>_L<i>``, with that layer's bytes of the chunk's blocks,
        and the object key goes into ``markers`` for its ``_DONE`` marker.

        For a sliding window only the chunk's last ``stored_blocks`` blocks
        go in, the ones a hit at its end needs. The request still holds them
        here even when the window has moved past them: vLLM allocates every
        block a step's tokens need, and frees the ones behind the window only
        when it schedules a later step, whose forward may then write another
        request's KV into them. The copy must therefore finish before the
        next forward, so it cannot move to a write-behind thread. A chunk
        with one of those blocks missing or null is not stored. Appends to
        the caller's ``keys`` and ``handles``.
        """
        handler = self._handler
        assert handler is not None
        group = cache.group
        (blocks,) = cache.tensors
        ct = self._kv_chunk_tokens
        per = ct // group.block_size
        stored = group.stored_blocks(ct)
        spans = cache.spans if self._use_layerwise else ((0, group.group_page_bytes),)
        queued = set(keys)  # the keys already queued, for constant-time lookups
        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta, group)
            block_ids = req_meta.group_block_ids[group.group_id]
            for ci in _step_chunks(req_meta, ct, len(chunk_keys)):
                if self._stopped is not None:
                    return
                base = group.object_key(chunk_keys[ci], ct)
                if self._node_mode and self._use_layerwise:
                    done_key = _chunk_done_key(base)
                    if done_key in queued or self._store_pending(done_key):
                        continue
                object_keys = (
                    [_chunk_layer_key(base, i) for i in range(len(spans))]
                    if self._use_layerwise
                    else [base]
                )
                if all(self._is_stored(k) or k in queued for k in object_keys):
                    if self._use_layerwise and not self._is_stored(
                        _chunk_done_key(base)
                    ):
                        # Its layers are in but its marker failed: retry it.
                        markers[base] = object_keys
                    continue
                ids = block_ids[(ci + 1) * per - stored : (ci + 1) * per]
                if len(ids) < stored or 0 in ids:
                    logger.error(
                        "Maru group store: req %s lacks a block of chunk %d of "
                        "group %d (blocks %s); skipping",
                        req_meta.req_id,
                        ci,
                        group.group_id,
                        ids,
                    )
                    continue
                if self._node_mode and self._use_layerwise:
                    self._store_group_layers(cache, req_meta, base, ids, refs)
                    queued.add(done_key)
                    continue
                index = torch.tensor(ids, device=blocks.device)
                for key, (offset, size) in zip(object_keys, spans, strict=True):
                    if self._is_stored(key) or key in queued:
                        continue
                    nbytes = stored * size
                    handle = None
                    held = [blocks, index]
                    refs.append(held)
                    try:
                        handle = handler.alloc(nbytes)
                        obj = torch.frombuffer(handle.buf[:nbytes], dtype=torch.uint8)
                        dst = obj.view(stored, size)
                        source = blocks[index, offset : offset + size]
                        held.extend([obj, dst, source])
                        dst.copy_(source)
                    except Exception as e:
                        if self._stop_if_unconfirmed(e, handle, refs):
                            raise _UnconfirmedCopyError(self._stopped) from e
                        logger.error("Maru group store error: %s: %s", key, e)
                        if handle is not None:
                            self._free_handles_best_effort([handle])
                        refs.pop()
                        continue
                    refs.pop()  # the blocking copy finished
                    keys.append(key)
                    handles.append(handle)
                    queued.add(key)
                if self._use_layerwise:
                    markers[base] = object_keys

    def _store_group_layers(
        self,
        cache: GroupCache,
        req_meta: MaruReqMeta,
        base: str,
        ids: list[int],
        refs: list[Any],
    ) -> None:
        """Reserve a chunk's pages, copy its layers and publish after WRITE_DONE."""
        handler = self._handler
        assert handler is not None
        (blocks,) = cache.tensors
        pages: list[Any] = []
        held: list[Any] = [blocks, pages]
        refs.append(held)
        layers = {}
        try:
            marker = handler.alloc(1)
            pages.append(marker)
            for i, (_, width) in enumerate(cache.spans):
                handle = handler.alloc(len(ids) * width)
                pages.append(handle)
                layers[i] = (_chunk_layer_key(base, i), handle)
            index = torch.tensor(ids, device=blocks.device)
            held.append(index)
            for i, (offset, width) in enumerate(cache.spans):
                dst = torch.frombuffer(
                    layers[i][1].buf[: len(ids) * width], dtype=torch.uint8
                ).view(len(ids), width)
                source = blocks[index, offset : offset + width]
                held.extend([dst, source])
                dst.copy_(source)
                del held[-2:]  # the blocking copy finished
        except Exception as e:
            if self._stop_if_unconfirmed(e, refs):
                raise _UnconfirmedCopyError(self._stopped) from e
            self._note_store_skip(base, e, "group layerwise store")
            self._free_handles_best_effort(pages)
        else:
            self._publish_chunk_layers(base, marker, layers)
        refs.pop()  # the blocking copies finished

    def _packed_store_kernel_ctx(self, attn_metadata: Any) -> tuple | None:
        """Kernel ctx for the coalesced packed store, or None for the fallback.

        Same contract as ``_packed_load_kernel_ctx`` but built from the
        registered KV caches (``save_kv_layer`` only sees one layer per call)
        and cached — the pointer table is static after ``register_kv_caches``.
        The kernel/fallback decision is stable across a step's per-layer calls
        because every gate (device, tensor rank, layout, c_ops import) is
        static, so the two paths never mix within one step. An unusable kernel
        is cached as ``False`` to avoid re-probing (e.g. re-attempting the
        import) on every per-layer call.
        """
        if self._store_kernel_unusable:
            return None
        if self._store_kernel_ctx is not None:
            return self._store_kernel_ctx
        if not self._kv_caches or self._num_layers <= 0:
            return None  # not registered yet; resolve on a later call
        if self._node_mode and not self._lease_buffers_gpu_accessible():
            # Page-locking of staging or node pools unknown until connected,
            # and a node adds its first pool only when stores ask for room:
            # decide once the pools are page-locked
            return None
        layers = [
            (name, kv_cache, self._get_layer_index(name))
            for name, kv_cache in self._kv_caches.items()
        ]
        ctx = self._packed_load_kernel_ctx(layers, attn_metadata)
        if ctx is None:
            self._store_kernel_unusable = True
        else:
            self._store_kernel_ctx = ctx
        if ctx is not None:
            logger.info(
                "Maru packed store: coalesced kernel D2H enabled (%d layers)",
                self._num_layers,
            )
        else:
            logger.info("Maru packed store: kernel unusable; per-layer fallback")
        return ctx

    def _slab_target(self) -> _SlabTarget | None:
        """The single-group model's slab: every registered layer."""
        per_layer_bytes = self._chunk_object_bytes()
        if per_layer_bytes is None:
            return None
        sample = next(iter(self._kv_caches.values()))
        return _SlabTarget(
            self._num_layers, per_layer_bytes, sample.dtype, sample.device
        )

    def _store_packed_slabs(
        self, kernel: tuple, metadata: MaruConnectorMetadata
    ) -> None:
        """Gather completed chunks to CXL and register them.

        Runs once per step, from the last layer's ``save_kv_layer`` call —
        every layer's KV for the step is in the paged buffers by then.
        """
        target = self._slab_target()
        if target is None:
            logger.error("Maru packed store: cannot size slab; skipping step")
            return
        keys: list[str] = []
        handles: list = []
        try:
            self._gather_packed_slabs(kernel, metadata, target, keys, handles)
        finally:
            self._register_objects(keys, handles, "packed")

    def _register_objects(self, keys: list[str], handles: list, what: str) -> None:
        """Register gathered objects with one ``batch_store``; on maru_node
        without waiting (``_publish_on_node``), as the engine thread must not
        wait for MaruServer's commit."""
        if not keys or self._kept_if_stopped(handles):
            return
        if self._node_mode:
            self._register_objects_behind(keys, handles)
            return
        handler = self._handler
        assert handler is not None
        # batch_store takes ownership of every handle (frees duplicates and
        # failures internally); it only raises before consuming any, so the
        # except path must free them all.
        try:
            results = self._store_objects(keys, handles, handler)
        except Exception as e:
            logger.error("Maru %s batch_store failed: %s", what, e)
            self._free_handles_best_effort(handles)
            return
        for key, ok in zip(keys, results, strict=False):
            if ok:
                self._record_stored(key)
            else:
                logger.warning("Maru %s store failed: %s", what, key)

    def _gather_packed_slabs(
        self,
        kernel: tuple,
        metadata: MaruConnectorMetadata,
        slab_target: _SlabTarget,
        keys: list[str],
        handles: list,
    ) -> None:
        """Gather completed chunks directly to pinned CXL or stage a copy.

        Each chunk's whole KV_2LTD slab is written by one
        ``multi_layer_kv_transfer(D2H)`` reading the paged GPU cache directly
        into the pinned CXL slab (no staging), queued on a stream of its own
        (not write-behind's) that first waits on the compute stream so the
        step's KV writes are visible. Unpinned slabs use one reusable device
        buffer followed by a blocking copy to CXL.

        Appends each slab's key and handle to ``keys`` and ``handles``, which
        the caller owns and registers. The stream is synchronized before
        returning, on an exception too, so every appended slab is fully in
        CXL and nothing allocated is lost. If synchronizing fails, the slabs
        this call appended may not have landed: they are removed before the
        error propagates, so none of them is registered, and freed unless
        the error is a CUDA error. A CUDA error, there or from a copy, stops
        the worker and keeps the pages, staging and slot tensors.
        """
        ops, ptrs, pbs, block_size, head_size, fmt = kernel
        handler = self._handler
        assert handler is not None
        num_layers = slab_target.num_layers
        slab_bytes = slab_target.layer_bytes * num_layers
        dev, dtype = slab_target.device, slab_target.dtype
        ct = self._kv_chunk_tokens

        stream: torch.cuda.Stream | None = None
        if dev.type == "cuda" and torch.cuda.is_available():
            if self._sync_store_stream is None or self._sync_store_stream_device != dev:
                self._sync_store_stream = torch.cuda.Stream(device=dev)
                self._sync_store_stream_device = dev
            stream = self._sync_store_stream
            self._checked(stream.wait_stream, torch.cuda.current_stream(dev))
            stream_ctx = torch.cuda.stream(stream)
        else:
            import contextlib

            stream_ctx = contextlib.nullcontext()

        first_key = len(keys)
        staging: torch.Tensor | None = None
        slot_devs: list[torch.Tensor] = []  # read by the queued copies
        staged_chunks = 0
        # Requests sharing a prefix can yield the same base_key within one
        # step; the single end-of-step batch_store no longer dedupes them the way
        # the per-request fallback's eager _stored_keys updates did.
        seen_keys: set[str] = set()
        try:
            with stream_ctx:
                for req_meta in self._store_entries(metadata):
                    if self._stopped is not None:
                        break
                    chunk_keys = self._slice_chunk_keys(req_meta, slab_target.group)
                    if not chunk_keys:
                        continue
                    chunks = _step_chunks(req_meta, ct, len(chunk_keys))
                    if not chunks:
                        continue

                    needed_tokens = chunks.stop * ct
                    slot_mapping = self._build_slot_mapping(
                        slab_target.block_ids(req_meta), needed_tokens
                    )
                    if slot_mapping.shape[0] < needed_tokens:
                        logger.error(
                            "Maru packed store: block_ids covers %d tokens but "
                            "chunks up to %d need %d for req %s; skipping",
                            slot_mapping.shape[0],
                            chunks.stop,
                            needed_tokens,
                            req_meta.req_id,
                        )
                        continue
                    slot_dev = self._checked(
                        slot_mapping.to, dev, held=(slot_mapping, staging, slot_devs)
                    )
                    slot_devs.append(slot_dev)

                    for ci in chunks:
                        if self._stopped is not None:
                            break
                        base_key = slab_target.key(chunk_keys[ci])
                        if self._store_pending(base_key) or base_key in seen_keys:
                            continue
                        seen_keys.add(base_key)
                        handle = None
                        try:
                            handle = handler.alloc(slab_bytes)
                            slab_host = torch.frombuffer(
                                handle.buf[:slab_bytes], dtype=dtype
                            ).view(2, num_layers, ct, -1)
                            target = slab_host
                            if not slab_host.is_pinned():
                                # Bound staging to one chunk even when a whole
                                # region failed CUDA registration. Copy before
                                # reusing it for the next chunk on this stream.
                                if staging is None:
                                    staging = torch.empty_like(slab_host, device=dev)
                                target = staging
                            ops.multi_layer_kv_transfer(
                                target,
                                ptrs,
                                slot_dev[ci * ct : (ci + 1) * ct],
                                dev,
                                pbs,
                                ops.TransferDirection.D2H,
                                fmt,
                                block_size=block_size,
                                head_size=head_size,
                            )
                            if target is not slab_host:
                                slab_host.copy_(target)
                                staged_chunks += 1
                        except Exception as e:
                            if self._stop_if_unconfirmed(e, handle, staging, slot_devs):
                                raise _UnconfirmedCopyError(self._stopped) from e
                            self._note_store_skip(base_key, e)
                            if handle is not None:
                                self._free_handles_best_effort([handle])
                            continue
                        keys.append(base_key)
                        handles.append(handle)
        finally:
            if stream is not None:
                try:
                    stream.synchronize()
                except Exception as e:
                    # The slabs may not have landed: none is registered
                    held = handles[first_key:]
                    del keys[first_key:], handles[first_key:]
                    if self._stop_if_unconfirmed(e, held, staging, slot_devs):
                        raise _UnconfirmedCopyError(self._stopped) from e
                    self._free_handles_best_effort(held)
                    raise
        if self._timing and len(keys) > first_key:
            mode = "kernel"
            if staged_chunks:
                mode += f", {staged_chunks} unpinned chunks staged"
            _emit_timing(
                f"packed-store {mode} {num_layers}L x {len(keys) - first_key}c"
            )

    def _store_packed_slabs_write_behind(
        self,
        kernel: tuple,
        metadata: MaruConnectorMetadata,
        target: _SlabTarget | None = None,
    ) -> None:
        """Queue packed stores without blocking the engine's forward path.

        The gather kernel writes one reusable device slab, followed by a
        non-blocking device-to-CXL copy. Reuse is safe because all operations
        share one ordered CUDA stream. Once the final D2H event fires, the
        completion thread registers every key with Maru. Keys are reserved
        before allocation so overlapping requests/steps never issue duplicate
        stores while an earlier copy is still in flight. ``target`` defaults
        to every registered layer of a single-group model.
        """
        handler = self._handler
        if handler is None:
            logger.error("Maru write-behind store: handler unavailable; skipping step")
            return
        ops, ptrs, pbs, block_size, head_size, fmt = kernel
        target = target or self._slab_target()
        if target is None:
            logger.error("Maru write-behind store: cannot size slab; skipping step")
            return
        num_layers = target.num_layers
        slab_bytes = target.layer_bytes * num_layers
        dev, dtype = target.device, target.dtype
        ct = self._kv_chunk_tokens

        # First collect request-to-key ownership on CPU. Shared-prefix keys
        # retain every request ID even though only one physical copy is queued.
        key_entries: dict[str, tuple[torch.Tensor, set[str]]] = {}
        for req_meta in self._store_entries(metadata):
            chunk_keys = self._slice_chunk_keys(req_meta, target.group)
            if not chunk_keys:
                continue
            end_chunk = _step_chunks(req_meta, ct, len(chunk_keys)).stop
            # Chunked-prefill intermediate steps have not produced a first
            # token yet. Defer them and, on the prompt-completing step, store
            # every chunk the request computed from the full accumulated block
            # list. This avoids competing with the remaining prefill and
            # coalesces all chunks into one write-behind batch. The chunks
            # before store_start_token are already covered by the Maru hit;
            # a GPU prefix-cache hit alone does not establish that coverage.
            if end_chunk < len(chunk_keys):
                continue
            start_chunk = req_meta.store_start_token // ct
            if start_chunk >= end_chunk:
                continue

            loaded_keys: frozenset[str] = frozenset()
            if self._node_mode:
                with self._async_load_lock:
                    loaded = self._loaded_request_keys.get(req_meta.req_id)
                    if loaded is not None:
                        loaded_keys = frozenset(loaded[1])
            chunks = [
                ci
                for ci in range(start_chunk, end_chunk)
                if chunk_keys[ci] not in loaded_keys
            ]
            if not chunks:
                continue

            needed_tokens = end_chunk * ct
            slot_mapping = self._build_slot_mapping(
                target.block_ids(req_meta), needed_tokens
            )
            if slot_mapping.shape[0] < needed_tokens:
                logger.error(
                    "Maru write-behind store: block_ids covers %d tokens but "
                    "chunks up to %d need %d for req %s; skipping",
                    slot_mapping.shape[0],
                    end_chunk,
                    needed_tokens,
                    req_meta.req_id,
                )
                continue
            for ci in chunks:
                base_key = target.key(chunk_keys[ci])
                chunk_slots = slot_mapping[ci * ct : (ci + 1) * ct]
                entry = key_entries.get(base_key)
                if entry is None:
                    key_entries[base_key] = (chunk_slots, {req_meta.req_id})
                else:
                    entry[1].add(req_meta.req_id)

        # Reserve new keys and attach request waiters to both new and already
        # pending keys. Completion of the original job wakes late joiners too.
        to_schedule: list[tuple[str, torch.Tensor]] = []
        with self._store_lock:
            for base_key, (chunk_slots, req_ids) in key_entries.items():
                if self._is_stored(base_key):
                    continue
                waiters = self._store_key_waiters.setdefault(base_key, set())
                waiters.update(req_ids)
                for req_id in req_ids:
                    self._request_pending_store_keys.setdefault(req_id, set()).add(
                        base_key
                    )
                if base_key not in self._pending_store_keys:
                    self._pending_store_keys.add(base_key)
                    to_schedule.append((base_key, chunk_slots))

        if not to_schedule:
            return

        if self._store_stream is None or self._store_stream_device != dev:
            self._store_stream = torch.cuda.Stream(device=dev)
            self._store_stream_device = dev
        store_stream = self._store_stream
        self._checked(store_stream.wait_stream, torch.cuda.current_stream(dev))

        ready_keys: list[str] = []
        ready_handles: list[Any] = []
        slot_refs: list[torch.Tensor] = []
        # maru_node: chunks without credit wait on the device for the
        # write-behind thread to find some (_store_after_credit)
        credit_waiting: list[tuple[str, torch.Tensor]] = []
        # The batch's staging, taken once: what its copies use is the batch's
        staging = self._store_staging
        with torch.cuda.stream(store_stream):
            for base_key, chunk_slots in to_schedule:
                if self._stopped is not None:
                    # Not queued; a stopped worker lets no request finish
                    self._complete_write_behind_keys([base_key], [False], reported=True)
                    continue
                handle = None
                try:
                    chunk_slots_dev = chunk_slots.to(dev, non_blocking=True)
                    slot_refs.append(chunk_slots_dev)
                    # Room to wait for credit, if none is at hand
                    reserved = self._node_mode and self._reserve_credit_wait(slab_bytes)
                    try:
                        handle = handler.alloc(
                            slab_bytes,
                            **({"retry_later": True} if reserved else {}),
                        )
                    except CreditUnavailableError:
                        if not reserved:
                            raise
                        try:
                            slab_dev = torch.empty(
                                slab_bytes // dtype.itemsize, dtype=dtype, device=dev
                            ).view(2, num_layers, ct, -1)
                            slot_refs.append(slab_dev)  # written by the gather
                            ops.multi_layer_kv_transfer(
                                slab_dev,
                                ptrs,
                                chunk_slots_dev,
                                dev,
                                pbs,
                                ops.TransferDirection.D2H,
                                fmt,
                                block_size=block_size,
                                head_size=head_size,
                            )
                        except BaseException:
                            self._release_credit_wait(slab_bytes)
                            raise
                        credit_waiting.append((base_key, slab_dev))
                        continue
                    except BaseException:
                        if reserved:
                            self._release_credit_wait(slab_bytes)
                        raise
                    if reserved:
                        self._release_credit_wait(slab_bytes)
                    if self._credit_drought:
                        self._set_credit_drought(False)
                    slab_host = torch.frombuffer(
                        handle.buf[:slab_bytes], dtype=dtype
                    ).view(2, num_layers, ct, -1)
                    if (
                        staging is None
                        or staging.shape != slab_host.shape
                        or staging.dtype != dtype
                        or staging.device != dev
                    ):
                        staging = torch.empty_like(slab_host, device=dev)
                        self._store_staging = staging
                    ops.multi_layer_kv_transfer(
                        staging,
                        ptrs,
                        chunk_slots_dev,
                        dev,
                        pbs,
                        ops.TransferDirection.D2H,
                        fmt,
                        block_size=block_size,
                        head_size=head_size,
                    )
                    # Maru cudaHostRegister's the CXL mapping, so this uses the
                    # copy engine rather than keeping SMs busy for the D2H.
                    slab_host.copy_(staging, non_blocking=True)
                except Exception as e:
                    if self._stop_if_unconfirmed(
                        e, handle, ready_handles, slot_refs, staging, credit_waiting
                    ):
                        self._complete_write_behind_keys(
                            [base_key], [False], reported=True
                        )
                        continue
                    if self._expected_store_skip(e):
                        self._note_store_skip(base_key, e)  # rate-limited
                    else:
                        logger.error(
                            "Maru write-behind prepare error: %s: %s", base_key, e
                        )
                    if handle is not None:
                        self._free_handles_best_effort([handle])
                    self._complete_write_behind_keys([base_key], [False], reported=True)
                    continue
                ready_keys.append(base_key)
                ready_handles.append(handle)

            if not (ready_keys or credit_waiting):
                return
            if staging is not None:
                slot_refs.append(staging)  # read by the D2H copies
            try:
                event = torch.cuda.Event()
                event.record(store_stream)
            except Exception as e:
                if not self._stop_if_unconfirmed(
                    e, ready_handles, slot_refs, credit_waiting
                ):
                    if not self._node_mode:
                        raise
                    logger.error("Maru write-behind event failed: %s", e)
                    try:
                        store_stream.synchronize()
                    except Exception as wait_error:
                        if not self._stop_if_unconfirmed(
                            wait_error, ready_handles, slot_refs, credit_waiting
                        ):
                            logger.error(
                                "Maru write-behind drain failed: %s", wait_error
                            )
                        else:
                            return
                    if self._kept_if_stopped(ready_handles, slot_refs, credit_waiting):
                        return
                    self._free_handles_best_effort(ready_handles)
                    keys = ready_keys + self._drop_credit_waiting(credit_waiting)
                    self._complete_write_behind_keys(keys, [False] * len(keys))
                    return
                keys = ready_keys + [key for key, *_ in credit_waiting]
                self._complete_write_behind_keys(keys, [False] * len(keys))
                return

        if self._store_executor is None:
            self._store_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="maru-write-behind"
            )
        try:
            self._store_executor.submit(
                self._finish_write_behind_store,
                event,
                ready_keys,
                ready_handles,
                slot_refs,
                credit_waiting,
            )
        except Exception as e:
            # Executor creation/submission failures are exceptional. Drain the
            # queued copies before freeing their destination handles.
            logger.error("Maru write-behind submit failed: %s", e)
            try:
                event.synchronize()
            except Exception as wait_error:
                if not self._stop_if_unconfirmed(
                    wait_error, ready_handles, slot_refs, credit_waiting
                ):
                    raise
            self._free_handles_best_effort(ready_handles)
            keys = ready_keys + self._drop_credit_waiting(credit_waiting)
            self._complete_write_behind_keys(keys, [False] * len(keys))

    def _finish_write_behind_store(
        self,
        event: torch.cuda.Event | None,
        keys: list[str],
        handles: list[Any],
        refs: list[Any],
        credit_waiting: list[tuple[str, torch.Tensor]] | None = None,
    ) -> None:
        """Wait for D2H and register a write-behind batch off-thread.

        ``event`` is None for objects the engine thread already copied.
        ``credit_waiting``: maru_node chunks gathered to the device for want of
        credit, stored once some comes (``_store_after_credit``). A stopped
        worker registers and frees nothing and finishes no request, also
        when its wait here succeeds.
        """
        handler = self._handler
        credit_waiting = credit_waiting or []
        later = [key for key, *_ in credit_waiting]
        if self._kept_if_stopped(handles, refs, credit_waiting):
            self._complete_write_behind_keys(keys + later, [False] * len(keys + later))
            return
        try:
            if event is not None:
                event.synchronize()
        except Exception as e:
            if not self._stop_if_unconfirmed(e, handles, refs, credit_waiting):
                logger.error("Maru write-behind D2H failed: %s", e)
                self._free_handles_best_effort(handles)
                self._drop_credit_waiting(credit_waiting)
            self._complete_write_behind_keys(keys + later, [False] * len(keys + later))
            return
        if handler is None:
            logger.error("Maru write-behind completion: handler unavailable")
            self._drop_credit_waiting(credit_waiting)
            self._complete_write_behind_keys(keys + later, [False] * len(keys + later))
            return
        if self._kept_if_stopped(handles, refs, credit_waiting):
            self._complete_write_behind_keys(keys + later, [False] * len(keys + later))
            return
        refs.clear()  # safe to release stream inputs after the event
        if self._node_mode:
            # The blocks are read: their requests need not wait for MaruServer
            with self._store_lock:
                self._release_store_waiters(keys + later)
            self._publish_on_node(keys, handles)
            if credit_waiting:
                # Waits for credit on a thread of its own: later batches'
                # blocks and WRITE_DONEs do not wait behind it
                if self._credit_executor is None:
                    self._credit_executor = ThreadPoolExecutor(
                        max_workers=1, thread_name_prefix="maru-credit-wait"
                    )
                try:
                    self._credit_executor.submit(
                        self._store_after_credit, handler, credit_waiting
                    )
                except RuntimeError:  # shut down: store what has credit now
                    self._store_after_credit(handler, credit_waiting)
            return

        try:
            results = self._store_objects(keys, handles, handler)
        except Exception as e:
            logger.error("Maru write-behind batch_store failed: %s", e)
            self._free_handles_best_effort(handles)
            self._complete_write_behind_keys(keys, [False] * len(keys))
            return

        # Treat a malformed short response as failure rather than leaving keys
        # and request-owned blocks pending forever.
        if len(results) < len(keys):
            results.extend([False] * (len(keys) - len(results)))
        self._complete_write_behind_keys(keys, results[: len(keys)])
        if self._timing:
            _emit_timing(f"write-behind packed-store {len(keys)}c")

    def _store_after_credit(
        self, handler: Any, credit_waiting: list[tuple[str, torch.Tensor]]
    ) -> None:
        """Store chunks the engine thread found no credit for (maru-credit-wait
        thread): wait up to ``_STORE_CREDIT_WAIT_S`` in all for credit, copy
        each from the device to its page and publish them; skip the rest. A
        wait that times out skips such chunks until credit comes again, and
        nothing waits once shutdown started. A copy's CUDA error stops the
        worker and keeps its page, its slab and the chunks still waiting."""
        deadline = time.monotonic() + _STORE_CREDIT_WAIT_S
        keys: list[str] = []
        handles: list[Any] = []
        while credit_waiting:
            if self._kept_if_stopped(credit_waiting):
                break
            base_key, slab = credit_waiting.pop(0)
            nbytes = slab.numel() * slab.element_size()
            with self._credit_wait_lock:
                hurry = self._credit_drought or self._stores_closing
            handle = None
            try:
                handle = handler.alloc(
                    nbytes,
                    wait_s=0.0 if hurry else max(0.0, deadline - time.monotonic()),
                )
                page = torch.frombuffer(handle.buf[:nbytes], dtype=slab.dtype)
                page.view(slab.shape).copy_(slab)
            except Exception as e:
                if self._stop_if_unconfirmed(e, handle, slab, credit_waiting):
                    nbytes = 0  # its room stays taken with the slab
                    self._complete_write_behind_keys([base_key], [False], reported=True)
                    break
                if isinstance(e, CreditUnavailableError):
                    self._set_credit_drought(True)
                self._log_store_skip(e)
                if handle is not None:
                    self._free_handles_best_effort([handle])
                self._complete_write_behind_keys([base_key], [False], reported=True)
            else:
                self._set_credit_drought(False)
                if (
                    getattr(handle, "remote", None) is not None
                    and handle.location is None
                ):
                    self._publish_on_node([base_key], [handle])
                else:
                    keys.append(base_key)
                    handles.append(handle)
            finally:
                del slab  # its device memory goes now, unless kept
                self._release_credit_wait(nbytes)
        if credit_waiting:
            # Stopped: these stay on the device, unstored
            later = [key for key, *_ in credit_waiting]
            self._complete_write_behind_keys(later, [False] * len(later), reported=True)
        self._publish_on_node(keys, handles)

    def _reserve_credit_wait(self, nbytes: int) -> bool:
        """Room on the device for a chunk to wait for credit; none while
        credit is scarce, past the cap, or once shutdown started."""
        with self._credit_wait_lock:
            if (
                self._credit_drought
                or self._stores_closing
                or self._credit_wait_bytes + nbytes > _CREDIT_WAIT_MAX_BYTES
            ):
                return False
            self._credit_wait_bytes += nbytes
            return True

    def _release_credit_wait(self, nbytes: int) -> None:
        with self._credit_wait_lock:
            self._credit_wait_bytes -= nbytes

    def _drop_credit_waiting(
        self, credit_waiting: list[tuple[str, torch.Tensor]]
    ) -> list[str]:
        """Give up chunks waiting for credit, kept once stopped; their keys."""
        keys = [key for key, *_ in credit_waiting]
        if not credit_waiting or self._kept_if_stopped(credit_waiting):
            return keys
        nbytes = sum(slab.numel() * slab.element_size() for _, slab in credit_waiting)
        credit_waiting.clear()
        self._release_credit_wait(nbytes)
        return keys

    def _set_credit_drought(self, drought: bool) -> None:
        with self._credit_wait_lock:
            self._credit_drought = drought

    def _log_store_skip(self, exc: Exception) -> None:
        """Log a skipped store at most once a minute, from any thread."""
        now = time.monotonic()
        with self._credit_wait_lock:
            if now - self._last_skip_warning < 60.0:
                return
            self._last_skip_warning = now
        logger.warning(
            "Maru store skipped (%s); further skips are not logged for 60 s", exc
        )

    def _complete_write_behind_keys(
        self, keys: list[str], results: list[bool], *, reported: bool = False
    ) -> None:
        """Publish key outcomes and release all request waiters atomically.

        ``reported``: the caller already logged why the keys failed. A stopped
        worker lets no waiting request finish: a copy may still read its
        blocks.
        """
        with self._store_lock:
            for base_key, ok in zip(keys, results, strict=True):
                if ok:
                    self._record_stored(base_key)
                elif not reported:
                    logger.warning("Maru write-behind store failed: %s", base_key)
                self._pending_store_keys.discard(base_key)
            self._release_store_waiters(keys)

    def _release_store_waiters(self, keys: list[str]) -> None:
        """Let the requests waiting for ``keys`` finish, the keys pending or
        not; none once stopped. Caller holds ``_store_lock``."""
        if self._stopped is not None:
            return
        for base_key in keys:
            for req_id in self._store_key_waiters.pop(base_key, set()):
                pending = self._request_pending_store_keys.get(req_id)
                if pending is None:
                    continue
                pending.discard(base_key)
                if not pending:
                    del self._request_pending_store_keys[req_id]

    def _note_store_skip(
        self, base_key: str, exc: Exception, what: str = "packed save"
    ) -> None:
        """Report a chunk whose store fails in this step.

        On the node path a full staging buffer or an unavailable pool is
        expected while loads hold the slots or the pool recovers, and on
        maru_node no credit at hand: the chunk is skipped for the rest of the
        step and logged at most once a minute. Other errors, and other
        backends, log every chunk, as a ``what`` error.
        """
        if self._expected_store_skip(exc):
            self._skipped_slabs.add(base_key)
            self._log_store_skip(exc)
            return
        logger.error("Maru %s error: %s: %s", what, base_key, exc)

    def _expected_store_skip(self, exc: Exception) -> bool:
        """A store the backend skips in normal operation (no room now)."""
        if self._node_mode:
            return isinstance(exc, CreditUnavailableError | StorageUnavailableError)
        return False

    def _discard_pending_slab(self, base_key: str) -> None:
        """Drop a half-filled slab entry after an error and free its handle.

        The entry always leaves ``_pending_slabs`` so a later layer of the
        same chunk cannot resume writing into a discarded slab. A handle that
        cannot be freed yet (no live handler) is queued in
        ``_orphan_slab_handles`` for the next sweep instead of being dropped
        on the floor.
        """
        entry = self._pending_slabs.pop(base_key, None)
        if entry is None or entry[0] is None:
            return
        self._free_slab_handle(entry[0])

    def _free_slab_handle(self, handle: Any) -> None:
        """Free one slab handle, queueing it for retry if no handler is up."""
        if self._kept_if_stopped(handle):
            return
        handler = self._handler
        if handler is None:
            self._orphan_slab_handles.append(handle)
            return
        try:
            handler.free(handle)
        except Exception:
            pass

    def _reclaim_stale_pending_slabs(self) -> None:
        """Free fallback slabs left incomplete by a previous step.

        ``_pending_slabs`` entries are strictly intra-step: every layer of a
        chunk writes its plane within one step, and complete entries are
        registered and removed immediately. Any entry still present at a step
        boundary is unfinishable — a mid-chunk error discarded the original
        slab and a later layer re-created the entry with a ``written`` set
        that can never reach ``_num_layers``, or part of the step's
        ``save_kv_layer`` calls were skipped while the handler was
        unavailable. Left alone, each such entry pins a slab-sized CXL
        allocation forever.

        Handles orphaned by an earlier sweep that ran without a handler are
        retried here first.
        """
        self._skipped_slabs.clear()
        if self._pending_layer_objects:
            stale_chunks = list(self._pending_layer_objects)
            for base_key in stale_chunks:
                self._drop_layer_objects(base_key)
            self._skipped_slabs.clear()
            now = time.monotonic()
            if now - self._last_drop_warning >= 60.0:
                self._last_drop_warning = now
                logger.warning(
                    "Maru layerwise store: dropped %d incomplete chunk(s) at a "
                    "step boundary; further drops are not logged for 60 s",
                    len(stale_chunks),
                )
        if self._orphan_slab_handles and self._handler is not None:
            orphans = self._orphan_slab_handles
            self._orphan_slab_handles = []
            for handle in orphans:
                self._free_slab_handle(handle)
        if not self._pending_slabs:
            return
        stale = list(self._pending_slabs)
        for base_key in stale:
            self._discard_pending_slab(base_key)
        logger.warning(
            "Maru packed store: reclaimed %d stale slab(s) at step boundary",
            len(stale),
        )

    def _free_handles_best_effort(self, handles: list) -> None:
        """Free alloc handles no store took: after a ``batch_store`` or
        ``store_async`` call raised, or of a chunk that is dropped.

        ``batch_store`` owns the handles once it runs (it frees duplicates and
        failures internally); every exception it or ``store_async`` lets
        escape is raised before any handle is consumed, so freeing them here
        cannot double-free, and freeing a stored handle does nothing. Without
        this, a single RPC hiccup during a store step would leak every
        not-yet-registered page. A stopped worker keeps them instead.
        """
        if self._kept_if_stopped(handles):
            return
        handler = self._handler
        if handler is None:
            return
        for handle in handles:
            try:
                handler.free(handle)
            except Exception:
                pass

    def _is_stored(self, key: str, recheck: bool = True) -> bool:
        """Check worker ownership and queue skipped cxl stores for recheck."""
        if self._node_mode:
            return self._handler is not None and self._handler.has_local(key)
        if key not in self._stored_keys:
            return False
        if recheck:
            self._skipped_as_stored.add(key)
        return True

    def confirm_skipped_stores(self) -> None:
        """Forget the stored keys MaruServer no longer has (once per step).

        A store skips a chunk whose key is in ``_stored_keys``. Being asked to
        store a chunk again is the sign that a lookup did not find it, so the
        keys skipped in the step are checked with one ``batch_exists``. A key
        that is gone leaves the set, and the chunk is stored the next time it
        is computed. If MaruServer cannot be asked, nothing is forgotten: no
        answer is not a delete, and forgetting every skipped key would copy
        all of them again in the next step.
        """
        if not self._skipped_as_stored:
            return
        skipped, self._skipped_as_stored = self._skipped_as_stored, set()
        handler = self._handler
        if handler is None or self._stopped is not None:
            return
        keys = sorted(skipped)
        try:
            exists = handler.batch_exists(keys, strict=True)
        except Exception:
            logger.debug("Maru could not confirm skipped stores", exc_info=True)
            return
        if len(exists) != len(keys):
            return
        gone = [key for key, found in zip(keys, exists, strict=True) if not found]
        if gone:
            self._stored_keys.difference_update(gone)
            logger.info(
                "Maru: %d stored object(s) were deleted; their chunks are "
                "stored again when next computed",
                len(gone),
            )

    def _record_stored(self, key: str) -> None:
        if not self._node_mode:
            self._stored_keys.add(key)

    def _write_done_marker(self, base_key: str) -> None:
        """Write a chunk's ``_DONE`` marker once all its layers are stored.

        The scheduler's exists-check keys on ``_DONE`` to know a chunk is fully
        populated across layers. (TODO: alloc(1) still consumes a full CXL page;
        a metadata-only store in MaruHandler would remove this waste.)
        """
        handler = self._handler
        if handler is None or self._stopped is not None:
            return
        done_key = _chunk_done_key(base_key)
        done_h = None
        try:
            done_h = handler.alloc(1)
            if self._kept_if_stopped(done_h):
                done_h = None  # stopped meanwhile: not stored, kept
                return
            stored = handler.store(done_key, handle=done_h)
            done_h = None  # ownership transferred to store
            if stored:
                self._record_stored(done_key)
        except Exception as e:
            logger.warning("Failed to store _DONE marker for %s: %s", base_key, e)
        finally:
            if done_h is not None:
                self._free_handles_best_effort([done_h])

    def shutdown(self):
        # An exceptional engine exit can skip get_finished() after the final
        # save hooks. Launch those recorded batches while CUDA and the handler
        # are still alive, then drain them below. A stopped worker stores
        # nothing more.
        queued = self._queued_store_batches
        self._queued_store_batches = []
        if queued and self._stopped is not None:
            logger.error("Maru: %d queued store batches dropped: stopped", len(queued))
            queued = []
        for kernel, metadata in queued:
            try:
                self._store_packed_slabs_write_behind(kernel, metadata)
            except Exception as e:
                logger.error("Maru: a queued store failed at shutdown: %s", e)
                self._stop_if_unconfirmed(e)
        # Write-behind jobs own CXL handles and use the handler. Drain them
        # before closing either the CUDA stream or MaruHandler; chunks still
        # waiting for credit take what is at hand and skip the rest.
        with self._credit_wait_lock:
            self._stores_closing = True
        if self._node_mode and self._handler is not None:
            self._handler.stop_credit_waits()  # also one under way
        if self._store_executor is not None:
            self._store_executor.shutdown(wait=True)
            self._store_executor = None
        if self._credit_executor is not None:
            self._credit_executor.shutdown(wait=True)
            self._credit_executor = None
        self._wait_node_stores(_NODE_STORE_DRAIN_S)
        if self._store_stream is not None:
            try:
                self._store_stream.synchronize()
            except Exception as e:
                logger.error("Error synchronizing Maru store stream: %s", e)
                self._stop_if_unconfirmed(e)
            self._store_stream = None
        if self._sync_store_stream is not None:
            try:
                self._sync_store_stream.synchronize()
            except Exception as e:
                logger.error("Error synchronizing Maru sync store stream: %s", e)
                self._stop_if_unconfirmed(e)
            self._sync_store_stream = None
        # Drain the loader thread before touching the handler or streams:
        # an in-flight job may still be retrieving/queueing copies.
        if self._async_load_executor is not None:
            self._async_load_executor.shutdown(wait=True)
            self._async_load_executor = None
        if self._async_load_stream is not None:
            try:
                self._async_load_stream.synchronize()
            except Exception as e:
                logger.error("Error synchronizing Maru async-load stream: %s", e)
                self._stop_if_unconfirmed(e)
            self._async_load_stream = None
        if self._load_stream is not None:
            try:
                self._load_stream.synchronize()
            except Exception as e:
                logger.error("Error synchronizing Maru load stream: %s", e)
                self._stop_if_unconfirmed(e)
            self._load_stream = None
        # Copies the loader thread queued read pinned buffers and CXL views
        # that the lines below drop and unmap. A run where every request took
        # the off-thread path never created _load_stream, so these streams are
        # the only thing still holding that memory.
        for stream in self._layerwise_streams:
            try:
                stream.synchronize()
            except Exception as e:
                logger.error("Error synchronizing Maru layerwise stream: %s", e)
                self._stop_if_unconfirmed(e)
        self._layerwise_streams = []
        self._layerwise_stream_device = None
        if self._trace_poller is not None:
            try:
                self._trace_poller.shutdown()
            except Exception:
                pass
        self._trace_fwd = None
        self._layer_load_events.clear()
        if self._stopped is not None:
            # Copies may still use the reads, pages, staging and mappings:
            # all stay, with the handler, until the process exits
            logger.error("Maru: stopped; buffers and mappings stay until exit")
            return
        self._store_staging = None
        # Chunks whose layers never all came: their pages go back
        for base_key in list(self._pending_layer_objects):
            self._drop_layer_objects(base_key)
        # Every stream is drained: no copy reads the node reads any more
        self._release_reads(
            [
                self._active_load_refs,
                self._async_load_refs,
                [list(load[1]) for load in self._copying_async_loads.values()],
                self._async_layerwise_loads,
            ]
        )
        self._active_load_refs.clear()
        with self._async_load_lock:
            self._async_layerwise_loads.clear()
            self._async_layerwise_events.clear()
            self._async_load_events.clear()
            self._async_load_refs.clear()
            self._copying_async_loads.clear()
            self._async_load_done.clear()
            self._recv_only_finished_req_ids.clear()
            self._inflight_async_load_req_ids.clear()
            self._abandoned_req_ids.clear()
            self._loaded_request_keys.clear()
        handler = self._handler or self._node_handler
        self._handler = self._node_handler = None
        if handler is not None:
            if self._node_mode:
                _log_node_counters(handler, "worker")
            try:
                handler.close()
            except Exception as e:
                logger.error("Error closing MaruHandler: %s", e)
        if self._refused_handler_close is not None:
            self._refused_handler_close.join()

    def _wait_node_stores(self, timeout_s: float) -> None:
        """Wait up to ``timeout_s`` in all for MaruServer to answer the stores
        in flight, a chunk's marker included (sent once its layers are)."""
        deadline = time.monotonic() + timeout_s
        with self._node_stores_done:
            while self._node_store_futures:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    logger.warning(
                        "Maru: %d stores not answered by MaruServer at shutdown",
                        len(self._node_store_futures),
                    )
                    return
                self._node_stores_done.wait(remaining)

    # ==============================
    # Helper methods
    # ==============================

    def _check_stage_layers(self, kv_caches: dict[str, torch.Tensor]) -> None:
        """Check that a pipeline stage holds exactly the layers its keys name.

        A stage's slab and per-layer keys count its layers from its first
        (``_get_layer_index``), so every layer of the range must have a KV
        cache here and none outside it.

        Raises:
            ValueError: If the stage's layers are not its key's range.
        """
        shard = self._kv_shard
        indices = [model_layer_index(name) for name in kv_caches]
        named = sorted(index for index in indices if index is not None)
        if None in indices or named != list(range(shard.layer_start, shard.layer_end)):
            unnamed = [n for n, i in zip(kv_caches, indices, strict=True) if i is None]
            raise ValueError(
                f"Maru: this pipeline stage's keys name layers "
                f"[{shard.layer_start}, {shard.layer_end}) of "
                f"{shard.total_layers}, but it registered KV caches for "
                f"{len(kv_caches)} layers numbered {named[:1]}..{named[-1:]}"
                + (f" and {unnamed[:3]} without a layer number" if unnamed else "")
                + "; Maru supports pipeline parallelism only when every layer "
                "of a stage keeps one KV cache"
            )

    def _get_layer_index(self, layer_name: str) -> int:
        """The layer's position in this worker's slab and per-layer keys.

        Its index in the model, counted from the first layer of the worker's
        pipeline stage (0 without pipeline parallelism), whose range the
        worker's keys name.
        """
        if self._kv_shard.splits_layers:
            # Registration checked that every name numbers its layer
            index = model_layer_index(layer_name)
        else:
            index = layer_index_in_name(layer_name)
        if index is not None:
            return index - self._kv_shard.layer_start
        for idx, name in enumerate(self._kv_caches):
            if name == layer_name:
                return idx
        logger.warning(
            "Could not determine layer index for %s, defaulting to 0. "
            "This may cause key collisions across layers.",
            layer_name,
        )
        return 0

    def _inject_kv_into_layer(
        self,
        dst_kv_cache: torch.Tensor,
        src_kv_data: torch.Tensor,
        slot_mapping: torch.Tensor,
        attn_metadata: AttentionMetadata | None,
        layer_name: str,
        num_chunks: int = 1,
        rows: tuple[int, int] | None = None,
    ) -> None:
        """Inject loaded KV cache data into the paged GPU buffer.

        ``rows``: write only token rows ``[a, b)`` of ``src_kv_data``, which
        holds ``num_chunks`` whole chunks, into ``slot_mapping`` (one slot per
        row); by default its leading rows, one per slot.

        The exact inverse of ``_extract_kv_from_layer``, branch for branch:
        - MLA: [num_blocks, block_size, ...], for an MLA model also when no
          metadata says so (an async load before the first forward)
        - Legacy rank-4 Triton: [num_blocks, num_kv_heads, block_size,
          head_dim], but never vLLM 0.29+'s logical page
        - Everything else: whatever axis order the backend chose, resolved at
          registration and canonicalized before the scatter.
        """
        from vllm.model_executor.layers.attention.mla_attention import (
            MLACommonMetadata,
        )
        from vllm.v1.attention.backends.triton_attn import (
            TritonAttentionMetadata,
        )

        layer_meta = (
            attn_metadata[layer_name]
            if isinstance(attn_metadata, dict)
            else attn_metadata
        )
        a, b = rows if rows is not None else (0, slot_mapping.shape[0])
        if b - a != slot_mapping.shape[0]:
            raise RuntimeError(
                f"Maru: rows [{a}, {b}) do not match {slot_mapping.shape[0]} slots"
            )

        if self._use_mla or isinstance(layer_meta, MLACommonMetadata):
            pages = _mla_pages(dst_kv_cache)
            page_size = pages.shape[1]
            src = _token_rows(src_kv_data, tuple(pages.shape[2:]), b)[a:]
            pages[slot_mapping // page_size, slot_mapping % page_size] = src
        elif (
            isinstance(layer_meta, TritonAttentionMetadata)
            and dst_kv_cache.dim() == 4
            and not _is_logical_page_layout(self._cache_layout)
        ):
            # Legacy rank-4 Triton; rank-5 takes the layout branch (see
            # _extract_kv_from_layer). This reshape assumes dim 1 is the head
            # axis and would misplace rank-5's K/V axis.
            block_idxs = slot_mapping // self._block_size
            offsets = slot_mapping % self._block_size
            src = _token_rows(
                src_kv_data, (dst_kv_cache.shape[1], dst_kv_cache.shape[3]), b
            )[a:]
            dst_kv_cache[block_idxs, :, offsets] = src
        else:
            layout = self._layout_for(dst_kv_cache)
            if layout is None:
                # Same refusal as extract; the caller recomputes instead.
                raise RuntimeError(
                    "Maru: cannot inject KV for layout "
                    f"{tuple(dst_kv_cache.shape)}; unrecognized paged KV tensor"
                )
            # Derive row width from the registered cache, independently of
            # the number of slots this load needs to fill. Whole stored
            # chunks may include a final block the engine will recompute.
            row_width = dst_kv_cache.numel() // layout.page_buffer_size
            if row_width % 2:
                raise RuntimeError("Maru: cannot inject KV; odd fused K/V row width")
            src = _slab_rows(src_kv_data, num_chunks, row_width // 2, b)[:, a:]
            _scatter_kv(dst_kv_cache, layout, slot_mapping, src)

    def _extract_kv_from_layer(
        self,
        kv_layer: torch.Tensor,
        slot_mapping: torch.Tensor,
        attn_metadata: AttentionMetadata,
        layer_name: str = "",
    ) -> torch.Tensor:
        """Extract KV cache data from GPU paged buffer for given slots."""
        from vllm.model_executor.layers.attention.mla_attention import (
            MLACommonMetadata,
        )
        from vllm.v1.attention.backends.triton_attn import (
            TritonAttentionMetadata,
        )

        # Handle per-layer dict metadata (same as _inject_kv_into_layer)
        layer_meta = (
            attn_metadata[layer_name]
            if isinstance(attn_metadata, dict)
            else attn_metadata
        )

        if self._use_mla or isinstance(layer_meta, MLACommonMetadata):
            pages = _mla_pages(kv_layer)
            page_size = pages.shape[1]
            gathered = pages[slot_mapping // page_size, slot_mapping % page_size]
            return gathered.reshape(slot_mapping.shape[0], -1)
        elif (
            isinstance(layer_meta, TritonAttentionMetadata)
            and kv_layer.dim() == 4
            and not _is_logical_page_layout(self._cache_layout)
        ):
            # Legacy rank-4 Triton (NB, NH, BS, HD). Rank-5 Triton is the
            # common (NB, 2, BS, NH, HS) and takes the layout branch, which
            # also keeps its slab bytes K/V-major like every other backend.
            # So does vLLM 0.29+'s (NB, NH, BS, K|V) page: read through this
            # branch its token-major rows would not match the chunk slab.
            block_idxs = slot_mapping // self._block_size
            offsets = slot_mapping % self._block_size
            return kv_layer[block_idxs, :, offsets]
        else:
            # Callers expect [2, num_tokens, hidden]. Gather the wanted slots
            # from the canonical view; permuting the whole cache would copy it.
            layout = self._layout_for(kv_layer)
            if layout is None:
                # Refusing degrades the request to recompute. Guessing an axis
                # order would silently register scrambled KV instead.
                raise RuntimeError(
                    "Maru: cannot extract KV for layout "
                    f"{tuple(kv_layer.shape)}; unrecognized paged KV tensor"
                )
            return _gather_kv(kv_layer, layout, slot_mapping)

    def _layout_for(self, kv_layer: torch.Tensor) -> KVLayout | None:
        """Layout for ``kv_layer``: the registered one, else detect in place.

        The registered layout describes the first registered layer, so it is
        applied only when it actually fits this tensor — ``movedim`` with a
        rank-5 layout succeeds on a rank-3 tensor and returns wrong bytes, so
        a hybrid model's odd layers must be re-detected, not assumed. The
        detection fallback also covers caches attached without
        register_kv_caches.

        Raises:
            ValueError: As for :meth:`_resolve_kv_layout`, when ``kv_layer`` is
                detected here and holds the wrong number of kernel blocks.
        """
        shape = tuple(kv_layer.shape)
        layout = self._kv_layout
        if layout is not None and _layout_fits(layout, shape):
            return layout
        return _detect_block_kv_layout(
            shape,
            self._block_size,
            self._cache_layout,
            self._num_kv_heads,
            self._head_size,
            self._num_blocks,
        )

    def _resolve_kv_layout(self, kv_caches: dict[str, torch.Tensor]) -> KVLayout | None:
        """Detect the paged KV axis order once, at registration.

        Args:
            kv_caches: The registered per-layer KV tensors. The first is taken
                as representative; hybrid models whose layers differ in shape
                are not supported, as before.

        Returns:
            The resolved layout, or None when it is unrecognized. Callers then
            keep the default CXL page size and per-layer copies, exactly as
            before this detection existed.

        Raises:
            ValueError: The tensor holds kernel blocks, but not ``k`` of them
                for each of vLLM's blocks (see :func:`_detect_block_kv_layout`).
                Registration then fails instead of falling back to per-layer
                copies, which would read the wrong tokens.
        """
        if not kv_caches:
            return None
        sample = next(iter(kv_caches.values()))
        if not hasattr(sample, "shape"):
            return None
        kv_layout = self._cache_layout = _vllm_kv_cache_layout(self._cache_config)
        layout = _detect_block_kv_layout(
            tuple(sample.shape),
            self._block_size,
            kv_layout,
            self._num_kv_heads,
            self._head_size,
            self._num_blocks,
        )
        if layout is None:
            logger.warning(
                "MaruWorkerConnector: unrecognized KV layout %s "
                "(block_size=%d, kv_layout=%s); keeping default CXL page size "
                "and per-layer transfers",
                tuple(sample.shape),
                self._block_size,
                kv_layout,
            )
            return None
        if layout.kv_axis is None:
            kv = "fused"
        elif layout.kv_packed:
            kv = "split from the last dimension"
        else:
            kv = f"axis {layout.kv_axis}"
        kernel = (
            ""
            if layout.block_size == self._block_size
            else f" (kernel blocks, {self._block_size // layout.block_size} per "
            f"vLLM block of {self._block_size} tokens)"
        )
        logger.info(
            "MaruWorkerConnector: KV layout %s (%s) num_blocks=%d block_size=%d%s "
            "num_heads=%d head_size=%d K/V=%s",
            layout.format_name or ("logical page" if layout.kv_packed else "per-layer"),
            kv_layout,
            layout.num_blocks,
            layout.block_size,
            kernel,
            layout.num_heads,
            layout.head_size,
            kv,
        )
        return layout

    def _chunk_object_bytes(self) -> int | None:
        """Return the byte size of one ``(chunk x layer)`` KV object, or None.

        A stored object holds ``kv_chunk_tokens`` tokens of one layer's KV, so
        its size is ``kv_chunk_tokens x per_token_per_layer_bytes``. The
        per-token footprint divides the layer tensor by its token slots, which
        ``register_kv_caches`` already resolved for whatever axis order vLLM
        chose.

        Returns:
            Object size in bytes, or None when the layout was unrecognized, so
            the caller keeps the default CXL page size rather than guessing.
        """
        if not self._kv_caches:
            return None
        # Normally resolved in register_kv_caches; resolve here as well so a
        # connector that had caches attached directly still sizes correctly.
        layout = self._kv_layout or self._resolve_kv_layout(self._kv_caches)
        if layout is None:
            return None
        layer = next(iter(self._kv_caches.values()))
        total_bytes = int(layer.numel()) * int(layer.element_size())
        per_token_bytes = total_bytes // layout.page_buffer_size
        return int(per_token_bytes * self._kv_chunk_tokens)
