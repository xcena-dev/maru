# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared scaffolding for tests/unit/test_vllm_connector.py.

Holds the factories that several test classes need: connector instances,
the Flash attention metadata stand-in, request metadata, a handler mock
that captures stored objects, and the vLLM scheduler-output stand-ins.

torch and maru_vllm.connector are imported inside the functions that need
them, so importing this module never requires torch to be installed.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal
from unittest.mock import MagicMock

if TYPE_CHECKING:
    import torch

    from maru_vllm.connector import (
        MaruConnectorMetadata,
        MaruReqMeta,
        MaruSchedulerConnector,
        MaruWorkerConnector,
    )


# =============================================================================
# Connector factories
# =============================================================================


def make_worker(
    block_size: int,
    kv_chunk_tokens: int,
    extra_config: dict[str, Any] | None = None,
    num_kv_heads: int | None = None,
    head_size: int | None = None,
    kv_cache_layout: str | None = None,
    **kwargs: Any,
) -> MaruWorkerConnector:
    """Construct a MaruWorkerConnector (no CXL hardware or GPU required).

    ``kv_cache_layout`` is the layout the engine reports: a vLLM 0.29+
    ``KVCacheLayout`` name such as "LBNHC", or "NHD"/"HND" as older vLLM
    reports it. None leaves the worker to read vLLM's own. Other kwargs go
    to its constructor.
    """
    from maru_vllm.connector import MaruWorkerConnector

    return MaruWorkerConnector(
        block_size=block_size,
        kv_chunk_tokens=kv_chunk_tokens,
        extra_config={} if extra_config is None else extra_config,
        num_kv_heads=num_kv_heads,
        head_size=head_size,
        cache_config=resolved_cache_config(kv_cache_layout),
        **kwargs,
    )


def resolved_cache_config(kv_cache_layout: str | None) -> Any:
    """Stand-in for a vLLM 0.29+ ``CacheConfig`` with a resolved layout.

    It reports any name it is given, so "NHD"/"HND" stand for an older
    engine's ``get_kv_cache_layout()``, which this vLLM no longer has.
    """
    if kv_cache_layout is None:
        return None
    layout = SimpleNamespace(name=kv_cache_layout)
    return SimpleNamespace(
        kv_cache_layout=kv_cache_layout,
        get_resolved_kv_cache_layout=lambda: layout,
    )


def make_bare_worker(
    block_size: int = 16,
    kv_caches: dict[str, Any] | None = None,
    num_kv_heads: int | None = None,
    head_size: int | None = None,
    kv_cache_layout: str | None = None,
) -> MaruWorkerConnector:
    """Allocate a MaruWorkerConnector without running __init__.

    For tests of pure layout helpers that need only ``_block_size`` (and
    optionally ``_kv_caches``) rather than a fully wired connector.
    """
    from maru_vllm.connector import MaruWorkerConnector

    worker = MaruWorkerConnector.__new__(MaruWorkerConnector)
    worker._block_size = block_size
    worker._kv_caches = {}
    worker._num_kv_heads = num_kv_heads
    worker._head_size = head_size
    worker._cache_config = resolved_cache_config(kv_cache_layout)
    worker._cache_layout = kv_cache_layout
    # Resolved in register_kv_caches on a real connector; do it here so layout
    # aware helpers see the same value they would in production.
    worker._kv_layout = None
    if kv_caches is not None:
        worker._kv_caches = kv_caches
        worker._kv_layout = worker._resolve_kv_layout(kv_caches)
    return worker


def make_scheduler(
    block_size: int,
    kv_chunk_tokens: int,
    extra_config: dict[str, Any] | None = None,
    **kwargs: Any,
) -> MaruSchedulerConnector:
    """Construct a MaruSchedulerConnector; kwargs go to its constructor."""
    from maru_vllm.connector import MaruSchedulerConnector

    return MaruSchedulerConnector(
        block_size=block_size,
        kv_chunk_tokens=kv_chunk_tokens,
        extra_config={} if extra_config is None else extra_config,
        **kwargs,
    )


# A two-layer Llama config: enough for vLLM's ModelConfig to resolve the
# architecture offline, without downloading weights or a tokenizer.
_TINY_MODEL_CONFIG = {
    "architectures": ["LlamaForCausalLM"],
    "model_type": "llama",
    "hidden_size": 64,
    "intermediate_size": 128,
    "num_attention_heads": 2,
    "num_key_value_heads": 1,
    "num_hidden_layers": 2,
    "vocab_size": 128,
    "max_position_embeddings": 512,
    "rms_norm_eps": 1e-5,
    "torch_dtype": "float16",
}


def full_attention_group(layer_names: list[str], mla: bool = False, **spec: Any) -> Any:
    """A full-attention KV cache group, as the installed vLLM builds one.

    Args:
        layer_names: The group's layers.
        mla: Whether the layers hold MLA latents.
        **spec: Fields of the spec the layers share.
    """
    from vllm.v1 import kv_cache_interface

    if not hasattr(kv_cache_interface, "KVCacheGroup"):  # vLLM 0.34 and older
        name = "MLAAttentionSpec" if mla else "FullAttentionSpec"
        return kv_cache_interface.KVCacheGroupSpec(
            layer_names, getattr(kv_cache_interface, name)(**spec)
        )
    from vllm.v1.core.single_type_kv_cache_manager import FullAttentionManager

    name = "MLAAttentionSpec" if mla else "AttentionSpec"
    layer = FullAttentionManager.layer_config(getattr(kv_cache_interface, name)(**spec))
    return kv_cache_interface.KVCacheGroup.from_layers(
        dict.fromkeys(layer_names, layer)
    )


def make_vllm_scheduler(
    model_dir: Path,
    block_size: int,
    kv_chunk_tokens: int,
    extra_config: dict[str, Any] | None = None,
    num_blocks: int = 64,
    enable_prefix_caching: bool = False,
    speculative_method: Literal["draft_model", "eagle", "ngram"] | None = None,
    num_speculative_tokens: int = 16,
    max_model_len: int = 512,
    kv_cache_groups: list[Any] | None = None,
    kv_load_failure_policy: str = "recompute",
) -> Any:
    """Build a real vLLM Scheduler whose KV connector is MaruKVConnector.

    Going through vLLM's constructors keeps the scheduler's internal state
    in step with the installed vLLM, so tests exercise its real abort,
    free and completion paths instead of a hand-copied subset.

    Args:
        model_dir: Empty directory to hold the tiny model config.
        block_size: vLLM KV block size in tokens.
        kv_chunk_tokens: Maru chunk size in tokens.
        extra_config: Extra ``kv_connector_extra_config`` entries.
        num_blocks: GPU KV blocks the scheduler may allocate.
        enable_prefix_caching: Exercise sharing of computed GPU blocks.
        speculative_method: Optional draft-model, EAGLE or ngram configuration.
        num_speculative_tokens: Draft tokens when speculation is enabled.
        max_model_len: Token limit used by the model and scheduler.
        kv_cache_groups: The installed vLLM's KV cache groups, replacing the
            default single full-attention group, for models with several.
        kv_load_failure_policy: vLLM's policy for a failed KV load.

    Returns:
        The ``vllm.v1.core.sched.scheduler.Scheduler``; its
        ``connector._scheduler`` is the MaruSchedulerConnector under test.
    """
    import torch
    from vllm.config import (
        CacheConfig,
        DeviceConfig,
        KVTransferConfig,
        ModelConfig,
        ParallelConfig,
        SchedulerConfig,
        SpeculativeConfig,
        VllmConfig,
    )
    from vllm.platforms import current_platform
    from vllm.v1.core.sched.scheduler import Scheduler
    from vllm.v1.kv_cache_interface import KVCacheConfig
    from vllm.v1.structured_output import StructuredOutputManager

    (model_dir / "config.json").write_text(json.dumps(_TINY_MODEL_CONFIG))
    model_config = ModelConfig(
        model=str(model_dir),
        dtype="float16",
        seed=0,
        skip_tokenizer_init=True,
        enforce_eager=True,
        max_model_len=max_model_len,
    )
    speculative_config = None
    if speculative_method is not None:
        speculative_config = SpeculativeConfig(
            model="ngram" if speculative_method == "ngram" else str(model_dir),
            method=speculative_method,
            num_speculative_tokens=num_speculative_tokens,
            prompt_lookup_min=1,
            prompt_lookup_max=3,
            target_model_config=model_config,
            target_parallel_config=ParallelConfig(),
        )
    cache_config = CacheConfig(
        block_size=block_size,
        cache_dtype="auto",
        enable_prefix_caching=enable_prefix_caching,
    )
    # A CUDA build of vLLM on a host without a GPU, such as the CI unit-test
    # container, resolves no platform, and the DeviceConfig("auto") that
    # VllmConfig defaults to raises there. The scheduler never touches the
    # device, so such a host names the CPU instead.
    device_kwargs: dict[str, Any] = {}
    if not current_platform.device_type:
        device_kwargs["device_config"] = DeviceConfig(device="cpu")
    vllm_config = VllmConfig(
        model_config=model_config,
        speculative_config=speculative_config,
        scheduler_config=SchedulerConfig(
            max_num_seqs=4,
            max_num_batched_tokens=512,
            max_model_len=max_model_len,
            is_encoder_decoder=False,
            async_scheduling=False,
        ),
        cache_config=cache_config,
        kv_transfer_config=KVTransferConfig(
            kv_connector="MaruKVConnector",
            kv_connector_module_path="maru_vllm",
            kv_role="kv_both",
            kv_load_failure_policy=kv_load_failure_policy,
            kv_connector_extra_config={
                "maru_kv_chunk_tokens": kv_chunk_tokens,
                # The tiny model is a local path, which the cxl backend
                # takes only with the weights named
                "maru_cache_namespace": "tiny-model",
                **(extra_config or {}),
            },
        ),
        **device_kwargs,
    )
    cache_config.num_gpu_blocks = num_blocks
    kv_cache_config = KVCacheConfig(
        num_blocks=num_blocks,
        kv_cache_tensors=[],
        kv_cache_groups=kv_cache_groups
        or [
            full_attention_group(
                ["layer"],
                block_size=block_size,
                num_kv_heads=1,
                head_size=1,
                dtype=torch.float32,
            )
        ],
    )
    return Scheduler(
        vllm_config=vllm_config,
        kv_cache_config=kv_cache_config,
        structured_output_manager=StructuredOutputManager(vllm_config),
        block_size=block_size,
    )


def make_flash_attn_metadata() -> MagicMock:
    """attn_metadata that routes to the Flash attention layout branch.

    The connector dispatches on the metadata class name, so a MagicMock
    reclassed as ``FlashMetadata`` selects Flash (not MLA or Triton).
    """
    attn_metadata = MagicMock()
    attn_metadata.__class__ = type("FlashMetadata", (), {})
    return attn_metadata


# =============================================================================
# Handler mock that captures stored objects
# =============================================================================


class FailingSyncStream:
    """A CUDA stream whose ``synchronize`` reports a failed copy.

    It waits for the queued work first, so the CUDA context stays usable,
    and then raises as an asynchronous copy error would.
    """

    def __init__(self, stream: Any) -> None:
        self.stream = stream

    def __getattr__(self, name: str) -> Any:
        return getattr(self.stream, name)

    def synchronize(self) -> None:
        self.stream.synchronize()
        raise cuda_error("injected asynchronous copy failure")


def cuda_error(message: str = "an illegal memory access was encountered") -> Any:
    """A CUDA error as torch raises it from a failed copy or wait."""
    import torch

    return getattr(torch, "AcceleratorError", RuntimeError)(f"CUDA error: {message}")


def kept_by(worker: Any) -> list[Any]:
    """What a stopped ``worker`` keeps until the process exits, beyond its
    own state, flattened through lists, tuples, sets and dicts."""
    from maru_vllm.connector import _KEPT_UNTIL_EXIT

    found: list[Any] = []

    def walk(item: Any) -> None:
        if isinstance(item, list | tuple | set):
            for each in item:
                walk(each)
        elif isinstance(item, dict):
            for each in item.values():
                walk(each)
        else:
            found.append(item)

    for owner, objects in _KEPT_UNTIL_EXIT:
        if owner is worker:
            walk(objects)
    return found


def holds(worker: Any, obj: Any) -> bool:
    """Whether a stopped ``worker`` keeps ``obj`` (the object itself)."""
    return any(item is obj for item in kept_by(worker))


def capture_bytes(buf: Any) -> bytes:
    """Capture a stored slab as raw bytes."""
    return bytes(buf)


def capture_float32(buf: Any) -> torch.Tensor:
    """Capture a stored slab as a detached float32 tensor."""
    import torch

    return torch.frombuffer(bytes(buf), dtype=torch.float32).clone()


def cxl_object_keys(
    token_ids: list[int], chunk_tokens: int, namespace: str = ""
) -> list[str]:
    """Expected single-group CXL object keys for a worker holding every head;
    ``namespace`` is the key suffix of a connector's namespace
    (``namespace_suffix``)."""
    from maru_vllm.connector import _chunk_keys

    return [
        f"{key}{namespace}_c{chunk_tokens}"
        for key in _chunk_keys(token_ids, chunk_tokens)
    ]


def namespace_suffix(part: Any) -> str:
    """The key suffix naming the namespace of a scheduler or worker built by
    ``MaruKVConnector``; "" for one built without a namespace."""
    from maru_vllm.connector import _cxl_key_suffix

    return _cxl_key_suffix(part._extra_config.get("maru_cache_namespace"))


def attach_capturing_handler(
    worker: MaruWorkerConnector,
    capture: Callable[[Any], Any] = capture_bytes,
    min_alloc_bytes: int = 0,
) -> dict[str, Any]:
    """Give ``worker`` a handler mock backed by an in-memory store dict.

    ``alloc`` hands out ``SimpleNamespace(buf=memoryview(bytearray(...)))``
    handles and ``batch_store`` records ``capture(handle.buf)`` under each
    key. Returns the dict the stores land in.
    """

    store: dict[str, Any] = {}

    def _alloc(nbytes):
        return SimpleNamespace(buf=memoryview(bytearray(max(nbytes, min_alloc_bytes))))

    def _batch_store(keys, handles):
        for key, handle in zip(keys, handles, strict=True):
            store[key] = capture(handle.buf)
        return [True] * len(keys)

    worker._handler = MagicMock()
    worker._handler.alloc.side_effect = _alloc
    worker._handler.batch_store.side_effect = _batch_store
    return store


class FirstWinsServer:
    """In-memory MaruServer: the first registrant of a key wins, and a losing
    register still reports success, as MaruServer and batch_store do. TP
    ranks that wrote under one key would load each other's KV here."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def _register(self, key: str, handle) -> None:
        self.objects.setdefault(key, bytes(handle.buf))

    def handler(self) -> MagicMock:
        """A MaruHandler stand-in for one worker process."""
        from maru_handler.memory.types import MemoryInfo

        handler = MagicMock()
        handler.alloc.side_effect = lambda nbytes: SimpleNamespace(
            buf=memoryview(bytearray(max(nbytes, 1)))
        )

        def batch_store(keys, handles):
            for key, handle in zip(keys, handles, strict=True):
                self._register(key, handle)
            # A losing register still reports the key as stored.
            return [True] * len(keys)

        def batch_retrieve(keys):
            return [
                MemoryInfo(
                    view=memoryview(bytearray(self.objects[key])),
                    region_id=index,
                    page_index=0,
                )
                if key in self.objects
                else None
                for index, key in enumerate(keys)
            ]

        handler.batch_store.side_effect = batch_store
        handler.store.side_effect = self._register
        handler.batch_retrieve.side_effect = batch_retrieve
        handler.batch_exists.side_effect = lambda keys: [
            key in self.objects for key in keys
        ]
        return handler


def tp_model_config(
    total_kv_heads: int, *, use_mla: bool = False, head_size: int = 64
) -> SimpleNamespace:
    """The parts of vLLM's ModelConfig the connector reads under TP.

    ``get_num_kv_heads`` follows vLLM: ``max(1, heads // TP)`` per rank.
    """
    return SimpleNamespace(
        use_mla=use_mla,
        max_model_len=4096,
        get_total_num_kv_heads=lambda: total_kv_heads,
        get_sliding_window=lambda: None,
        get_num_kv_heads=lambda pc: max(1, total_kv_heads // pc.tensor_parallel_size),
        get_head_size=lambda: head_size,
    )


# =============================================================================
# Request metadata builders
# =============================================================================


def store_req_meta(
    *,
    token_ids: list[int],
    block_ids: list[int],
    num_scheduled_tokens: int,
    req_id: str = "r1",
    num_computed_tokens: int = 0,
) -> MaruReqMeta:
    """Store-side request metadata (``is_store=True``)."""
    from maru_vllm.connector import MaruReqMeta

    return MaruReqMeta(
        req_id=req_id,
        token_ids=token_ids,
        block_ids=block_ids,
        is_store=True,
        num_scheduled_tokens=num_scheduled_tokens,
        num_computed_tokens=num_computed_tokens,
    )


def store_metadata(**kwargs: Any) -> MaruConnectorMetadata:
    """Single-request store metadata; kwargs go to :func:`store_req_meta`."""
    from maru_vllm.connector import MaruConnectorMetadata

    return MaruConnectorMetadata(requests=[store_req_meta(**kwargs)])


def load_req_meta(
    *,
    token_ids: list[int],
    block_ids: list[int],
    num_matched_chunks: int,
    req_id: str = "r1",
    async_load: bool = True,
) -> MaruReqMeta:
    """Build metadata for a single load. Loads are async by default."""
    from maru_vllm.connector import MaruReqMeta

    return MaruReqMeta(
        req_id=req_id,
        token_ids=token_ids,
        block_ids=block_ids,
        is_store=False,
        num_matched_chunks=num_matched_chunks,
        async_load=async_load,
    )


def load_metadata(**kwargs: Any) -> MaruConnectorMetadata:
    """Single-request load metadata; kwargs go to :func:`load_req_meta`."""
    from maru_vllm.connector import MaruConnectorMetadata

    return MaruConnectorMetadata(requests=[load_req_meta(**kwargs)])


# =============================================================================
# vLLM scheduler stand-ins
# =============================================================================


def fake_cached_reqs(
    req_ids: Any = (),
    new_block_ids: Any = (),
    num_computed_tokens: Any = (),
    resumed: Any = (),
) -> SimpleNamespace:
    """Stand-in for SchedulerOutput.scheduled_cached_reqs.

    ``resumed`` names the requests resumed from preemption, as vLLM 0.33 and
    older report them. vLLM 0.34 dropped the field, so it is set only then.
    """
    cached = SimpleNamespace(
        req_ids=list(req_ids),
        new_block_ids=list(new_block_ids),
        num_computed_tokens=list(num_computed_tokens),
    )
    if resumed:
        cached.resumed_req_ids = set(resumed)
    return cached


def fake_scheduler_output(
    new_reqs: Any = (),
    cached: SimpleNamespace | None = None,
    num_scheduled_tokens: dict[str, int] | None = None,
) -> SimpleNamespace:
    """Stand-in for a vLLM SchedulerOutput with no finished/preempted ids."""
    return SimpleNamespace(
        scheduled_new_reqs=list(new_reqs),
        scheduled_cached_reqs=fake_cached_reqs() if cached is None else cached,
        num_scheduled_tokens=dict(num_scheduled_tokens or {}),
        total_num_scheduled_tokens=sum((num_scheduled_tokens or {}).values()),
        finished_req_ids=set(),
        preempted_req_ids=set(),
    )


def fake_new_request_data(
    prompt_token_ids: list[int],
    block_ids: list[int],
    req_id: str = "r1",
    num_computed_tokens: int = 0,
) -> SimpleNamespace:
    """Stand-in for a SchedulerOutput.scheduled_new_reqs entry.

    ``block_ids`` is wrapped in the single-KV-group tuple vLLM passes.
    ``num_computed_tokens`` counts tokens already covered before this step,
    including an external hit the connector loads in it.
    """
    return SimpleNamespace(
        req_id=req_id,
        prompt_token_ids=prompt_token_ids,
        block_ids=(list(block_ids),),
        num_computed_tokens=num_computed_tokens,
    )


def engine_config():
    return SimpleNamespace(
        kv_transfer_config=SimpleNamespace(kv_load_failure_policy="recompute"),
        parallel_config=SimpleNamespace(
            tensor_parallel_size=1, pipeline_parallel_size=1, data_parallel_size=1
        ),
        model_config=SimpleNamespace(
            model="weights",
            revision="commit",
            dtype="float16",
            enforce_eager=True,
            hf_config=SimpleNamespace(to_dict=lambda: {"heads": 4}),
        ),
        cache_config=SimpleNamespace(cache_dtype="auto", block_size=16),
    )


def model_vllm_config(
    tp_size: int = 1,
    total_heads: int = 8,
    *,
    block_size: int = 4,
    extra: dict | None = None,
    **parallel,
) -> SimpleNamespace:
    """The model geometry and scheduling fields a connector reads."""
    return SimpleNamespace(
        kv_transfer_config=SimpleNamespace(
            kv_connector_extra_config={} if extra is None else extra,
            kv_load_failure_policy="recompute",
        ),
        scheduler_config=SimpleNamespace(async_scheduling=False),
        cache_config=SimpleNamespace(
            block_size=block_size,
            num_gpu_blocks=None,
            cache_dtype="auto",
            mamba_cache_mode="align",
        ),
        parallel_config=SimpleNamespace(tensor_parallel_size=tp_size, **parallel),
        model_config=SimpleNamespace(
            use_mla=False,
            max_model_len=4096,
            enforce_eager=True,
            revision="commit",
            dtype="float16",
            hf_config=SimpleNamespace(to_dict=lambda: {"heads": total_heads}),
            get_total_num_kv_heads=lambda: total_heads,
            get_sliding_window=lambda: None,
            get_num_kv_heads=lambda pc: max(1, total_heads // pc.tensor_parallel_size),
            get_head_size=lambda: 2,
        ),
        speculative_config=None,
        num_lookahead_tokens=0,
    )


def _slab(i=0):
    import torch

    return torch.arange(16, dtype=torch.float32).reshape(2, 1, 8, 1) + i * 100


def _view(slab):
    return SimpleNamespace(view=bytearray(slab.numpy().tobytes()))


def _cpu_cuda(monkeypatch):
    import contextlib

    import torch

    """Let the write-behind path run its CUDA stream calls on the CPU."""
    # CPU copies end before the call returns: waiting is a no-op
    stream = SimpleNamespace(wait_stream=lambda other: None, synchronize=lambda: None)
    monkeypatch.setattr(torch.cuda, "Stream", lambda device=None, **kw: stream)
    monkeypatch.setattr(torch.cuda, "current_stream", lambda device=None: stream)
    monkeypatch.setattr(torch.cuda, "stream", lambda s: contextlib.nullcontext())
    monkeypatch.setattr(torch.cuda, "Event", _FakeCudaEvent)


class _FakeCudaEvent:
    def record(self, stream=None):
        pass

    def synchronize(self):
        pass


def node_extra(socket: str = "/unused", **kwargs):
    return {
        "maru_node": socket,
        "maru_engine_id": "one",
        "maru_cache_namespace": "model-revision-1",
        **kwargs,
    }
