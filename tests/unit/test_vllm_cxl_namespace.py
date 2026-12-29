"""The cxl backend's namespace: engines that compute other KV for the same
tokens store it under other keys, engines that compute the same KV share it
whatever their TP size, and the workers of an engine store under the key
suffix its scheduler looks chunks up under."""

import functools
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("torch")
pytest.importorskip("vllm")

import torch  # noqa: E402
from vllm.distributed.kv_transfer.kv_connector.v1.base import (  # noqa: E402
    KVConnectorRole,
)
from vllm.v1 import kv_cache_interface  # noqa: E402

if not hasattr(kv_cache_interface, "KVCacheGroupSpec"):
    # test_vllm_managed_groups.py covers the groups of vLLM 0.35 and later.
    pytest.skip("needs vLLM 0.34 or older", allow_module_level=True)

from vllm.v1.core.kv_cache_utils import (  # noqa: E402
    generate_scheduler_kv_cache_config,
)
from vllm.v1.kv_cache_interface import (  # noqa: E402
    FullAttentionSpec,
    KVCacheConfig,
    KVCacheGroupSpec,
    MambaSpec,
    MLAAttentionSpec,
)

import maru_vllm.connector as connector_module  # noqa: E402
from maru_vllm.connector import (  # noqa: E402
    MaruKVConnector,
    MaruReqMeta,
    _cxl_engine_config,
    _cxl_namespace,
)
from tests.unit.test_vllm_kv_groups import (  # noqa: E402
    TINY_BLOCK,
    _assert_prefix_lookup,
    _connector_config,
    _stored_prefix,
    _window_mla,
    dsv41_config,
    flash_next_config,
)
from tests.unit.test_vllm_tp import fake_vllm_config  # noqa: E402
from tests.unit.vllm_connector_helpers import (  # noqa: E402
    FirstWinsServer,
    fake_scheduler_output,
)


class _HFConfig:
    def __init__(self, **fields):
        self._fields = fields

    def to_dict(self):
        return dict(self._fields)


def _hf(**changes):
    fields = {
        "architectures": ["LlamaForCausalLM"],
        "num_hidden_layers": 2,
        "rope_theta": 500000.0,
        "_name_or_path": "/models/llama",
    }
    return _HFConfig(**{**fields, **changes})


class _ResolvedRevision(str):
    """As huggingface_hub's ResolvedRevision: the string is the revision
    asked for, and ``resolved`` the commit vLLM resolved it to."""

    def __new__(cls, resolved, initial=None):
        revision = super().__new__(cls, initial or "main")
        revision.resolved = resolved
        return revision


def _engine(tp_size=1, total_heads=8, extra=None, block_size=None, **model):
    """A VllmConfig whose model fields name an engine, as vLLM fills them."""
    config = fake_vllm_config(tp_size, total_heads, extra=extra)
    config.model_config.model = model.pop("model", "org/llama")
    config.model_config.revision = model.pop("revision", _ResolvedRevision("a" * 40))
    config.model_config.dtype = model.pop("dtype", "torch.bfloat16")
    config.model_config.hf_config = model.pop("hf_config", _hf())
    config.model_config.hf_overrides = model.pop("hf_overrides", {})
    config.model_config.hf_config_path = model.pop("hf_config_path", None)
    config.model_config.quantization = model.pop("quantization", None)
    config.model_config.quantization_config = None
    config.cache_config.cache_dtype = model.pop("cache_dtype", "auto")
    config.cache_config.kv_cache_dtype_skip_layers = model.pop(
        "kv_cache_dtype_skip_layers", []
    )
    config.load_config = SimpleNamespace(load_format=model.pop("load_format", "auto"))
    config.speculative_config = model.pop("speculative", None)
    if block_size is not None:
        config.cache_config.block_size = block_size
    assert not model, model
    return config


def _namespace(config, kv_cache_config=None):
    return _cxl_namespace(
        config.kv_transfer_config.kv_connector_extra_config, config, kv_cache_config
    )


def _draft(model="org/eagle-head", revision=None, quantization=None, method="eagle3"):
    """A speculative config whose draft model vLLM loads, as vLLM fills it."""
    return SimpleNamespace(
        method=method,
        quantization=None,
        draft_model_config=SimpleNamespace(
            model=model,
            revision=revision or _ResolvedRevision("e" * 40),
            quantization=quantization,
        ),
    )


@pytest.mark.parametrize(
    "change",
    [
        {"model": "org/llama-finetune"},
        {"revision": _ResolvedRevision("b" * 40)},
        {"dtype": "torch.float16"},
        {"cache_dtype": "fp8_e4m3"},
        {"quantization": "fp8"},
        {"hf_overrides": {"rope_theta": 1000000.0}},
        {"hf_config_path": "org/llama-long"},
        {"kv_cache_dtype_skip_layers": ["model.layers.0.self_attn.attn"]},
        {"load_format": "dummy"},
        {"speculative": _draft()},
    ],
    ids=[
        "weights",
        "commit",
        "dtype",
        "kv-dtype",
        "quantization",
        "config-overrides",
        "config-path",
        "kv-dtype-skip-layers",
        "dummy-weights",
        "draft-model",
    ],
)
def test_engines_that_compute_other_kv_get_other_namespaces(change):
    assert _namespace(_engine(**change)) != _namespace(_engine())


def test_platform_fp8_encodings_get_distinct_cxl_namespaces(monkeypatch):
    from vllm.platforms import current_platform

    config = _engine(cache_dtype="fp8")
    monkeypatch.setattr(current_platform, "fp8_dtype", lambda: torch.float8_e4m3fn)
    namespace = _namespace(config)
    monkeypatch.setattr(current_platform, "fp8_dtype", lambda: torch.float8_e4m3fnuz)
    assert _namespace(config) != namespace


def test_a_hub_revision_is_named_by_the_commit_it_resolved_to():
    """vLLM resolves --revision (main by default) to a commit, but the
    revision's string stays "main": once the hub moves main to other weights,
    an engine that loads them must not find the earlier ones' KV."""
    before, after = _ResolvedRevision("a" * 40), _ResolvedRevision("b" * 40)
    assert str(before) == str(after) == "main"
    assert _namespace(_engine(revision=before)) != _namespace(_engine(revision=after))


def test_maru_cache_namespace_names_the_weights_wherever_they_are_kept():
    named = {"maru_cache_namespace": "llama-3.1-8b@abc123"}
    assert _namespace(_engine(model="/a/llama", extra=named)) == _namespace(
        _engine(model="/b/llama", extra=named)
    )


def _set_rope_theta(config, theta):
    config.rope_theta = theta
    return config


@pytest.mark.parametrize(
    "change, refusal",
    [
        (
            lambda path: {"model": path, "revision": None},
            "weights loaded from a local path",
        ),
        (
            lambda path: {
                "hf_overrides": functools.partial(_set_rope_theta, theta=1e6)
            },
            "callable hf_overrides",
        ),
        (
            lambda path: {"hf_config_path": path},
            "model config loaded from a local path",
        ),
        (
            lambda path: {"speculative": _draft(model=path)},
            "draft model loaded from a local path",
        ),
    ],
    ids=["weights", "callable-hf-overrides", "config-path", "draft-model"],
)
def test_inputs_no_setting_names_need_maru_cache_namespace(tmp_path, change, refusal):
    """Other files can be written to a local path under the same settings, and
    a function is named only by its name, so partials of one function that
    change the config differently would share KV: only the deployer can name
    these inputs."""
    config = _engine(**change(str(tmp_path)))
    with pytest.raises(ValueError, match=refusal):
        _cxl_engine_config({}, config)
    named = {"maru_cache_namespace": "llama@v2"}
    assert _cxl_engine_config(named, config)["maru_cache_namespace"]


def test_a_hugging_face_cache_snapshot_is_named_as_its_hub_model(tmp_path):
    """Under HF_HUB_OFFLINE=1 vLLM serves the snapshot it loads from the
    cache in place of the hub name. A snapshot holds the files of one commit,
    so it needs no maru_cache_namespace and shares KV with engines that load
    the commit online or from another cache."""
    commit = "c" * 40
    online = _namespace(_engine(model="org/llama", revision=_ResolvedRevision(commit)))
    for cache in ("hf", "other-hf"):
        snapshot = tmp_path / cache / "hub/models--org--llama/snapshots" / commit
        snapshot.mkdir(parents=True)
        offline = _cxl_engine_config({}, _engine(model=str(snapshot), revision=None))
        assert offline["maru_cache_namespace"] == online
    another_commit = tmp_path / "models--org--llama/snapshots" / ("d" * 40)
    another_commit.mkdir(parents=True)
    assert _namespace(_engine(model=str(another_commit), revision=None)) != online


@pytest.mark.parametrize("revision", [None, "main"], ids=["none", "unresolved"])
def test_hub_weights_of_an_unknown_commit_are_warned_about(monkeypatch, revision):
    """vLLM before revision resolution, or one that could not resolve it."""
    said = []
    monkeypatch.setattr(
        connector_module.logger, "warning", lambda msg, *a: said.append(msg % a)
    )
    _cxl_engine_config({}, _engine())
    _cxl_engine_config({}, _engine(revision="a" * 40))
    assert not said
    _cxl_engine_config({}, _engine(revision=revision))
    assert len(said) == 1 and "org/llama" in said[0]
    _cxl_engine_config(
        {"maru_cache_namespace": "llama@abc"}, _engine(revision=revision)
    )
    assert len(said) == 1


@pytest.mark.parametrize("dtype", ["fp8", "fp8_e4m3", "fp8_e5m2"])
def test_cxl_requires_fixed_fp8_kv_scales(dtype):
    """Each engine calculates its own runtime scales, so KV one engine stored
    would load with another's (calculate_kv_scales, up to vLLM 0.27)."""
    config = _engine(cache_dtype=dtype)
    config.cache_config.calculate_kv_scales = False
    assert _cxl_engine_config({}, config)["maru_cache_namespace"]
    config.cache_config.calculate_kv_scales = True
    with pytest.raises(ValueError, match="calculate_kv_scales"):
        _cxl_engine_config({}, config)
    config.cache_config.cache_dtype = "auto"
    assert _cxl_engine_config({}, config)["maru_cache_namespace"]


@pytest.mark.parametrize(
    "backend,setting,model_layer,refused",
    [
        ("TRITON_ATTN", "fp8_e5m2", False, True),
        ("TRITON_ATTN", "fp8_e5m2", True, False),
        ("TRITON_ATTN", "fp8_e4m3", False, False),
        ("FLASHINFER", "fp8_e5m2", False, False),
        ("FLASH_ATTN", "fp8", False, False),
    ],
)
def test_cxl_registers_only_matching_fp8_layers(
    monkeypatch, backend, setting, model_layer, refused
):
    from vllm.model_executor.layers.attention import Attention
    from vllm.platforms import current_platform
    from vllm.v1.attention.backends.registry import AttentionBackendEnum

    monkeypatch.setattr(current_platform, "fp8_dtype", lambda: torch.float8_e4m3fn)
    monkeypatch.setattr(
        connector_module, "_create_maru_handler", lambda _: FirstWinsServer().handler()
    )
    config = _engine(cache_dtype=setting, total_heads=1, block_size=16)
    layers = {}
    for i, kind in enumerate(("FLASHINFER", backend)):
        get_backend = AttentionBackendEnum[kind].get_class
        if model_layer and i == 1:
            layer = SimpleNamespace(get_attn_backend=get_backend)
        else:
            layer = Mock(spec=Attention, attn_backend=get_backend())
        layer.impl = SimpleNamespace(
            kv_cache_dtype=setting, fp8_dtype=torch.float8_e4m3fn
        )
        layers[f"model.layers.{i}"] = layer
    config.compilation_config = SimpleNamespace(static_forward_context=layers)
    caches = {name: torch.empty(4, 2, 16, 1, 2, dtype=torch.uint8) for name in layers}
    worker = MaruKVConnector(config, KVConnectorRole.WORKER)
    try:
        with (
            pytest.raises(ValueError, match="fp8_e4m3 or another attention backend")
            if refused
            else nullcontext()
        ):
            worker.register_kv_caches(caches)
    finally:
        worker.shutdown()


def _one_group(spec):
    """A KV cache config of one group, as vLLM hands it to every process."""
    return KVCacheConfig(
        num_blocks=64,
        kv_cache_tensors=[],
        kv_cache_groups=[KVCacheGroupSpec(["model.layers.0.self_attn.attn"], spec)],
    )


def _attention(dtype):
    return _one_group(
        FullAttentionSpec(block_size=16, num_kv_heads=8, head_size=64, dtype=dtype)
    )


def _packed_mla(cache_dtype_str):
    return _one_group(
        MLAAttentionSpec(
            block_size=64,
            num_kv_heads=1,
            head_size=656,
            dtype=torch.uint8,
            cache_dtype_str=cache_dtype_str,
        )
    )


def _mla(cache_dtype_str):
    return _one_group(
        MLAAttentionSpec(
            block_size=16,
            num_kv_heads=1,
            head_size=576,
            dtype=torch.uint8,
            cache_dtype_str=cache_dtype_str,
        )
    )


def _gdn_state(*dtypes):
    return _one_group(
        MambaSpec(block_size=16, shapes=((3, 16), (2, 4, 4)), dtypes=dtypes)
    )


@pytest.mark.parametrize(
    ("one", "other", "shared"),
    [
        (("fp8", _attention(torch.uint8)), ("fp8_e4m3", _attention(torch.uint8)), True),
        (
            ("fp8_e4m3", _attention(torch.uint8)),
            ("fp8_e5m2", _attention(torch.uint8)),
            False,
        ),
        (("auto", _attention(torch.bfloat16)), ("fp8", _attention(torch.uint8)), False),
        (("fp8", _mla("fp8")), ("fp8_e4m3", _mla("fp8_e4m3")), True),
        (("fp8_e4m3", _mla("fp8_e4m3")), ("fp8_e5m2", _mla("fp8_e5m2")), False),
        (
            ("auto", _packed_mla("fp8_ds_mla")),
            ("auto", _packed_mla("nvfp4_ds_mla")),
            False,
        ),
        (
            ("auto", _gdn_state(torch.bfloat16, torch.float32)),
            ("auto", _gdn_state(torch.float16, torch.float32)),
            False,
        ),
        (
            ("auto", flash_next_config(side="scheduler")),
            ("fp8", flash_next_config(side="scheduler")),
            False,
        ),
    ],
    ids=[
        "fp8-spellings",
        "e4m3-e5m2",
        "bf16-fp8",
        "mla-fp8-spellings",
        "mla-e4m3-e5m2",
        "fp8-nvfp4-packed",
        "state-dtype",
        "hidden-attention-dtype",
    ],
)
def test_the_kv_cache_format_comes_from_the_setting_and_the_specs(one, other, shared):
    """The KV cache dtype setting and the specs vLLM hands the scheduler each
    tell apart formats the other does not: plain attention keeps e4m3 and
    e5m2 alike as uint8, and the scheduler sees only the first spec of a
    group, which for Qwen3.8-Flash-Next is its bf16 indexer keys whatever the
    attention layers keep. The specs name a packed format a model picks as it
    loads and a state's dtypes. vLLM reads fp8 as fp8_e4m3."""
    names = [_namespace(_engine(cache_dtype=dtype), kv) for dtype, kv in (one, other)]
    assert (names[0] == names[1]) is shared


def _scheduler_view(worker_kv):
    """The KV cache config vLLM hands the scheduler, made from the first
    worker's as vLLM makes it."""
    return generate_scheduler_kv_cache_config(
        [
            KVCacheConfig(
                num_blocks=worker_kv.num_blocks,
                kv_cache_tensors=[],
                kv_cache_groups=list(worker_kv.kv_cache_groups),
            )
        ]
    )


def test_workers_store_under_the_key_suffix_their_scheduler_sends():
    """vLLM starts a worker's connector once the model has loaded, and
    DeepSeek-V4.1 writes its packed fp8_ds_mla into the KV cache dtype setting
    as it loads, in each worker's process alone: where the workers run apart
    the scheduler keeps auto, and names another namespace than they would.
    The workers store under the key suffix the scheduler sends with each
    step's metadata, so it finds what they store."""
    window = _window_mla(4, bounded_replay=False)

    def engine(role, cache_dtype):
        config = _connector_config(16)
        config.cache_config.cache_dtype = cache_dtype
        side = "scheduler" if role == KVConnectorRole.SCHEDULER else "worker"
        return MaruKVConnector(config, role, dsv41_config(side=side, window=window))

    scheduler = engine(KVConnectorRole.SCHEDULER, "auto")
    worker = engine(KVConnectorRole.WORKER, "fp8_ds_mla")
    tokens, stored = _stored_prefix(worker._worker)
    _assert_prefix_lookup(scheduler._scheduler, tokens, stored, 0)
    worker.bind_connector_metadata(
        scheduler.build_connector_meta(fake_scheduler_output())
    )
    tokens, stored = _stored_prefix(worker._worker)
    _assert_prefix_lookup(scheduler._scheduler, tokens, stored, 2)


def test_load_formats_that_load_the_checkpoint_keep_the_namespace():
    """vLLM fills dummy weights at random, so they get a namespace of their
    own (the dummy-weights case above); other load formats load the same
    weights."""
    assert _namespace(_engine(load_format="safetensors")) == _namespace(_engine())


@pytest.mark.parametrize(
    "change",
    [
        {"model": "org/other-eagle-head"},
        {"revision": _ResolvedRevision("f" * 40)},
        {"quantization": "fp8"},
        {"method": "dspark"},
    ],
    ids=["weights", "commit", "quantization", "method"],
)
def test_engines_with_other_draft_models_get_other_namespaces(change):
    """A speculative method's draft layers store their KV with the target's."""
    base = _namespace(_engine(speculative=_draft()))
    assert _namespace(_engine(speculative=_draft(**change))) != base


def test_a_draft_that_is_the_target_model_is_named_once(tmp_path):
    """A draft that is the target model (MTP) is named with the weights."""
    config = _engine(model=str(tmp_path), speculative=_draft(model=str(tmp_path)))
    with pytest.raises(ValueError) as refused:
        _cxl_engine_config({}, config)
    assert str(refused.value).count(str(tmp_path)) == 1


def test_tp_size_block_size_and_chunk_length_stay_out_of_the_namespace():
    """Objects lay KV out token by token and keys name the chunk length, so
    these do not change the KV an object holds."""
    base = _namespace(_engine())
    assert _namespace(_engine(tp_size=2)) == base
    assert _namespace(_engine(block_size=32)) == base
    assert _namespace(_engine(extra={"maru_kv_chunk_tokens": 512})) == base


def _keys_and_lookup(writer, reader, tokens, bind=False):
    """The keys ``writer``'s worker stores for ``tokens``, and how many chunks
    ``reader``'s scheduler then finds. With ``bind`` the worker first takes
    the reader scheduler's metadata for a step, as its own engine's."""
    server = FirstWinsServer()
    scheduler = MaruKVConnector(reader, KVConnectorRole.SCHEDULER)
    worker = MaruKVConnector(writer, KVConnectorRole.WORKER)
    if bind:
        worker.bind_connector_metadata(
            scheduler.build_connector_meta(fake_scheduler_output())
        )
    keys = worker._worker._slice_chunk_keys(
        MaruReqMeta("r", tokens, [0, 1], is_store=True)
    )
    for key in keys:
        server.objects[key] = b"kv"
    scheduler._scheduler._handler = server.handler()
    return keys, scheduler._scheduler._count_matched_chunks(tokens)


def test_an_engine_of_another_dtype_misses_what_the_first_stored():
    """xcena-dev/maru KV board #135: one MaruServer, two engines, same tokens."""
    chunk = {"maru_kv_chunk_tokens": 16}
    tokens = list(range(40))
    keys, hits = _keys_and_lookup(_engine(extra=chunk), _engine(extra=chunk), tokens)
    assert hits == 2
    assert all("_m" in key and key.index("_m") < key.index("_c") for key in keys)
    _, hits = _keys_and_lookup(
        _engine(extra=chunk), _engine(extra=chunk, dtype="torch.float16"), tokens
    )
    assert hits == 0


def test_a_config_the_model_changes_where_it_loads_keeps_the_namespace():
    """vLLM's Transformers backend writes the dtype it runs into hf_config,
    and MiniMax-M2 its max_model_len, in the worker's process alone. Under TP,
    DP or the mp and ray executors the scheduler runs in another process and
    still finds what the worker stored, with no handshake."""
    chunk = {"maru_kv_chunk_tokens": 16}
    loaded = _engine(extra=chunk, hf_config=_hf(dtype="float16", max_model_len=4096))
    _, hits = _keys_and_lookup(loaded, _engine(extra=chunk), list(range(40)))
    assert hits == 2


def test_a_kv_cache_dtype_the_model_sets_where_it_loads_keeps_its_engine_keys():
    """vLLM sets fp8 for auto where a worker loads a checkpoint that names an
    fp8 KV cache scheme (llm-compressor). The worker stores under its
    scheduler's key suffix, and the scheduler finds what it stored."""
    chunk = {"maru_kv_chunk_tokens": 16}
    loaded, given = _engine(extra=chunk, cache_dtype="fp8"), _engine(extra=chunk)
    tokens = list(range(40))
    assert _keys_and_lookup(loaded, given, tokens)[1] == 0
    assert _keys_and_lookup(loaded, given, tokens, bind=True)[1] == 2


@pytest.mark.parametrize("tp_size", [1, 2])
def test_a_cxl_worker_sends_no_handshake(monkeypatch, tp_size):
    """vLLM's MultiConnector hands every sub-connector the first handshake
    metadata any of them returns, and NixlConnector refuses any but its own:
    a cxl engine returns none, so it runs next to Nixl in either order."""
    monkeypatch.setattr(connector_module, "_tp_rank", lambda: 0)
    config = _engine(tp_size=tp_size)
    assert (
        MaruKVConnector(config, KVConnectorRole.WORKER).get_handshake_metadata() is None
    )
    scheduler = MaruKVConnector(config, KVConnectorRole.SCHEDULER)
    namespace = scheduler._scheduler._extra_config["maru_cache_namespace"]
    scheduler.set_xfer_handshake_metadata({0: object()})
    assert scheduler._scheduler._extra_config["maru_cache_namespace"] == namespace


def test_several_kv_cache_groups_get_the_same_namespace_in_both_processes(
    monkeypatch,
):
    """vLLM describes a group to the scheduler by its first spec alone. The
    node namespace names the groups and needs the workers' at TP=1 too; the
    cxl one names each group by its first spec, as the scheduler sees it, so
    a worker computes the scheduler's from the same settings."""
    monkeypatch.setattr(connector_module, "_tp_rank", lambda: 0)
    config = _engine(block_size=TINY_BLOCK)
    worker = MaruKVConnector(
        _engine(block_size=TINY_BLOCK),
        KVConnectorRole.WORKER,
        flash_next_config(side="worker"),
    )
    scheduler = MaruKVConnector(
        config, KVConnectorRole.SCHEDULER, flash_next_config(side="scheduler")
    )
    assert len(worker._kv_groups) > 1
    assert worker.get_handshake_metadata() is None
    assert (
        scheduler._scheduler._extra_config["maru_cache_namespace"]
        == worker._worker._extra_config["maru_cache_namespace"]
        == _namespace(config, _scheduler_view(flash_next_config(side="worker")))
    )
