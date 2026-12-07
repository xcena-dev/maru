"""The cxl backend's namespace: engines that compute other KV for the same
tokens store it under other keys, engines that compute the same KV share it
whatever their TP size, and every process of an engine computes the same
namespace from settings it has before the model loads."""

import pytest

pytest.importorskip("torch")
pytest.importorskip("vllm")

from vllm.distributed.kv_transfer.kv_connector.v1.base import (  # noqa: E402
    KVConnectorRole,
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
    flash_next_config,
)
from tests.unit.test_vllm_tp import fake_vllm_config  # noqa: E402
from tests.unit.vllm_connector_helpers import FirstWinsServer  # noqa: E402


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
    if block_size is not None:
        config.cache_config.block_size = block_size
    assert not model, model
    return config


def _namespace(config):
    return _cxl_namespace(config.kv_transfer_config.kv_connector_extra_config, config)


@pytest.mark.parametrize(
    "change",
    [
        {"model": "org/llama-finetune"},
        {"revision": _ResolvedRevision("b" * 40)},
        {"dtype": "torch.float16"},
        {"cache_dtype": "fp8_e4m3"},
        {"quantization": "fp8"},
        {"hf_overrides": {"rope_theta": 1000000.0}},
        {"hf_config_path": "/configs/llama-long"},
    ],
    ids=[
        "weights",
        "commit",
        "dtype",
        "kv-dtype",
        "quantization",
        "config-overrides",
        "config-path",
    ],
)
def test_engines_that_compute_other_kv_get_other_namespaces(change):
    assert _namespace(_engine(**change)) != _namespace(_engine())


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


def test_weights_from_a_local_path_need_maru_cache_namespace(tmp_path):
    """Other weights can be written to the same path under the same config;
    only the deployer can name them."""
    config = _engine(model=str(tmp_path), revision=None)
    with pytest.raises(ValueError, match="maru_cache_namespace"):
        _cxl_engine_config({}, config)
    named = {"maru_cache_namespace": "llama-step-2000"}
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


def test_tp_size_block_size_and_chunk_length_stay_out_of_the_namespace():
    """Objects lay KV out token by token and keys name the chunk length, so
    these do not change the KV an object holds."""
    base = _namespace(_engine())
    assert _namespace(_engine(tp_size=2)) == base
    assert _namespace(_engine(block_size=32)) == base
    assert _namespace(_engine(extra={"maru_kv_chunk_tokens": 512})) == base


def _keys_and_lookup(writer, reader, tokens):
    """The keys ``writer``'s worker stores for ``tokens``, and how many chunks
    ``reader``'s scheduler then finds."""
    server = FirstWinsServer()
    worker = MaruKVConnector(writer, KVConnectorRole.WORKER)._worker
    keys = worker._slice_chunk_keys(MaruReqMeta("r", tokens, [0, 1], is_store=True))
    for key in keys:
        server.objects[key] = b"kv"
    scheduler = MaruKVConnector(reader, KVConnectorRole.SCHEDULER)._scheduler
    scheduler._handler = server.handler()
    return keys, scheduler._count_matched_chunks(tokens)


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
    """vLLM describes a group to the scheduler by its first layer alone. The
    node namespace names the groups and needs the workers' at TP=1 too; the
    cxl one names none, so the scheduler computes the workers'."""
    monkeypatch.setattr(connector_module, "_tp_rank", lambda: 0)
    config = _engine(block_size=TINY_BLOCK)
    worker = MaruKVConnector(
        config, KVConnectorRole.WORKER, flash_next_config(side="worker")
    )
    scheduler = MaruKVConnector(
        config, KVConnectorRole.SCHEDULER, flash_next_config(side="scheduler")
    )
    assert len(worker._kv_groups) > 1
    assert worker.get_handshake_metadata() is None
    assert (
        scheduler._scheduler._extra_config["maru_cache_namespace"]
        == worker._worker._extra_config["maru_cache_namespace"]
        == _namespace(config)
    )
