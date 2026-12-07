"""The cxl backend's namespace: engines that compute other KV for the same
tokens store it under other keys, and engines that compute the same KV share
it whatever their TP size."""

from types import SimpleNamespace

import pytest

pytest.importorskip("torch")
pytest.importorskip("vllm")

from vllm.distributed.kv_transfer.kv_connector.v1.base import (  # noqa: E402
    KVConnectorRole,
)

import maru_vllm.connector as connector_module  # noqa: E402
from maru_vllm.connector import (  # noqa: E402
    MaruHandshakeMetadata,
    MaruKVConnector,
    MaruReqMeta,
    _cxl_key_suffix,
    _cxl_namespace,
    _namespace_digest,
)
from tests.unit.test_vllm_kv_groups import (  # noqa: E402
    TINY_BLOCK,
    flash_next_config,
)
from tests.unit.test_vllm_tp import fake_vllm_config  # noqa: E402
from tests.unit.vllm_connector_helpers import (  # noqa: E402
    FirstWinsServer,
    namespace_suffix,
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


def _engine(tp_size=1, total_heads=8, extra=None, block_size=None, **model):
    """A VllmConfig whose model fields name an engine, as vLLM fills them."""
    config = fake_vllm_config(tp_size, total_heads, extra=extra)
    config.model_config.model = model.pop("model", "org/llama")
    config.model_config.revision = model.pop("revision", "abc123")
    config.model_config.dtype = model.pop("dtype", "torch.bfloat16")
    config.model_config.hf_config = model.pop("hf_config", _hf())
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
        {"revision": "def456"},
        {"dtype": "torch.float16"},
        {"cache_dtype": "fp8_e4m3"},
        {"quantization": "fp8"},
        {"hf_config": _hf(rope_theta=1000000.0)},
    ],
    ids=["weights", "revision", "dtype", "kv-dtype", "quantization", "config"],
)
def test_engines_that_compute_other_kv_get_other_namespaces(change):
    assert _namespace(_engine(**change)) != _namespace(_engine())


def test_where_the_weights_are_kept_does_not_split_the_namespace():
    """hf_config's local path is left out, and maru_cache_namespace names the
    weights for engines that load them from different paths."""
    assert _namespace(_engine(hf_config=_hf(_name_or_path="/other"))) == _namespace(
        _engine()
    )
    named = {"maru_cache_namespace": "llama-3.1-8b@abc123"}
    assert _namespace(_engine(model="/a/llama", extra=named)) == _namespace(
        _engine(model="/b/llama", extra=named)
    )
    assert _namespace(_engine(model="/a/llama")) != _namespace(
        _engine(model="/b/llama")
    )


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
    assert all(namespace_suffix_in(key) for key in keys)
    _, hits = _keys_and_lookup(
        _engine(extra=chunk), _engine(extra=chunk, dtype="torch.float16"), tokens
    )
    assert hits == 0


def namespace_suffix_in(key):
    return "_m" in key and key.index("_m") < key.index("_c")


def test_tp_sizes_share_the_kv_heads_they_both_hold():
    """Two KV heads: TP=2 holds one per rank and TP=4 replicates them, so
    both look up the same slices."""
    tp2 = MaruKVConnector(_engine(tp_size=2, total_heads=2), KVConnectorRole.SCHEDULER)
    tp4 = MaruKVConnector(_engine(tp_size=4, total_heads=2), KVConnectorRole.SCHEDULER)
    assert tp2._scheduler._shard_suffixes == tp4._scheduler._shard_suffixes
    assert namespace_suffix(tp2._scheduler).startswith("_m")


def test_the_scheduler_takes_the_workers_namespace_above_tp1():
    """A model can change its hf_config where the workers load it, and under
    TP the scheduler loads none: it looks keys up in the workers' namespace."""
    connector = MaruKVConnector(_engine(tp_size=2), KVConnectorRole.SCHEDULER)
    scheduler = connector._scheduler
    scheduler._known_keys.add("kv_old")
    theirs = "f" * 64
    connector.set_xfer_handshake_metadata(
        {0: MaruHandshakeMetadata(theirs), 1: MaruHandshakeMetadata(theirs)}
    )
    new = _cxl_key_suffix(theirs)
    assert scheduler._shard_suffixes == (new + "_h0-4", new + "_h4-8")
    assert scheduler._state_suffixes == (new + "_tp2_r0", new + "_tp2_r1")
    assert scheduler._extra_config["maru_cache_namespace"] == theirs
    assert not scheduler._known_keys


def test_tp_ranks_in_different_namespaces_are_refused():
    connector = MaruKVConnector(_engine(tp_size=2), KVConnectorRole.SCHEDULER)
    with pytest.raises(ValueError, match="different cache namespaces"):
        connector.set_xfer_handshake_metadata(
            {0: MaruHandshakeMetadata("a" * 64), 1: MaruHandshakeMetadata("b" * 64)}
        )


@pytest.mark.parametrize("tp_size", [1, 2])
def test_a_worker_sends_its_namespace_only_above_tp1(monkeypatch, tp_size):
    monkeypatch.setattr(connector_module, "_tp_rank", lambda: 0)
    config = _engine(tp_size=tp_size)
    connector = MaruKVConnector(config, KVConnectorRole.WORKER)
    sent = connector.get_handshake_metadata()
    if tp_size == 1:
        assert sent is None
    else:
        assert sent.cache_namespace == _namespace(config)


def test_several_kv_cache_groups_need_no_handshake_at_tp1(monkeypatch):
    """vLLM describes a group to the scheduler by its first layer alone. The
    node namespace names the groups and needs the workers' at TP=1 too; the
    cxl one names none, so the scheduler already computes the workers'."""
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


def test_the_node_namespace_is_unchanged():
    """The cxl namespace shares the model identity with the node's; this
    keeps every node namespace, and so every node cache, as it was."""
    config = SimpleNamespace(
        model_config=SimpleNamespace(
            model="org/model",
            revision="abc123",
            dtype="torch.bfloat16",
            hf_config=_HFConfig(
                architectures=["LlamaForCausalLM"],
                num_hidden_layers=2,
                _name_or_path="/local/path",
                rope_theta=500000.0,
            ),
            quantization=None,
            quantization_config=None,
        ),
        cache_config=SimpleNamespace(cache_dtype="auto", block_size=16),
        parallel_config=SimpleNamespace(tensor_parallel_size=1),
    )
    extra = {"maru_cache_namespace": "weights-v1", "maru_kv_chunk_tokens": 256}
    # The digest of main (fb42edf) for this config
    assert _namespace_digest(extra, config, [], "maru_node") == (
        "b145709c4c6c17eed4ac472c7c042e0e9ef63a738ecb587b4fa2e90520391572"
    )
