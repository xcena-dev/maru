# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Pipeline parallelism in MaruKVConnector, for a model with one KV cache group.

Under pipeline parallelism each worker holds only its stage's layers, and
the scheduler's KV cache config lists only the first stage's. Every key a
stage writes names its range of layers (``_l<start>-<end>``), its slab and
per-layer keys count its layers from its first, and the scheduler counts a
chunk as cached only once every stage stored it. These tests stand the
stages side by side on one fake Maru server, as test_vllm_tp does for TP
ranks.

CPU tensors only: the packed path takes its per-layer fallback.
"""

import contextlib
import logging
import math
from types import SimpleNamespace

import pytest

pytest.importorskip("torch", reason="torch not installed")
pytest.importorskip("vllm", reason="vllm not installed")

import torch
from vllm.distributed.kv_transfer.kv_connector.v1.base import KVConnectorRole

import maru_vllm.connector as connector_module
from maru_common.kv_shard import WHOLE_MODEL, KVShard, tp_kv_shard, with_layers
from maru_vllm.connector import (
    MaruConnectorMetadata,
    MaruHandshakeMetadata,
    MaruKVConnector,
    MaruReqMeta,
    MaruWorkerConnector,
    _chunk_keys,
    _validate_cxl_parallelism,
)
from maru_vllm.storage_format import stage_formats
from tests.unit.test_vllm_node import (  # noqa: F401
    fake,
    format_engine,
    node,
    store_format_chunk,
)
from tests.unit.test_vllm_tp import fake_vllm_config, tp_scheduler
from tests.unit.vllm_connector_helpers import (
    FirstWinsServer,
    make_flash_attn_metadata,
    make_scheduler,
    make_worker,
    namespace_suffix,
    node_extra,
)

BLOCK = 4
CHUNK = 8
NUM_BLOCKS = 4
PROMPT = 16  # two chunks, filling every slot of the four blocks
HEAD_SIZE = 2
TOTAL_LAYERS = 5
# vLLM's split of 5 layers over 2 stages: the remainder goes to the first
STAGES = [(0, 3), (3, 5)]


def names(stage: tuple[int, int]) -> list[str]:
    return [f"model.layers.{i}.self_attn" for i in range(*stage)]


def stage_kv(stage: tuple[int, int], heads: int, seed: int = 1) -> list[torch.Tensor]:
    """Paged KV of a stage's layers, in vLLM < 0.29's flash shape. Values
    depend on the model's layer index, so a layer loaded into another
    position or stage is caught."""
    shape = (NUM_BLOCKS, 2, BLOCK, heads, HEAD_SIZE)
    return [
        (
            seed * 10_000
            + layer * 1_000
            + torch.arange(math.prod(shape), dtype=torch.float32)
        )
        .reshape(shape)
        .contiguous()
        for layer in range(*stage)
    ]


def stage_worker(
    server: FirstWinsServer, shard: KVShard, stage: tuple[int, int], **extra
) -> MaruWorkerConnector:
    worker = make_worker(BLOCK, CHUNK, extra, head_size=HEAD_SIZE, kv_shard=shard)
    worker._num_layers = stage[1] - stage[0]
    worker._handler = server.handler()
    return worker


def store(worker, stage, kv) -> None:
    metadata = MaruConnectorMetadata(
        requests=[
            MaruReqMeta(
                req_id="r1",
                token_ids=list(range(PROMPT)),
                block_ids=list(range(NUM_BLOCKS)),
                is_store=True,
                num_scheduled_tokens=PROMPT,
            )
        ]
    )
    for name, layer in zip(names(stage), kv, strict=True):
        worker.save_kv_layer(name, layer, make_flash_attn_metadata(), metadata)


def load(worker, stage, heads) -> list[torch.Tensor]:
    dst = [torch.zeros_like(layer) for layer in stage_kv(stage, heads, seed=0)]
    forward = SimpleNamespace(
        no_compile_layers={
            name: SimpleNamespace(kv_cache=layer)
            for name, layer in zip(names(stage), dst, strict=True)
        },
        attn_metadata=make_flash_attn_metadata(),
    )
    metadata = MaruConnectorMetadata(
        requests=[
            MaruReqMeta(
                req_id="r1",
                token_ids=list(range(PROMPT)),
                block_ids=list(range(NUM_BLOCKS)),
                is_store=False,
                num_matched_chunks=PROMPT // CHUNK,
            )
        ]
    )
    worker.start_load_kv(forward, metadata)
    return dst


def assert_same(actual, expected) -> None:
    for layer, (got, want) in enumerate(zip(actual, expected, strict=True)):
        assert torch.equal(got, want), f"layer {layer} differs"


# =============================================================================
# Key suffixes
# =============================================================================


def test_a_stage_names_its_layers_after_its_heads():
    assert with_layers(WHOLE_MODEL, 3, 5, 5).suffix == "_l3-5"
    assert with_layers(tp_kv_shard(1, 2, 8), 16, 32, 32).suffix == "_h4-8_l16-32"
    # A worker holding every layer names no range: PP=1 keys do not change
    assert with_layers(tp_kv_shard(1, 2, 8), 0, 32, 32).suffix == "_h4-8"
    assert not with_layers(WHOLE_MODEL, 0, 5, 5).splits_layers
    for start, end in [(3, 3), (-1, 2), (4, 6)]:
        with pytest.raises(ValueError, match="not a range"):
            with_layers(WHOLE_MODEL, start, end, 5)


# =============================================================================
# Store and load across stages
# =============================================================================


@pytest.mark.parametrize("layerwise", [False, True], ids=["chunkwise", "layerwise"])
@pytest.mark.parametrize("tp_size", [1, 2])
def test_each_stage_stores_and_loads_its_own_layers(tp_size, layerwise):
    server = FirstWinsServer()
    total_heads = 4
    heads = total_heads // tp_size
    extra = {"maru_use_layerwise": True} if layerwise else {}
    workers = []
    for stage in STAGES:
        for rank in range(tp_size):
            shard = with_layers(
                tp_kv_shard(rank, tp_size, total_heads), *stage, TOTAL_LAYERS
            )
            kv = stage_kv(stage, heads, seed=rank + 1)
            worker = stage_worker(server, shard, stage, **extra)
            store(worker, stage, kv)
            workers.append((worker, shard, stage, kv))

    base = _chunk_keys(list(range(PROMPT)), CHUNK)
    if layerwise:
        expected = {
            f"{key}{shard.suffix}_c{CHUNK}_{tail}"
            for key in base
            for _, shard, stage, _ in workers
            # per-layer objects count from the stage's first layer
            for tail in [f"L{i}" for i in range(stage[1] - stage[0])] + ["DONE"]
        }
    else:
        expected = {
            f"{key}{shard.suffix}_c{CHUNK}"
            for key in base
            for _, shard, _, _ in workers
        }
    assert set(server.objects) == expected
    assert all("_l0-3" in k or "_l3-5" in k for k in server.objects)
    for worker, _, stage, kv in workers:
        assert_same(load(worker, stage, heads), kv)


def test_a_stage_refuses_layers_its_keys_do_not_name():
    worker = make_worker(
        BLOCK, CHUNK, kv_shard=with_layers(WHOLE_MODEL, 3, 5, TOTAL_LAYERS)
    )
    kv = dict(zip(names((2, 4)), stage_kv((2, 4), 4), strict=True))
    with pytest.raises(ValueError, match=r"name layers \[3, 5\) of 5"):
        worker._check_stage_layers(kv)
    worker._check_stage_layers(
        dict(zip(names((3, 5)), stage_kv((3, 5), 4), strict=True))
    )
    # A cache without a layer number would take another layer's position
    extra = {"model.mtp.attn": stage_kv((3, 4), 4)[0]}
    stage = dict(zip(names((3, 5)), stage_kv((3, 5), 4), strict=True))
    with pytest.raises(ValueError, match="without a layer number"):
        worker._check_stage_layers({**extra, **stage})


def test_a_stage_reads_layer_numbers_outside_layers_n():
    # GPT-2 names its layers transformer.h.<n>
    worker = make_worker(
        BLOCK, CHUNK, kv_shard=with_layers(WHOLE_MODEL, 3, 5, TOTAL_LAYERS)
    )
    kv = {
        f"transformer.h.{i}.attn.attn": t
        for i, t in zip((3, 4), stage_kv((3, 5), 4), strict=True)
    }
    worker._check_stage_layers(kv)
    assert worker._get_layer_index("transformer.h.4.attn.attn") == 1


def test_a_stage_digest_refuses_layers_of_different_formats():
    # A set of formats would not say which layer keeps which
    assert stage_formats([["a", "fp8"], ["b", "fp8"]], 1) == [["fp8"]]
    with pytest.raises(ValueError, match="one KV cache format"):
        stage_formats([["a", "e4m3"], ["b", "e5m2"]], 1)


# =============================================================================
# Scheduler lookup
# =============================================================================


def test_chunk_counts_only_once_every_stage_stored_it():
    tokens = list(range(2 * CHUNK))
    k0, k1 = _chunk_keys(tokens, CHUNK)
    slices = ("_l0-3", "_l3-5")
    complete = {f"{k}{s}_c{CHUNK}" for k in (k0, k1) for s in slices}
    assert tp_scheduler(complete, slices)._count_matched_chunks(tokens) == 2
    # The last stage's part of the first chunk is missing: nothing hits
    missing = complete - {f"{k0}_l3-5_c{CHUNK}"}
    assert tp_scheduler(missing, slices)._count_matched_chunks(tokens) == 0


def pp_vllm_config(tp_size=1, pp_size=2, total_heads=8, layers=TOTAL_LAYERS, **kw):
    config = fake_vllm_config(
        tp_size, total_heads, pipeline_parallel_size=pp_size, **kw
    )
    config.model_config.get_total_num_hidden_layers = lambda: layers
    return config


@pytest.mark.parametrize(
    ("tp_size", "pp_size", "partition", "slices"),
    [
        (1, 2, None, ["_l0-3", "_l3-5"]),
        (1, 3, None, ["_l0-2", "_l2-4", "_l4-5"]),
        (1, 2, "1,4", ["_l0-1", "_l1-5"]),
        (
            2,
            2,
            None,
            ["_h0-4_l0-3", "_h4-8_l0-3", "_h0-4_l3-5", "_h4-8_l3-5"],
        ),
    ],
)
def test_scheduler_checks_every_stage_and_slice(
    monkeypatch, tp_size, pp_size, partition, slices
):
    if partition is None:
        monkeypatch.delenv("VLLM_PP_LAYER_PARTITION", raising=False)
    else:
        monkeypatch.setenv("VLLM_PP_LAYER_PARTITION", partition)
    connector = MaruKVConnector(
        pp_vllm_config(tp_size, pp_size), KVConnectorRole.SCHEDULER
    )
    ns = namespace_suffix(connector._scheduler)
    assert connector._scheduler._shard_suffixes == tuple(ns + s for s in slices)


def test_layerwise_hints_name_each_stage_s_layers(monkeypatch):
    monkeypatch.delenv("VLLM_PP_LAYER_PARTITION", raising=False)
    connector = MaruKVConnector(
        pp_vllm_config(extra={"maru_use_layerwise": True}), KVConnectorRole.SCHEDULER
    )
    scheduler = connector._scheduler
    ns = namespace_suffix(scheduler)
    ct = scheduler._kv_chunk_tokens
    (key,) = _chunk_keys(list(range(ct)), ct)
    assert scheduler._hint_object_keys([key], 0, 1) == [
        f"{key}{ns}_l0-3_c{ct}_L0",
        f"{key}{ns}_l0-3_c{ct}_L1",
        f"{key}{ns}_l0-3_c{ct}_L2",
        f"{key}{ns}_l3-5_c{ct}_L0",
        f"{key}{ns}_l3-5_c{ct}_L1",
    ]


# =============================================================================
# MaruKVConnector wiring
# =============================================================================


@pytest.mark.parametrize(
    ("tp_size", "pp_rank", "suffix", "instance_id"),
    [
        (1, 0, "_l0-3", "inst1-pp0"),
        (1, 1, "_l3-5", "inst1-pp1"),
        (2, 1, "_h4-8_l3-5", "inst1-pp1-tp1"),
    ],
)
def test_worker_names_its_stage_and_scopes_its_instance_id(
    monkeypatch, tp_size, pp_rank, suffix, instance_id
):
    monkeypatch.delenv("VLLM_PP_LAYER_PARTITION", raising=False)
    monkeypatch.setattr(connector_module, "_tp_rank", lambda: 1)
    monkeypatch.setattr(connector_module, "_pp_rank", lambda: pp_rank)
    connector = MaruKVConnector(pp_vllm_config(tp_size), KVConnectorRole.WORKER)
    worker = connector._worker
    assert worker._kv_shard.suffix == suffix
    assert worker._extra_config["maru_instance_id"] == instance_id
    # Loads are async above one worker, as under TP
    assert connector_module._get_knob(worker._extra_config, "maru_async_load")


def test_pp_refuses_sync_loads():
    config = pp_vllm_config(extra={"maru_async_load": False})
    with pytest.raises(ValueError, match="maru_async_load=false at TP=1, PP=2"):
        MaruKVConnector(config, KVConnectorRole.SCHEDULER)


def test_pp_refuses_dspark_and_several_groups(monkeypatch):
    config = pp_vllm_config()
    config.speculative_config = SimpleNamespace(method="dspark")
    with pytest.raises(ValueError, match="DSpark"):
        MaruKVConnector(config, KVConnectorRole.SCHEDULER)
    with pytest.raises(ValueError, match="2 KV cache groups"):
        connector_module._check_pipeline_parallelism(
            pp_vllm_config(), [object(), object()], 2
        )
    mamba = SimpleNamespace(kind="mamba", spec_name="MambaSpec")
    with pytest.raises(ValueError, match="'mamba'"):
        connector_module._check_pipeline_parallelism(pp_vllm_config(), [mamba], 2)
    monkeypatch.setattr(connector_module, "_vllm_version_at_least", lambda v: False)
    with pytest.raises(ValueError, match="vLLM 0.32 or later"):
        MaruKVConnector(pp_vllm_config(), KVConnectorRole.SCHEDULER)


@pytest.mark.parametrize(
    "parallel",
    [{"decode_context_parallel_size": 2}, {"prefill_context_parallel_size": 2}],
)
def test_context_parallelism_stays_refused(parallel):
    (name,) = parallel
    with pytest.raises(ValueError, match=name):
        MaruKVConnector(pp_vllm_config(**parallel), KVConnectorRole.SCHEDULER)
    with pytest.raises(ValueError, match="supports tensor and pipeline parallelism"):
        _validate_cxl_parallelism(SimpleNamespace(**parallel))


# =============================================================================
# maru_node: one namespace for every stage
# =============================================================================


def test_scheduler_takes_every_stage_s_handshake(caplog):
    scheduler = make_scheduler(
        BLOCK,
        CHUNK,
        node_extra(maru_async_load=False, maru_async_store=False),
        handshake_ranks=1,
        handshake_stages=2,
    )
    connector = MaruKVConnector.__new__(MaruKVConnector)
    connector._scheduler = scheduler
    with caplog.at_level(logging.WARNING, logger="maru_vllm.connector"):
        connector.set_xfer_handshake_metadata_pp_aware(
            {(0, 0): MaruHandshakeMetadata("ns-a")}
        )
    assert "incomplete worker format" in caplog.text
    with pytest.raises(ValueError, match="workers store in different"):
        connector.set_xfer_handshake_metadata_pp_aware(
            {(0, 0): MaruHandshakeMetadata("ns-a"), (1, 0): MaruHandshakeMetadata("b")}
        )
    with pytest.raises(ValueError, match="PP stage 1, TP rank 0 runs with"):
        connector.set_xfer_handshake_metadata_pp_aware(
            {(1, 0): MaruHandshakeMetadata("ns-a", async_store=True)}
        )
    connector.set_xfer_handshake_metadata_pp_aware(
        {(0, 0): MaruHandshakeMetadata("ns-a"), (1, 0): MaruHandshakeMetadata("ns-a")}
    )
    assert scheduler._extra_config["maru_cache_namespace"] == "ns-a"


@pytest.mark.parametrize("backend", [None, "triton"], ids=["spec", "registered"])
def test_node_stages_share_one_namespace_and_hit_only_together(
    node,  # noqa: F811
    monkeypatch,
    backend,
):
    """Each stage digests only its own layers' names, and the scheduler the
    first stage's. Under PP the namespace names the formats the layers keep
    instead, so every stage and the scheduler agree on it (the registered
    layout too, which a triton backend's fp8 cache reports)."""
    monkeypatch.delenv("VLLM_PP_LAYER_PARTITION", raising=False)
    options = (
        {}
        if backend is None
        else {"cache_dtype": "fp8_e5m2", "dtype": torch.uint8, "backend": backend}
    )

    def stage_config(stage):
        config, cache, tensors = format_engine(
            node, "pp", names=tuple(names(stage)), **options
        )
        config.parallel_config.pipeline_parallel_size = 2
        config.model_config.get_total_num_hidden_layers = lambda: TOTAL_LAYERS
        config.kv_transfer_config.kv_connector_extra_config["maru_async_load"] = True
        return config, cache, tensors

    with contextlib.ExitStack() as stack:
        workers = []
        for pp_rank, stage in enumerate(STAGES):
            monkeypatch.setattr(connector_module, "_pp_rank", lambda r=pp_rank: r)
            config, cache, tensors = stage_config(stage)
            worker = MaruKVConnector(config, KVConnectorRole.WORKER, cache)
            stack.callback(worker.shutdown)
            worker.register_kv_caches(tensors)
            workers.append((worker, tensors))
        config, cache, _ = stage_config(STAGES[0])
        connector = MaruKVConnector(config, KVConnectorRole.SCHEDULER, cache)
        stack.callback(connector.shutdown)
        handshakes = {
            (pp_rank, 0): worker.get_handshake_metadata()
            for pp_rank, (worker, _) in enumerate(workers)
        }
        stored = {m.cache_namespace for m in handshakes.values()}
        assert len(stored) == 1
        assert (
            connector._scheduler._extra_config["maru_cache_namespace"] in stored
        ) is (backend is None)
        connector.set_xfer_handshake_metadata_pp_aware(handshakes)
        scheduler = connector._scheduler
        assert scheduler._extra_config["maru_cache_namespace"] in stored

        tokens = list(range(17))
        meta = store_format_chunk(workers[0][0]._worker, workers[0][1])
        assert scheduler._count_matched_chunks(tokens) == 0
        scheduler._known_keys.clear()
        scheduler._clear_pass_lookups()
        store_format_chunk(workers[1][0]._worker, workers[1][1])
        assert scheduler._count_matched_chunks(tokens) == 1
        (k0,) = workers[0][0]._worker._slice_chunk_keys(meta)
        (k1,) = workers[1][0]._worker._slice_chunk_keys(meta)
        assert k0.endswith("_l0-3") and k1.endswith("_l3-5")


def test_pp_fails_a_layerwise_overlap_load_whose_copies_it_cannot_queue():
    """As under TP: the resumed forward would issue the copies in the step
    that computes the request, after the other stages took it as loaded,
    so the load fails while the request waits for it and every stage
    recomputes it."""
    from unittest.mock import MagicMock

    from maru_common.kv_shard import tp_part_shard
    from tests.unit.vllm_connector_helpers import load_req_meta

    prompt, blocks = 2 * CHUNK, 2 * CHUNK // BLOCK
    worker = make_worker(
        BLOCK,
        CHUNK,
        {"maru_async_load": True, "maru_overlap_load_with_compute": True},
        kv_shard=with_layers(WHOLE_MODEL, 3, 5, TOTAL_LAYERS),
        state_shard=with_layers(tp_part_shard(0, 1), 3, 5, TOTAL_LAYERS),
    )
    worker._num_layers = 1
    worker._handler = MagicMock()
    worker._handler.batch_retrieve.return_value = [
        SimpleNamespace(view=memoryview(bytearray(64)), region_id=0, page_index=i)
        for i in range(prompt // CHUNK)
    ]
    worker._issue_layerwise_copies_offthread = lambda *args, **kwargs: None
    meta = load_req_meta(
        token_ids=list(range(prompt)),
        block_ids=list(range(blocks)),
        num_matched_chunks=prompt // CHUNK,
    )
    meta.layerwise_load = True

    worker._async_load_job(
        meta,
        [("model.layers.3.attn", torch.zeros(2, 16, 4, 1), 0)],
        torch.device("cpu"),
    )

    assert worker.get_finished_loading() == {"r1"}
    assert worker.take_failed_load_blocks() == set(range(blocks))
