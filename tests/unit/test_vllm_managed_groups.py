# SPDX-License-Identifier: Apache-2.0
"""KV cache groups as vLLM 0.35 and later build them.

vLLM 0.35 moved a group's allocation policy out of its layers' specs: a
``KVCacheGroup`` keeps one spec per layer and names the manager that allocates
its blocks. The connector reads such a group as the spec class vLLM 0.34 gave
it, which test_vllm_kv_groups.py covers with the older classes.
"""

from types import SimpleNamespace

import pytest

pytest.importorskip("torch")
pytest.importorskip("vllm")

import torch
from vllm.v1 import kv_cache_interface

if not hasattr(kv_cache_interface, "KVCacheGroup"):
    pytest.skip("needs vLLM 0.35 or later", allow_module_level=True)

from vllm.distributed.kv_transfer.kv_connector.v1.base import KVConnectorRole
from vllm.v1.core import single_type_kv_cache_manager as managers
from vllm.v1.kv_cache_interface import (
    AttentionSpec,
    KVCacheGroup,
    MambaSpec,
    MLAAttentionSpec,
)

from maru_vllm.connector import MaruKVConnector, _group_admission
from maru_vllm.kv_groups import (
    GROUP_FULL,
    GROUP_MLA,
    GROUP_SKIP,
    GROUP_SLIDING_WINDOW,
    GROUP_UNSUPPORTED,
    check_multi_group_support,
    check_one_group_support,
    describe_kv_groups,
    group_specs,
    spec_class_name,
)
from tests.unit.test_vllm_tp import fake_vllm_config
from tests.unit.vllm_connector_helpers import namespace_suffix

BLOCK = 16
ATTENTION = AttentionSpec(
    block_size=BLOCK, num_kv_heads=8, head_size=64, dtype=torch.bfloat16
)
ATTENTION_PAGE = 2 * BLOCK * 8 * 64 * 2


def _mla(row, block=BLOCK):
    return MLAAttentionSpec(
        block_size=block, num_kv_heads=1, head_size=row, dtype=torch.uint8
    )


def _mamba():
    return MambaSpec(
        block_size=BLOCK, shapes=((3, 16), (2, 4, 4)), dtypes=(torch.float32,) * 2
    )


def _group(manager, *specs, first=0, **params):
    """A group of one layer per spec, numbered from ``first``."""
    return KVCacheGroup.from_layers(
        {
            f"model.layers.{first + i}.attn": manager.layer_config(spec, **params)
            for i, spec in enumerate(specs)
        }
    )


def _config(*groups):
    return SimpleNamespace(kv_cache_groups=list(groups), num_blocks=8)


def _full(layers=2, first=0):
    return _group(managers.FullAttentionManager, *[ATTENTION] * layers, first=first)


def _window(layers=2, first=0, window=128):
    return _group(
        managers.SlidingWindowManager,
        *[ATTENTION] * layers,
        first=first,
        sliding_window=window,
    )


def _check(config):
    check_multi_group_support(
        describe_kv_groups(config),
        block_size=BLOCK,
        use_layerwise=False,
        speculative_method=None,
        sync_loads=False,
    )


def test_a_full_attention_group():
    (group,) = describe_kv_groups(_config(_full()))
    assert (group.kind, group.spec_name) == (GROUP_FULL, "FullAttentionSpec")
    assert group.layer_names == ("model.layers.0.attn", "model.layers.1.attn")
    assert (group.block_size, group.slot_bytes) == (BLOCK, ATTENTION_PAGE)
    assert group.kv_shape == (8, 64, 64)
    assert group.sliding_window is None


def test_sliding_window_and_full_attention_groups():
    """gpt-oss: the window comes from the group's manager."""
    config = _config(_window(), _full(first=2))
    groups = describe_kv_groups(config)
    assert [g.kind for g in groups] == [GROUP_SLIDING_WINDOW, GROUP_FULL]
    assert [g.spec_name for g in groups] == ["SlidingWindowSpec", "FullAttentionSpec"]
    assert [g.sliding_window for g in groups] == [128, None]
    _check(config)


def test_layers_of_different_mla_specs_are_one_mla_group():
    """DeepSeek-V4.1's compressed KV beside its indexer keys."""
    mla = _group(managers.FullAttentionManager, _mla(24), _mla(24), _mla(8))
    (group,) = describe_kv_groups(_config(mla))
    assert (group.kind, group.spec_name) == (GROUP_MLA, "UniformTypeKVCacheSpecs")
    assert set(group.member_specs) == {"MLAAttentionSpec"}
    assert group.slot_bytes == BLOCK * 24
    assert group.group_page_bytes == BLOCK * (24 + 24 + 8)


def test_pages_of_different_sizes_pack_every_group():
    """vLLM then lays each group's layers side by side in its blocks, also
    where the group's own layers are alike."""
    windows = _group(
        managers.SlidingWindowManager, _mla(24), _mla(24), sliding_window=32
    )
    config = _config(windows, _group(managers.FullAttentionManager, _mla(8), first=2))
    assert [spec_class_name(s) for s in group_specs(config)] == [
        "UniformTypeKVCacheSpecs"
    ] * 2
    groups = describe_kv_groups(config)
    assert [g.kind for g in groups] == [GROUP_MLA] * 2
    assert [g.sliding_window for g in groups] == [32, None]
    assert [g.group_page_bytes for g in groups] == [BLOCK * 48, BLOCK * 8]


def test_groups_vllm_does_not_prefix_cache_are_skipped():
    """DeepSeek-V4.1's replayed windows and its compressor's ring."""
    replayed = _group(
        managers.SlidingWindowManager,
        _mla(24),
        sliding_window=128,
        bounded_replay=True,
    )
    ring = _group(managers.CircularBufferManager, _mla(8), first=1)
    kept = _group(managers.FullAttentionManager, _mla(24), first=2)
    groups = describe_kv_groups(_config(replayed, ring, kept))
    assert [g.kind for g in groups] == [GROUP_SKIP, GROUP_SKIP, GROUP_MLA]
    assert [g.replay_tokens for g in groups] == [128, 0, 0]


def test_a_manager_that_extends_a_supported_one_is_refused():
    """It can keep something else in a block: this one leaves holes in the
    window. The message names it."""
    dflash = _group(
        managers.DFlashSlidingWindowManager, ATTENTION, first=2, sliding_window=128
    )
    config = _config(_full(), dflash)
    assert [g.kind for g in describe_kv_groups(config)] == [
        GROUP_FULL,
        GROUP_UNSUPPORTED,
    ]
    with pytest.raises(ValueError, match="DFlashSlidingWindowManager"):
        _check(config)


def test_mamba_groups_are_refused():
    mamba = _group(managers.MambaManager, _mamba(), _mamba(), first=2)
    with pytest.raises(ValueError, match="Mamba-type .* vLLM 0.35 and later"):
        _check(_config(_full(), mamba))
    with pytest.raises(ValueError, match="Mamba-type .* vLLM 0.35 and later"):
        check_one_group_support(describe_kv_groups(_config(mamba)))


@pytest.mark.parametrize("in_flight", [256, None])
def test_admission_caps_a_window_as_vllm_does(in_flight):
    window = _window()
    engine = SimpleNamespace(
        max_in_flight_tokens=in_flight,
        model_config=SimpleNamespace(max_model_len=4096),
    )
    capped, full = _group_admission(_config(window, _full(first=2)), engine)
    config = window.manager_config
    expected = in_flight and config.manager_cls.max_admission_blocks(
        config, BLOCK, in_flight, 4096
    )
    assert capped.cap == expected
    assert full.cap is None


@pytest.mark.parametrize("several", [False, True], ids=["one", "several"])
def test_the_connector_starts_in_both_roles(several):
    """vLLM 0.35 stopped here: its groups have no ``kv_cache_spec`` (#223)."""
    config = _config(_window(), _full(first=2)) if several else _config(_full())
    engine = fake_vllm_config(1, 8)
    engine.cache_config.block_size = BLOCK
    engine.cache_config.mamba_cache_mode = "align"
    scheduler = MaruKVConnector(engine, KVConnectorRole.SCHEDULER, config)._scheduler
    worker = MaruKVConnector(engine, KVConnectorRole.WORKER, config)._worker
    assert namespace_suffix(scheduler) == namespace_suffix(worker) != ""


@pytest.mark.parametrize(("window", "by_rank"), [(None, False), (128, True)])
def test_one_group_with_a_sliding_window_model_names_kv_by_rank(window, by_rank):
    """With its hybrid KV cache manager off, vLLM merges sliding-window layers
    into the full-attention group and keeps no window there. The model's own
    says that the two kinds may replicate different head counts."""
    engine = fake_vllm_config(16, 8)
    engine.model_config.get_sliding_window = lambda: window
    connector = MaruKVConnector(engine, KVConnectorRole.SCHEDULER, _config(_full()))
    ns = namespace_suffix(connector._scheduler)
    assert connector._scheduler._shard_suffixes == tuple(
        f"{ns}_tp16_r{r}" if by_rank else f"{ns}_h{r}-{r + 1}"
        for r in range(16 if by_rank else 8)
    )
