# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Unit tests for maru_vllm.connector utilities.

Tests pure functions and layout helpers without requiring CXL hardware,
a running MaruServer. Most tests use CPU tensors; CUDA tests run when a GPU
is available.
"""

import contextlib
import gc
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

pytest.importorskip("torch", reason="torch not installed")

import torch

from maru_vllm.connector import (
    _RENAMED_KNOBS,
    MaruConnectorMetadata,
    _align_down,
    _chunk_keys,
    _get_knob,
    _parse_size,
    _step_chunks,
    _UnconfirmedCopyError,
)
from tests.unit.vllm_connector_helpers import (
    FailingSyncStream,
    FirstWinsServer,
    attach_capturing_handler,
    capture_float32,
    cuda_error,
    cxl_object_keys,
    fake_cached_reqs,
    fake_new_request_data,
    fake_scheduler_output,
    holds,
    load_metadata,
    load_req_meta,
    make_bare_worker,
    make_flash_attn_metadata,
    make_scheduler,
    make_vllm_scheduler,
    make_worker,
    store_metadata,
    store_req_meta,
)

# =============================================================================
# _parse_size
# =============================================================================


class TestRenamedKnobs:
    """The current knob names, and the deprecated ones they replaced."""

    def test_current_name_is_read(self):
        assert _get_knob({"maru_async_load": True}, "maru_async_load") is True

    def test_deprecated_name_is_still_accepted(self):
        for current, legacy in _RENAMED_KNOBS.items():
            assert _get_knob({legacy: True}, current) is True

    def test_current_name_wins_over_deprecated(self):
        config = {"maru_async_load": False, "maru_enable_deferred_loading": True}
        assert _get_knob(config, "maru_async_load") is False

    def test_deprecated_name_warns(self, caplog):
        with caplog.at_level("WARNING"):
            _get_knob({"maru_enable_write_behind": True}, "maru_async_store")
        assert "maru_enable_write_behind is deprecated" in caplog.text
        assert "maru_async_store" in caplog.text

    def test_current_name_does_not_warn(self, caplog):
        with caplog.at_level("WARNING"):
            _get_knob({"maru_async_store": True}, "maru_async_store")
        assert "deprecated" not in caplog.text

    def test_default_when_neither_name_present(self):
        assert _get_knob({}, "maru_async_load") is False
        assert _get_knob({}, "maru_async_load", default=True) is True

    @pytest.mark.parametrize(
        "config",
        [
            {"maru_async_load": True, "maru_async_store": True},
            {"maru_enable_deferred_loading": True, "maru_enable_write_behind": True},
        ],
        ids=["current-names", "deprecated-names"],
    )
    def test_scheduler_wiring_matches_under_either_name(self, config):
        scheduler = make_scheduler(block_size=4, kv_chunk_tokens=4, extra_config=config)
        assert scheduler._async_loading is True
        assert scheduler._write_behind is True

    @pytest.mark.parametrize(
        "config",
        [
            {"maru_async_load": True, "maru_overlap_load_with_compute": True},
            {
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        ],
        ids=["current-names", "deprecated-names"],
    )
    def test_layerwise_overlap_enables_under_either_name(self, config):
        for connector in (
            make_scheduler(block_size=4, kv_chunk_tokens=4, extra_config=config),
            make_worker(block_size=4, kv_chunk_tokens=4, extra_config=config),
        ):
            assert connector._layerwise_overlap is True

    def test_overlap_still_requires_async_load(self):
        scheduler = make_scheduler(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={"maru_overlap_load_with_compute": True},
        )
        assert scheduler._layerwise_overlap is False

    def test_naru_current_output_still_wires_through(self):
        """The extra_config naru emits today must keep working as-is.

        naru writes the deprecated names and still passes the two removed
        knobs; neither may crash or silently change the wiring.
        """
        naru_extra = {
            "maru_enable_deferred_loading": True,
            "maru_enable_write_behind": True,
            "maru_enable_layerwise_overlap": False,
            "maru_load_admission_window": 1,
            "maru_use_layerwise": False,
            "maru_enable_async_loading": True,
            "maru_enable_fused_load": False,
            "maru_log_timing": False,
        }
        scheduler = make_scheduler(
            block_size=4, kv_chunk_tokens=4, extra_config=naru_extra
        )
        worker = make_worker(block_size=4, kv_chunk_tokens=4, extra_config=naru_extra)

        assert scheduler._async_loading is True
        assert scheduler._write_behind is True
        assert worker._write_behind is True
        assert worker._load_admission_window == 1
        assert scheduler._layerwise_overlap is False
        assert worker._layerwise_overlap is False


class TestParseSize:
    def test_int_passthrough(self):
        assert _parse_size(1024) == 1024

    def test_plain_number_string(self):
        assert _parse_size("4096") == 4096

    def test_kilobytes(self):
        assert _parse_size("4K") == 4 * 1024

    def test_megabytes(self):
        assert _parse_size("500M") == 500 * 1024**2

    def test_gigabytes(self):
        assert _parse_size("2G") == 2 * 1024**3

    def test_terabytes(self):
        assert _parse_size("1T") == 1024**4

    def test_with_b_suffix(self):
        assert _parse_size("4GB") == 4 * 1024**3

    def test_lowercase(self):
        assert _parse_size("500m") == 500 * 1024**2

    def test_float_value(self):
        assert _parse_size("1.5G") == int(1.5 * 1024**3)

    def test_invalid_string_raises(self):
        with pytest.raises(ValueError, match="Invalid size string"):
            _parse_size("invalid")

    def test_zero(self):
        assert _parse_size(0) == 0


# =============================================================================
# _align_down
# =============================================================================


class TestAlignDown:
    def test_exact_multiple(self):
        assert _align_down(256, 16) == 256

    def test_not_aligned(self):
        assert _align_down(260, 16) == 256

    def test_less_than_block(self):
        assert _align_down(10, 16) == 0

    def test_zero(self):
        assert _align_down(0, 16) == 0


# =============================================================================
# _chunk_keys
# =============================================================================


class TestChunkKeys:
    def test_basic_chunking(self):
        token_ids = list(range(512))
        keys = _chunk_keys(token_ids, chunk_tokens=256)
        assert len(keys) == 2
        assert all(k.startswith("kv_") for k in keys)

    def test_partial_last_chunk_ignored(self):
        token_ids = list(range(300))  # 1 full chunk + 44 leftover
        keys = _chunk_keys(token_ids, chunk_tokens=256)
        assert len(keys) == 1

    def test_empty_input(self):
        assert _chunk_keys([], chunk_tokens=256) == []

    def test_shorter_than_chunk(self):
        token_ids = list(range(100))
        assert _chunk_keys(token_ids, chunk_tokens=256) == []

    def test_deterministic(self):
        token_ids = list(range(512))
        keys1 = _chunk_keys(token_ids, chunk_tokens=256)
        keys2 = _chunk_keys(token_ids, chunk_tokens=256)
        assert keys1 == keys2

    def test_prefix_sensitivity(self):
        """Different prefixes produce different keys even for same chunk index."""
        tokens_a = list(range(256))
        tokens_b = list(range(1, 257))
        keys_a = _chunk_keys(tokens_a, chunk_tokens=256)
        keys_b = _chunk_keys(tokens_b, chunk_tokens=256)
        assert keys_a != keys_b

    def test_rolling_prefix_hash(self):
        """Chunk N's key encodes the full prefix, not just chunk N's tokens."""
        tokens = list(range(512))
        keys = _chunk_keys(tokens, chunk_tokens=256)
        # Chunk 1's key should differ from chunking just tokens[256:512]
        keys_second_only = _chunk_keys(tokens[256:], chunk_tokens=256)
        assert keys[1] != keys_second_only[0]


@pytest.mark.parametrize("layerwise", [False, True], ids=["packed", "layerwise"])
def test_shared_cxl_pool_matches_only_the_writers_chunk_length(layerwise):
    server = FirstWinsServer()
    config = {"maru_use_layerwise": layerwise, "maru_async_store": False}
    tokens = list(range(129))
    writer = make_worker(16, 64, config)
    writer._handler = server.handler()
    writer._num_layers = 1
    kv = torch.arange(2 * 9 * 16, dtype=torch.float32).reshape(2, 9, 16, 1)
    meta = store_metadata(
        token_ids=tokens, block_ids=list(range(9)), num_scheduled_tokens=len(tokens)
    )
    writer.save_kv_layer(
        "model.layers.0.self_attn", kv, make_flash_attn_metadata(), meta
    )
    writer.shutdown()

    request = SimpleNamespace(request_id="read", prompt_token_ids=tokens)
    for chunk_tokens, expected_hit in [(64, 128), (128, 0)]:
        reader = make_scheduler(16, chunk_tokens, config)
        reader._handler = server.handler()
        matched, _ = reader.get_num_new_matched_tokens(request, 0)
        reader.shutdown()
        assert matched == expected_hit


# =============================================================================
# MaruWorkerConnector._build_slot_mapping
# =============================================================================


class TestBuildSlotMapping:
    def _make_worker(self, block_size=16):
        """Create a minimal MaruWorkerConnector for testing."""
        return make_bare_worker(block_size=block_size)

    def test_single_block(self):
        worker = self._make_worker(block_size=16)
        slots = worker._build_slot_mapping([0], num_tokens=16)
        assert slots.tolist() == list(range(16))

    def test_multiple_blocks(self):
        worker = self._make_worker(block_size=4)
        slots = worker._build_slot_mapping([0, 2], num_tokens=8)
        # block 0: slots 0,1,2,3  block 2: slots 8,9,10,11
        assert slots.tolist() == [0, 1, 2, 3, 8, 9, 10, 11]

    def test_truncation(self):
        worker = self._make_worker(block_size=4)
        slots = worker._build_slot_mapping([0, 1], num_tokens=6)
        assert len(slots) == 6
        assert slots.tolist() == [0, 1, 2, 3, 4, 5]

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_pin_for_async_h2d_preserves_values(self):
        worker = self._make_worker(block_size=4)
        slots = worker._build_slot_mapping([0, 2], num_tokens=8)

        pinned = worker._pin_slot_mapping_for_async_h2d(slots)

        assert pinned.is_pinned()
        assert pinned.tolist() == slots.tolist()
        assert worker._pin_slot_mapping_for_async_h2d(pinned) is pinned


# =============================================================================
# MaruWorkerConnector P1/P2 helpers
# =============================================================================


class TestBatchRetrieveAll:
    def test_splits_payload_and_preserves_order(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.side_effect = lambda keys: [
            f"info:{k}" for k in keys
        ]

        keys = [f"key-{i}" for i in range(5)]
        result = worker._batch_retrieve_all(keys, batch_size=2)

        assert result == [f"info:{key}" for key in keys]
        assert [
            call.args[0] for call in worker._handler.batch_retrieve.call_args_list
        ] == [
            keys[0:2],
            keys[2:4],
            keys[4:5],
        ]


class TestBatchStoreLayer:
    def test_registers_all_chunks_with_one_batch_store(self):
        worker = make_worker(
            block_size=4, kv_chunk_tokens=4, extra_config={"maru_use_layerwise": True}
        )
        worker._handler = MagicMock()
        worker._handler.alloc.side_effect = lambda nbytes: SimpleNamespace(
            buf=bytearray(nbytes)
        )
        worker._handler.batch_store.return_value = [True, True]
        worker._handler.store.return_value = True
        worker._num_layers = 1

        kv_layer = torch.arange(2 * 2 * 4 * 2, dtype=torch.float32).reshape(2, 2, 4, 2)
        attn_metadata = make_flash_attn_metadata()
        metadata = store_metadata(
            req_id="request-1",
            token_ids=list(range(8)),
            block_ids=[0, 1],
            num_scheduled_tokens=8,
        )

        worker.save_kv_layer(
            "model.layers.0.self_attn", kv_layer, attn_metadata, metadata
        )

        worker._handler.batch_store.assert_called_once()
        stored_keys, handles = worker._handler.batch_store.call_args.args
        assert len(stored_keys) == 2
        assert len(handles) == 2
        assert all(key.endswith("_L0") for key in stored_keys)
        assert worker._handler.store.call_count == 2
        assert worker._chunk_layer_progress == {}


class TestChunkObjectBytes:
    def _make_worker(self, block_size=16, chunk_tokens=256):
        return make_worker(block_size=block_size, kv_chunk_tokens=chunk_tokens)

    def _with_caches(self, worker, tensor):
        """Register caches the way the worker does, resolving the layout."""
        worker._kv_caches = {"layer": tensor}
        worker._kv_layout = worker._resolve_kv_layout(worker._kv_caches)
        return worker

    def test_flash_layout_kv_axis_first(self):
        """vLLM <= 0.22.1 on CUDA, and ROCm throughout: [2, NB, BS, NH, HS]."""
        worker = self._with_caches(
            self._make_worker(), torch.empty(2, 8, 16, 4, 2, dtype=torch.float16)
        )

        assert worker._chunk_object_bytes() == 2 * 4 * 2 * 256 * 2

    def test_flash_layout_kv_axis_second(self):
        """vLLM 0.23.0+ moved the K/V axis to position 1: [NB, 2, BS, NH, HS].

        Same tensor, same bytes per token. Reading the axes positionally made
        the connector skip every store on this layout, which is how a real run
        ended up with a 0% cache hit rate.
        """
        worker = self._with_caches(
            self._make_worker(), torch.empty(8, 2, 16, 4, 2, dtype=torch.float16)
        )

        assert worker._chunk_object_bytes() == 2 * 4 * 2 * 256 * 2

    def test_mla_layout(self):
        worker = self._with_caches(
            self._make_worker(), torch.empty(8, 16, 12, dtype=torch.float16)
        )

        assert worker._chunk_object_bytes() == 12 * 256 * 2

    def test_unrecognized_layout_keeps_default(self):
        worker = self._with_caches(
            self._make_worker(), torch.empty(3, 5, dtype=torch.float16)
        )

        assert worker._chunk_object_bytes() is None

    def test_block_size_mismatch_keeps_default(self):
        """A block axis that neither is vLLM's configured block size nor
        divides it, as kernel blocks do, means the axes were misread, so
        refuse rather than size a page from a plausible-looking wrong number."""
        worker = self._with_caches(
            self._make_worker(block_size=24),
            torch.empty(8, 2, 16, 4, 2, dtype=torch.float16),
        )

        assert worker._chunk_object_bytes() is None

    def test_kernel_blocks_size_the_page_as_whole_blocks(self):
        """An attention backend that takes 16-token blocks gets vLLM's 32-token
        blocks as kernel blocks of 16. A token takes the same bytes."""
        worker = self._with_caches(
            self._make_worker(block_size=32),
            torch.empty(8, 2, 16, 4, 2, dtype=torch.float16),
        )

        assert worker._chunk_object_bytes() == 2 * 4 * 2 * 256 * 2

    def test_kernel_blocks_are_logged_as_parts_of_vllm_blocks(self, caplog):
        """``block_size=16`` alone would read as vLLM's configured size."""
        with caplog.at_level("INFO"):
            self._with_caches(
                self._make_worker(block_size=32),
                torch.empty(8, 2, 16, 4, 2, dtype=torch.float16),
            )

        assert (
            "num_blocks=8 block_size=16 (kernel blocks, 2 per vLLM block of "
            "32 tokens)" in caplog.text
        )


class TestDetectKVLayout:
    """``_detect_kv_layout`` is pure, so every axis order is checkable here.

    The shapes below are each some shipped vLLM backend's
    ``get_kv_cache_shape()`` return value, not hypotheticals.
    """

    NB, BS, NH, HS = 7, 16, 4, 32

    def _expect(self, shape, kv_layout, axes, fmt, **kw):
        """Assert the resolved dims and (kv, block, token) axis indices."""
        from maru_vllm.kv_layout import _detect_kv_layout

        got = _detect_kv_layout(shape, self.BS, kv_layout, **kw)
        assert got is not None, f"{shape} {kv_layout} went unrecognized"
        assert (got.num_blocks, got.block_size, got.num_heads, got.head_size) == (
            self.NB,
            self.BS,
            self.NH,
            self.HS,
        )
        assert got.page_buffer_size == self.NB * self.BS
        assert (got.kv_axis, got.block_axis, got.token_axis) == axes
        assert got.format_name == fmt
        return got

    def test_kv_axis_first(self):
        """``(2, NB, BS, NH, HS)`` — rocm_attn."""
        nb, bs, nh, hs = self.NB, self.BS, self.NH, self.HS
        self._expect((2, nb, bs, nh, hs), "NHD", (0, 1, 2), "NL_X_TWO_NB_BS_NH_HS")

    def test_kv_axis_second(self):
        """``(NB, 2, BS, NH, HS)`` — flash_attn, flashinfer, flex, triton."""
        nb, bs, nh, hs = self.NB, self.BS, self.NH, self.HS
        self._expect((nb, 2, bs, nh, hs), "NHD", (1, 0, 2), "NL_X_NB_TWO_BS_NH_HS")

    def test_hnd_moves_no_axis_only_the_kernel_format(self):
        """HND permutes strides, not axes.

        vLLM allocates with the NHD/HND permutation applied and then permutes
        straight back (``gpu_model_runner``: ``kv_cache.permute(*inv_order)``),
        so the shape handed to the connector is identical under both. Reading
        HND as a different axis order made every HND deployment fail the
        block_size cross-check and go unrecognized — the same empty-pool
        outcome this detection exists to prevent. Only the kernel, which walks
        raw memory, sees the difference.
        """
        nb, bs, nh, hs = self.NB, self.BS, self.NH, self.HS
        nhd = self._expect(
            (nb, 2, bs, nh, hs), "NHD", (1, 0, 2), "NL_X_NB_TWO_BS_NH_HS"
        )
        hnd = self._expect(
            (nb, 2, bs, nh, hs), "HND", (1, 0, 2), "NL_X_NB_TWO_NH_BS_HS"
        )
        assert (nhd.kv_axis, nhd.block_axis, nhd.token_axis) == (
            hnd.kv_axis,
            hnd.block_axis,
            hnd.token_axis,
        )

    def test_fused_last_dimension(self):
        """K and V sharing the last dimension, both orders.

        ``(NB, BS, NH, 2*HS)`` is flash_attn_diffkv and turboquant_attn;
        ``(NB, NH, BS, 2*HS)`` is cpu_attn. Neither gets a kernel format: the
        LMCache ``*_TWO_HS`` constants describe an even K/V split, which
        diffkv (head_size + head_size_v) and turboquant (packed scales) do not
        provide.
        """
        nb, bs, nh, hs = self.NB, self.BS, self.NH, self.HS
        self._expect((nb, bs, nh, 2 * hs), "NHD", (None, 0, 1), None)
        self._expect((nb, nh, bs, 2 * hs), "HND", (None, 0, 2), None)

    def test_fused_orders_separated_by_num_kv_heads(self):
        """When num_kv_heads == block_size the two fused orders are identical
        shapes, and only the engine's own head count can tell them apart."""
        from maru_vllm.kv_layout import _detect_kv_layout

        bs = self.BS
        shape = (self.NB, bs, bs, 2 * self.HS)  # NH == BS: ambiguous alone
        got = _detect_kv_layout(shape, bs, "NHD", num_kv_heads=bs, head_size=self.HS)
        assert got is not None
        assert got.num_heads == bs

    def test_head_count_rejects_a_wrong_reading(self):
        """A candidate that parses but disagrees with the engine is refused."""
        from maru_vllm.kv_layout import _detect_kv_layout

        shape = (self.NB, 2, self.BS, self.NH, self.HS)
        assert (
            _detect_kv_layout(shape, self.BS, "NHD", num_kv_heads=self.NH) is not None
        )
        assert (
            _detect_kv_layout(shape, self.BS, "NHD", num_kv_heads=self.NH + 1) is None
        )

    def test_two_kv_heads_does_not_hijack_a_fused_shape(self):
        """``(NB, 2, BS, F)`` from cpu_attn with 2 KV heads must not read as a
        K/V axis at position 1, which would treat the head axis as K/V."""
        from maru_vllm.kv_layout import _detect_kv_layout

        shape = (self.NB, 2, self.BS, 2 * self.HS)
        got = _detect_kv_layout(
            shape, self.BS, "HND", num_kv_heads=2, head_size=self.HS
        )
        assert got is not None
        assert got.kv_axis is None, "fused shape misread as having a K/V axis"
        assert (got.block_axis, got.token_axis, got.num_heads) == (0, 2, 2)

    def test_mla(self):
        from maru_vllm.kv_layout import _detect_kv_layout

        got = _detect_kv_layout((self.NB, self.BS, 656), self.BS, "NHD")
        assert got is not None
        assert got.page_buffer_size == self.NB * self.BS
        assert (got.kv_axis, got.block_axis, got.token_axis) == (None, 0, 1)

    def test_mla_gets_no_kernel_format(self):
        """rank-3 must stay off the raw-pointer kernel (pre-detection gating
        was dim() != 5). The fused transfer path stores K/V-half-major bytes,
        not the token-major rows NL_X_NB_BS_HS describes, and sparse-MLA
        metadata is not MLACommonMetadata, so a format here would reach the
        kernel and silently mis-order memory."""
        from maru_vllm.kv_layout import _detect_kv_layout

        got = _detect_kv_layout((self.NB, self.BS, 656), self.BS, "NHD")
        assert got is not None and got.format_name is None

    def test_two_blocks_resolves_to_the_common_backend(self):
        """(2, 2, BS, NH, HS): a flash_attn cache with num_blocks == 2 also
        parses as rocm_attn and no cross-check can separate the two, so the
        tie must go to the far more common kv_axis=1 family."""
        from maru_vllm.kv_layout import _detect_kv_layout

        got = _detect_kv_layout(
            (2, 2, self.BS, self.NH, self.HS),
            self.BS,
            "NHD",
            num_kv_heads=self.NH,
            head_size=self.HS,
        )
        assert got is not None
        assert got.kv_axis == 1

    def test_rejects_when_block_size_disagrees(self):
        from maru_vllm.kv_layout import _detect_kv_layout

        shape = (self.NB, 2, self.BS, self.NH, self.HS)
        # Block size the engine never configured.
        assert _detect_kv_layout(shape, 32, "NHD") is None

    def test_rejects_unknown_rank(self):
        from maru_vllm.kv_layout import _detect_kv_layout

        assert _detect_kv_layout((3, 5), self.BS, "NHD") is None


class TestDetectBlockKVLayout:
    """A tensor in kernel blocks is read only when it holds ``k`` of them for
    each of vLLM's blocks: kernel block ``j`` of block ``b`` is then
    ``b * k + j``, the one Maru's slots resolve to."""

    NB, BS, KERNEL, NH, HS = 4, 128, 64, 8, 128

    def _detect(self, kernel_blocks, num_blocks):
        from maru_vllm.kv_layout import _detect_block_kv_layout

        # vLLM 0.30+ logical page: (blocks, KV heads, tokens, K|V)
        shape = (kernel_blocks, self.NH, self.KERNEL, 2 * self.HS)
        return _detect_block_kv_layout(
            shape,
            self.BS,
            "LBNHC",
            num_kv_heads=self.NH,
            head_size=self.HS,
            num_blocks=num_blocks,
        )

    def test_k_kernel_blocks_per_block_are_read(self):
        got = self._detect(2 * self.NB, self.NB)
        assert (got.num_blocks, got.block_size) == (2 * self.NB, self.KERNEL)

    def test_another_kernel_block_count_is_refused(self):
        with pytest.raises(ValueError, match="9 kernel blocks of 64 tokens"):
            self._detect(2 * self.NB + 1, self.NB)

    def test_the_refusal_names_a_backend_that_keeps_whole_blocks(self):
        with pytest.raises(ValueError, match="--attention-backend TRITON_ATTN"):
            self._detect(2 * self.NB + 1, self.NB)

    def test_kernel_blocks_spread_by_a_larger_stride_are_refused(self):
        """A packed cache keeps other layers' pages between the kernel blocks
        of one block, so vLLM numbers them ``b * stride + j`` and views
        ``(NB - 1) * stride + k`` of them."""
        stride = 2 * 2
        with pytest.raises(ValueError, match="14 kernel blocks of 64 tokens"):
            self._detect((self.NB - 1) * stride + 2, self.NB)

    def test_without_the_block_count_kernel_blocks_are_read(self):
        """A worker built without vLLM's KV cache config, as in most of these
        tests, has no block count to check against."""
        got = self._detect(2 * self.NB + 1, None)
        assert got.block_size == self.KERNEL


class TestRegisterKVCaches:
    def test_eagerly_connects_after_deriving_packed_page_size(self):
        """Keep expensive CXL mapping off the first populate request path."""
        worker = make_worker(block_size=16, kv_chunk_tokens=256)
        observed_page_sizes = []
        worker._ensure_handler = lambda: observed_page_sizes.append(
            worker._page_size_bytes
        )
        kv_caches = {
            "layer0": torch.empty(2, 8, 16, 8, dtype=torch.float16),
            "layer1": torch.empty(2, 8, 16, 8, dtype=torch.float16),
        }

        worker.register_kv_caches(kv_caches)

        per_layer_bytes = 2 * 8 * 256 * 2
        assert observed_page_sizes == [per_layer_bytes * len(kv_caches)]

    def test_empty_registration_does_not_connect_with_default_page_size(self):
        worker = make_worker(block_size=16, kv_chunk_tokens=256)
        worker._ensure_handler = MagicMock()

        worker.register_kv_caches({})

        worker._ensure_handler.assert_not_called()

    def test_eager_failure_does_not_back_off_first_request_retry(self):
        worker = make_worker(block_size=16, kv_chunk_tokens=256)
        kv_caches = {
            "layer0": torch.empty(2, 8, 16, 8, dtype=torch.float16),
        }

        with patch(
            "maru_vllm.connector._create_maru_handler",
            side_effect=RuntimeError("server not ready"),
        ):
            worker.register_kv_caches(kv_caches)

        assert worker._handler is None
        assert worker._handler_retry_after == 0.0


class TestLayerLoadHelpers:
    def test_wait_for_layer_joins_event_on_current_stream(self, monkeypatch):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        event = MagicMock()
        current_stream = MagicMock()
        worker._layer_load_events = {"layer": [event]}
        monkeypatch.setattr(torch.cuda, "current_stream", lambda: current_stream)

        worker.wait_for_layer_load("layer")

        current_stream.wait_event.assert_called_once_with(event)

    def test_wait_for_layer_joins_every_requests_event(self, monkeypatch):
        """Each request that loaded this layer contributes its own event."""
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        first, second = MagicMock(), MagicMock()
        current_stream = MagicMock()
        worker._layer_load_events = {"layer": [first, second]}
        monkeypatch.setattr(torch.cuda, "current_stream", lambda: current_stream)

        worker.wait_for_layer_load("layer")

        assert [c.args[0] for c in current_stream.wait_event.call_args_list] == [
            first,
            second,
        ]

    def test_wait_for_layer_without_events_is_a_no_op(self, monkeypatch):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        current_stream = MagicMock()
        worker._layer_load_events = {}
        monkeypatch.setattr(torch.cuda, "current_stream", lambda: current_stream)

        worker.wait_for_layer_load("layer")

        current_stream.wait_event.assert_not_called()

    def test_chunk_runs_coalesce_consecutive_full_pages(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        worker._effective_page_size_bytes = 4
        region = bytearray(b"aaaabbbbcccc")
        infos = [
            SimpleNamespace(
                view=memoryview(region)[i * 4 : (i + 1) * 4],
                region_id=7,
                page_index=i,
            )
            for i in range(3)
        ]

        runs = worker._chunk_runs(infos)

        assert len(runs) == 1
        assert runs[0][0:2] == (0, 3)
        assert bytes(runs[0][2]) == bytes(region)

    def test_chunk_runs_keep_gapped_pages_separate(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        worker._effective_page_size_bytes = 4
        region = bytearray(b"aaaabbbbcccc")
        infos = [
            SimpleNamespace(view=memoryview(region)[0:4], region_id=7, page_index=0),
            SimpleNamespace(view=memoryview(region)[8:12], region_id=7, page_index=2),
        ]

        runs = worker._chunk_runs(infos)

        assert [(start, count) for start, count, _ in runs] == [(0, 1), (1, 1)]

    def test_coalesced_flash_chunks_preserve_kv_layout(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=4)
        source = torch.arange(2 * 2 * 4 * 3, dtype=torch.float32).reshape(2, 2, 4, 3)
        destination = torch.zeros_like(source)
        chunk_0_slots = torch.tensor([0, 1, 2, 3])
        chunk_1_slots = torch.tensor([4, 5, 6, 7])
        attn_metadata = make_flash_attn_metadata()
        chunks = [
            worker._extract_kv_from_layer(
                source, slots, attn_metadata, "model.layers.0.self_attn"
            )
            for slots in (chunk_0_slots, chunk_1_slots)
        ]
        stored_bytes = torch.cat([chunk.reshape(-1) for chunk in chunks])

        worker._inject_kv_into_layer(
            destination,
            stored_bytes,
            torch.arange(8),
            attn_metadata,
            "model.layers.0.self_attn",
            num_chunks=2,
        )

        torch.testing.assert_close(destination, source)


# =============================================================================
# MaruWorkerConnector._get_layer_index
# =============================================================================


class TestGetLayerIndex:
    def _make_worker(self):
        return make_bare_worker(
            block_size=16, kv_caches={"layer_a": None, "layer_b": None}
        )

    def test_standard_layer_name(self):
        worker = self._make_worker()
        assert worker._get_layer_index("model.layers.5.self_attn") == 5

    def test_fallback_to_kv_caches_key(self):
        worker = self._make_worker()
        assert worker._get_layer_index("layer_b") == 1

    def test_unknown_returns_zero_with_warning(self):
        worker = self._make_worker()
        idx = worker._get_layer_index("unknown_layer")
        assert idx == 0


# =============================================================================
# _inject_kv_into_layer / _extract_kv_from_layer roundtrip
# =============================================================================


class TestKVLayerRoundtrip:
    """Test inject/extract roundtrip for Flash attention layout (default)."""

    def _make_worker(self, block_size=4):
        return make_bare_worker(block_size=block_size)

    def test_flash_roundtrip(self):
        """Flash attention: [2, num_pages, page_size, head_dim]"""
        worker = self._make_worker(block_size=4)
        num_pages, page_size, head_dim = 4, 4, 8
        kv_cache = torch.zeros(2, num_pages, page_size, head_dim)

        # Create source data for 4 tokens
        src_data = torch.randn(2, 4, head_dim)
        slot_mapping = torch.tensor([0, 1, 2, 3])

        # Use a plain object as attn_metadata (not MLA or Triton → Flash branch)
        attn_metadata = make_flash_attn_metadata()

        worker._inject_kv_into_layer(
            kv_cache, src_data, slot_mapping, attn_metadata, "layer0"
        )

        extracted = worker._extract_kv_from_layer(
            kv_cache, slot_mapping, attn_metadata, "layer0"
        )

        torch.testing.assert_close(extracted, src_data)

    def test_flash_roundtrip_noncontiguous_slots(self):
        """Slots from non-contiguous blocks."""
        worker = self._make_worker(block_size=4)
        num_pages, page_size, head_dim = 8, 4, 8
        kv_cache = torch.zeros(2, num_pages, page_size, head_dim)

        src_data = torch.randn(2, 4, head_dim)
        # Slots from block 0 (0-3) and block 3 (12-15), take first 4
        slot_mapping = torch.tensor([0, 1, 12, 13])

        attn_metadata = make_flash_attn_metadata()

        worker._inject_kv_into_layer(
            kv_cache, src_data, slot_mapping, attn_metadata, "layer0"
        )
        extracted = worker._extract_kv_from_layer(
            kv_cache, slot_mapping, attn_metadata, "layer0"
        )

        torch.testing.assert_close(extracted, src_data)

    def test_dict_attn_metadata(self):
        """attn_metadata as dict keyed by layer_name."""
        worker = self._make_worker(block_size=4)
        num_pages, page_size, head_dim = 4, 4, 8
        kv_cache = torch.zeros(2, num_pages, page_size, head_dim)

        src_data = torch.randn(2, 4, head_dim)
        slot_mapping = torch.tensor([0, 1, 2, 3])

        inner_meta = make_flash_attn_metadata()
        attn_metadata = {"layer0": inner_meta, "layer1": inner_meta}

        worker._inject_kv_into_layer(
            kv_cache, src_data, slot_mapping, attn_metadata, "layer0"
        )
        extracted = worker._extract_kv_from_layer(
            kv_cache, slot_mapping, attn_metadata, "layer0"
        )

        torch.testing.assert_close(extracted, src_data)


# Every shape below is some shipped backend's get_kv_cache_shape() output.
# (label, shape_fn(nb, bs, nh, hs), num_kv_heads)
_PAGED_LAYOUTS = [
    ("rocm_attn", lambda nb, bs, nh, hs: (2, nb, bs, nh, hs), None),
    ("flash_attn", lambda nb, bs, nh, hs: (nb, 2, bs, nh, hs), None),
    ("diffkv_fused", lambda nb, bs, nh, hs: (nb, bs, nh, 2 * hs), None),
    ("cpu_attn_fused", lambda nb, bs, nh, hs: (nb, nh, bs, 2 * hs), None),
    ("flash_attn_2_kv_heads", lambda nb, bs, nh, hs: (nb, 2, bs, 2, hs), 2),
    ("cpu_attn_2_kv_heads", lambda nb, bs, nh, hs: (nb, 2, bs, 2 * hs), 2),
]


class TestKVLayerRoundtripAllLayouts:
    """inject -> extract must be an exact identity for every layout accepted.

    The pre-existing round-trip tests only ever built ``[2, NB, BS, HD]``, so
    a ``_inject_kv_into_layer`` that hardcoded that order stayed green while
    it was broken for every other backend. These parametrize the shape.
    """

    NB, BS, NH, HS = 5, 4, 3, 8

    def _cache(self, shape_fn, hnd_strides=False):
        shape = shape_fn(self.NB, self.BS, self.NH, self.HS)
        t = torch.zeros(shape)
        if hnd_strides and len(shape) == 5:
            # Reproduce what HND allocation leaves behind: same shape, head and
            # block axes swapped in memory, so the tensor is not contiguous.
            t = t.permute(0, 1, 3, 2, 4).contiguous().permute(0, 1, 3, 2, 4)
            assert not t.is_contiguous()
        return t

    @pytest.mark.parametrize(
        "label,shape_fn,num_kv_heads",
        _PAGED_LAYOUTS,
        ids=[layout[0] for layout in _PAGED_LAYOUTS],
    )
    @pytest.mark.parametrize("hnd_strides", [False, True], ids=["nhd", "hnd"])
    def test_roundtrip(self, label, shape_fn, num_kv_heads, hnd_strides):
        kv_cache = self._cache(shape_fn, hnd_strides)
        worker = make_bare_worker(
            block_size=self.BS,
            kv_caches={"layer0": kv_cache},
            num_kv_heads=num_kv_heads,
            head_size=self.HS,
        )
        assert worker._kv_layout is not None, f"{label} {tuple(kv_cache.shape)}"

        ntok = 2 * self.BS
        hidden = kv_cache.numel() // (2 * self.NB * self.BS)
        src = torch.randn(2, ntok, hidden)
        # Slots from two different pages, so a wrong block/offset split shows.
        slots = torch.cat(
            [torch.arange(self.BS), torch.arange(3 * self.BS, 4 * self.BS)]
        )
        meta = make_flash_attn_metadata()

        worker._inject_kv_into_layer(kv_cache, src, slots, meta, "layer0")
        got = worker._extract_kv_from_layer(kv_cache, slots, meta, "layer0")

        torch.testing.assert_close(got, src)

    def test_untouched_slots_stay_zero(self):
        """A wrong axis split can round-trip and still scribble elsewhere."""
        kv_cache = self._cache(lambda nb, bs, nh, hs: (nb, 2, bs, nh, hs))
        worker = make_bare_worker(
            block_size=self.BS, kv_caches={"layer0": kv_cache}, head_size=self.HS
        )
        slots = torch.arange(self.BS)
        meta = make_flash_attn_metadata()
        worker._inject_kv_into_layer(
            kv_cache, torch.randn(2, self.BS, self.NH * self.HS), slots, meta, "layer0"
        )

        # Page 0 was written; every other page must be untouched.
        assert torch.count_nonzero(kv_cache[1:]) == 0

    def test_extract_is_identical_across_axis_orders(self):
        """The same logical cache in two axis orders must extract to the same
        bytes, or two engines sharing a CXL pool would disagree."""
        meta = make_flash_attn_metadata()
        slots = torch.arange(2 * self.BS)
        kv_axis_second = torch.randn(self.NB, 2, self.BS, self.NH, self.HS)
        kv_axis_first = kv_axis_second.permute(1, 0, 2, 3, 4).contiguous()

        out = []
        for cache in (kv_axis_first, kv_axis_second):
            worker = make_bare_worker(
                block_size=self.BS, kv_caches={"layer0": cache}, head_size=self.HS
            )
            out.append(worker._extract_kv_from_layer(cache, slots, meta, "layer0"))

        assert torch.equal(out[0], out[1])

    def test_refuses_unrecognized_layout(self):
        """Refusing degrades the request to recompute; guessing would register
        scrambled KV."""
        worker = make_bare_worker(block_size=self.BS)
        cache = torch.zeros(3, 5)
        meta = make_flash_attn_metadata()

        with pytest.raises(RuntimeError, match="unrecognized paged KV tensor"):
            worker._extract_kv_from_layer(cache, torch.arange(2), meta, "layer0")
        with pytest.raises(RuntimeError, match="unrecognized paged KV tensor"):
            worker._inject_kv_into_layer(
                cache, torch.zeros(2, 2, 1), torch.arange(2), meta, "layer0"
            )

    def test_hybrid_layer_is_redetected(self):
        """A registered rank-5 layout must not be applied to another layer of
        a different shape: movedim succeeds on the wrong rank and returns
        wrong bytes silently. A hybrid model's odd layer re-detects from its
        own shape (sparse-MLA metadata is not MLACommonMetadata, so it lands
        in the layout branch)."""
        flash = torch.zeros(self.NB, 2, self.BS, self.NH, self.HS)
        worker = make_bare_worker(
            block_size=self.BS, kv_caches={"L0": flash}, head_size=self.HS
        )
        assert worker._kv_layout is not None and worker._kv_layout.kv_axis == 1

        mla = torch.zeros(self.NB, self.BS, 2 * self.HS)
        meta = make_flash_attn_metadata()
        slots = torch.arange(self.BS)
        src = torch.randn(2, self.BS, self.HS)

        worker._inject_kv_into_layer(mla, src, slots, meta, "L1")
        got = worker._extract_kv_from_layer(mla, slots, meta, "L1")

        torch.testing.assert_close(got, src)

    def test_rank4_fused_layer_not_read_through_registered_rank5_layout(self):
        """Exact-shape matching in _layout_fits.

        A rank-5 layout's block, token, and K/V axis positions can all land
        on matching dims of a rank-4 fused tensor with two KV heads, which
        would read the head axis as K/V. The layer must re-detect as fused.
        """
        flash = torch.zeros(self.NB, 2, self.BS, 2, self.HS)
        worker = make_bare_worker(
            block_size=self.BS,
            kv_caches={"L0": flash},
            num_kv_heads=2,
            head_size=self.HS,
        )
        assert worker._kv_layout is not None and worker._kv_layout.kv_axis == 1

        fused = torch.zeros(self.NB, 2, self.BS, 2 * self.HS)  # cpu_attn-style
        layout = worker._layout_for(fused)
        assert layout is not None
        assert layout.kv_axis is None, "head axis misread as K/V"

    def test_odd_fused_width_is_refused_cleanly(self):
        """An odd fused row cannot be halved. No shipped backend emits one
        (turboquant explicitly rounds up to even), but the refusal must name
        the cause instead of failing inside a reshape."""
        worker = make_bare_worker(block_size=self.BS)
        cache = torch.zeros(self.NB, self.BS, 577)
        meta = make_flash_attn_metadata()

        with pytest.raises(RuntimeError, match="odd fused"):
            worker._extract_kv_from_layer(cache, torch.arange(2), meta, "L0")
        with pytest.raises(RuntimeError, match="odd fused"):
            worker._inject_kv_into_layer(
                cache, torch.zeros(2, 2, 288), torch.arange(2), meta, "L0"
            )

    def _make_triton_metadata(self):
        from vllm.v1.attention.backends.triton_attn import TritonAttentionMetadata

        meta = MagicMock()
        meta.__class__ = type("TritonMeta", (TritonAttentionMetadata,), {})
        return meta

    def test_triton_rank5_takes_the_layout_branch(self):
        """triton_attn is rank-5 (NB, 2, BS, NH, HS) on current vLLM. The
        legacy Triton branch assumed rank-4 with heads at dim 1, so its inject
        raised a shape mismatch on the K/V axis — and its extract was
        token-major, unlike every other backend's slab bytes."""
        kv = torch.zeros(self.NB, 2, self.BS, self.NH, self.HS)
        worker = make_bare_worker(
            block_size=self.BS, kv_caches={"L0": kv}, head_size=self.HS
        )
        meta = self._make_triton_metadata()
        slots = torch.cat(
            [torch.arange(self.BS), torch.arange(3 * self.BS, 4 * self.BS)]
        )
        src = torch.randn(2, slots.shape[0], self.NH * self.HS)

        worker._inject_kv_into_layer(kv, src, slots, meta, "L0")
        got = worker._extract_kv_from_layer(kv, slots, meta, "L0")

        torch.testing.assert_close(got, src)

    def test_triton_rank4_legacy_branch_kept(self):
        """Old rank-4 Triton (NB, NH, BS, HD) keeps its dedicated branch."""
        kv = torch.zeros(self.NB, self.NH, self.BS, self.HS)
        worker = make_bare_worker(block_size=self.BS)
        meta = self._make_triton_metadata()
        slots = torch.arange(self.BS)
        src = torch.randn(self.BS, self.NH, self.HS)

        worker._inject_kv_into_layer(kv, src, slots, meta, "L0")
        got = worker._extract_kv_from_layer(kv, slots, meta, "L0")

        torch.testing.assert_close(got, src)


# =============================================================================
# MaruSchedulerConnector._count_matched_chunks (mocked handler)
# =============================================================================


class TestCountMatchedChunks:
    def _make_scheduler(self, chunk_tokens=256):
        sched = make_scheduler(block_size=16, kv_chunk_tokens=chunk_tokens)
        sched._handler = MagicMock()
        return sched

    def test_all_cached(self):
        sched = self._make_scheduler(chunk_tokens=256)
        token_ids = list(range(512))  # 2 chunks
        sched._handler.batch_exists.return_value = [True, True]

        result = sched._count_matched_chunks(token_ids)
        assert result == 2

    def test_partial_cache(self):
        sched = self._make_scheduler(chunk_tokens=256)
        token_ids = list(range(768))  # 3 chunks
        sched._handler.batch_exists.return_value = [True, False, False]

        result = sched._count_matched_chunks(token_ids)
        assert result == 1

    def test_no_cache(self):
        sched = self._make_scheduler(chunk_tokens=256)
        token_ids = list(range(512))
        sched._handler.batch_exists.return_value = [False, False]

        result = sched._count_matched_chunks(token_ids)
        assert result == 0

    def test_local_cache_avoids_rpc(self):
        sched = self._make_scheduler(chunk_tokens=256)
        token_ids = list(range(256))  # 1 chunk
        keys = cxl_object_keys(token_ids, 256)
        # Packed default: the chunk's own key is the completion marker.
        sched._known_keys.add(sched._chunk_exists_key(keys[0]))

        result = sched._count_matched_chunks(token_ids)
        assert result == 1
        sched._handler.batch_exists.assert_not_called()

    def test_empty_tokens(self):
        sched = self._make_scheduler(chunk_tokens=256)
        assert sched._count_matched_chunks([]) == 0


# =============================================================================
# Chunked-prefill store: fragmented (non-chunk-aligned) step boundaries
# =============================================================================


class TestChunkedPrefillFragmentedStore:
    """Regression tests for the inflight-8 external-hit loss.

    When concurrent prefills share the token budget, per-request step
    boundaries are not multiples of kv_chunk_tokens. The store path must
    still (a) store every full chunk exactly once (no chunk silently
    skipped at a step boundary) and (b) extract each chunk's KV from the
    slots of the tokens the chunk key represents (no shifted-slot
    corruption). See design note
    20260713_direct-connector-perf-parity-redesign.
    """

    BLOCK = 4
    CHUNK = 8
    PROMPT = 64  # 8 chunks, 16 blocks

    def _make_worker(self):
        worker = make_worker(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_use_layerwise": True},
        )
        stored = attach_capturing_handler(
            worker, capture=capture_float32, min_alloc_bytes=4
        )

        def _store(key, handle=None):
            stored[key] = "DONE"
            return True

        worker._handler.store.side_effect = _store
        worker._num_layers = 1
        return worker, stored

    def _kv_layer(self, layout="legacy"):
        # K value at slot s is s, V value is 1000 + s, so stored bytes
        # reveal exactly which token positions were extracted. Same logical
        # data in both paged axis orders — the pipeline must not care.
        k = torch.arange(64, dtype=torch.float32)
        if layout == "legacy":
            # (2, NB, BS, H) — the pre-0.23 order these tests always used.
            kv = torch.empty(2, 16, self.BLOCK, 1)
            kv[0] = k.reshape(16, self.BLOCK, 1)
            kv[1] = 1000 + k.reshape(16, self.BLOCK, 1)
        else:
            # (NB, 2, BS, NH, HS) — vLLM 0.23+ flash_attn.
            kv = torch.empty(16, 2, self.BLOCK, 1, 1)
            kv[:, 0] = k.reshape(16, self.BLOCK, 1, 1)
            kv[:, 1] = 1000 + k.reshape(16, self.BLOCK, 1, 1)
        return kv

    def _run_steps(self, worker, steps, layout="legacy"):
        kv = self._kv_layer(layout)
        attn = make_flash_attn_metadata()
        token_ids = list(range(self.PROMPT))
        for block_ids, sched, computed in steps:
            metadata = store_metadata(
                token_ids=token_ids,
                block_ids=block_ids,
                num_scheduled_tokens=sched,
                num_computed_tokens=computed,
            )
            worker.save_kv_layer("model.layers.0.self_attn", kv, attn, metadata)
        return token_ids

    def _dspark_worker(self):
        """Two registered layers, the target's and the drafter's, with DSpark."""
        worker, stored = self._make_worker()
        worker._store_after_forward = True
        worker._num_layers = 2
        target, draft = "model.layers.0.self_attn", "model.layers.1.self_attn"
        kv = self._kv_layer()
        worker._kv_caches = {target: kv, draft: kv + 5000}
        token_ids = list(range(self.PROMPT))
        metadata = store_metadata(
            token_ids=token_ids,
            block_ids=list(range(16)),
            num_scheduled_tokens=self.PROMPT,
            num_computed_tokens=0,
        )
        return worker, stored, metadata, cxl_object_keys(token_ids, self.CHUNK)

    def test_dspark_draft_layer_is_added_after_the_forward(self):
        """With DSpark the target's layer is stored from its save_kv_layer
        call, as without DSpark. The drafter's layer, which never calls it
        under CUDA graphs, is stored from wait_for_save, which completes each
        chunk's _DONE marker."""
        worker, stored, metadata, chunk_keys = self._dspark_worker()
        target, draft = worker._kv_caches
        attn = make_flash_attn_metadata()

        worker.save_kv_layer(target, worker._kv_caches[target], attn, metadata)
        assert set(stored) == {f"{key}_L0" for key in chunk_keys}

        worker.wait_for_save(metadata)

        assert len(stored) == 3 * len(chunk_keys)
        for ci, base_key in enumerate(chunk_keys):
            expected_k = [float(ci * self.CHUNK + i) for i in range(self.CHUNK)]
            assert stored[f"{base_key}_L0"][: self.CHUNK].tolist() == expected_k
            assert stored[f"{base_key}_L1"][: self.CHUNK].tolist() == [
                5000 + k for k in expected_k
            ]
            assert stored[f"{base_key}_DONE"] == "DONE"
        assert worker._chunk_layer_progress == {}

    def test_dspark_layers_that_all_save_need_no_wait_for_save(self):
        """When the drafter runs eagerly its layer calls save_kv_layer too:
        the chunks are complete from the hooks, and wait_for_save adds nothing."""
        worker, stored, metadata, chunk_keys = self._dspark_worker()
        attn = make_flash_attn_metadata()

        for name, kv in worker._kv_caches.items():
            worker.save_kv_layer(name, kv, attn, metadata)
        assert len(stored) == 3 * len(chunk_keys)
        assert all(stored[f"{key}_DONE"] == "DONE" for key in chunk_keys)
        allocs = worker._handler.alloc.call_count

        worker.wait_for_save(metadata)

        assert len(stored) == 3 * len(chunk_keys)
        assert worker._handler.alloc.call_count == allocs

    def test_dspark_wait_for_save_stores_every_layer_of_a_step_without_hooks(self):
        """A step whose forward is a full CUDA graph too calls no
        save_kv_layer at all: wait_for_save stores every registered layer."""
        worker, stored, metadata, chunk_keys = self._dspark_worker()

        worker.wait_for_save(metadata)

        assert len(stored) == 3 * len(chunk_keys)
        assert all(stored[f"{key}_DONE"] == "DONE" for key in chunk_keys)

    def test_dspark_hooks_of_an_earlier_step_do_not_count_for_the_next(self):
        """The layers that saved are counted per step: a layer that saved in
        the last step and not in this one is stored from wait_for_save."""
        worker, stored, metadata, chunk_keys = self._dspark_worker()
        target, draft = worker._kv_caches
        attn = make_flash_attn_metadata()
        empty = MaruConnectorMetadata(requests=[])
        worker.save_kv_layer(target, worker._kv_caches[target], attn, empty)
        worker.wait_for_save(empty)
        assert stored == {}

        worker.wait_for_save(metadata)

        assert len(stored) == 3 * len(chunk_keys)

    def test_without_dspark_a_layer_that_never_saves_leaves_no_done_marker(self):
        """The layerwise format stores from save_kv_layer, as before:
        wait_for_save adds nothing for a single-group model."""
        worker, stored = self._make_worker()
        worker._num_layers = 2
        target, other = "model.layers.0.self_attn", "model.layers.1.self_attn"
        kv = self._kv_layer()
        worker._kv_caches = {target: kv, other: kv + 5000}
        token_ids = list(range(self.PROMPT))
        metadata = store_metadata(
            token_ids=token_ids,
            block_ids=list(range(16)),
            num_scheduled_tokens=self.PROMPT,
            num_computed_tokens=0,
        )

        worker.save_kv_layer(target, kv, make_flash_attn_metadata(), metadata)
        worker.wait_for_save(metadata)

        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(stored) == {f"{key}_L0" for key in chunk_keys}

    @pytest.mark.parametrize("layout", ["legacy", "vllm023"])
    def test_fragmented_steps_store_all_chunks_with_correct_data(self, layout):
        """Boundaries 20/40 are not chunk-aligned; no chunk may be lost."""
        worker, stored = self._make_worker()
        # block_ids accumulate from token 0, as the fixed scheduler builds
        # them for continuation steps.
        token_ids = self._run_steps(
            worker,
            [
                (list(range(0, 5)), 20, 0),
                (list(range(0, 10)), 20, 20),
                (list(range(0, 16)), 24, 40),
            ],
            layout,
        )

        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert len(chunk_keys) == 8
        for ci, base_key in enumerate(chunk_keys):
            data = stored.get(f"{base_key}_L0")
            assert data is not None, f"chunk {ci} was never stored"
            assert stored.get(f"{base_key}_DONE") == "DONE", (
                f"chunk {ci} has no _DONE marker"
            )
            expected_k = [float(ci * self.CHUNK + i) for i in range(self.CHUNK)]
            assert data[: self.CHUNK].tolist() == expected_k, (
                f"chunk {ci} stored data from wrong slots"
            )

        sched = make_scheduler(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_use_layerwise": True},
        )
        sched._handler = MagicMock()
        sched._handler.batch_exists.side_effect = lambda keys: [
            k in stored for k in keys
        ]
        assert sched._count_matched_chunks(token_ids) == 8

    def test_aligned_steps_unchanged(self):
        """Chunk-aligned boundaries (the inflight-1 shape) keep working."""
        worker, stored = self._make_worker()
        token_ids = self._run_steps(
            worker,
            [
                (list(range(0, 8)), 32, 0),
                (list(range(0, 16)), 32, 32),
            ],
        )
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        for ci, base_key in enumerate(chunk_keys):
            data = stored.get(f"{base_key}_L0")
            assert data is not None
            expected_k = [float(ci * self.CHUNK + i) for i in range(self.CHUNK)]
            assert data[: self.CHUNK].tolist() == expected_k

    def test_insufficient_blocks_skips_step_without_corruption(self):
        """If block_ids cannot cover the chunk range, skip loudly, not shift."""
        worker, stored = self._make_worker()
        # Continuation step with only per-step new blocks (the pre-fix
        # scheduler shape): 5 blocks cover 20 tokens but chunks up to
        # index 5 need 40.
        self._run_steps(worker, [(list(range(5, 10)), 20, 20)])
        assert not stored, "step with insufficient block coverage must store nothing"


class TestStoreLoadRoundtripModernLayout:
    """Full public-API loop at the vLLM 0.23 shape (NB, 2, BS, NH, HS).

    The extract/inject units are covered per layout, but the pipeline
    between them — chunk keys, slab slicing, the per-layer load fallback —
    only ever ran under the legacy (2, NB, BS, H) shape in tests, which is
    how a broken inject shipped. save_kv_layer writes into a dict store and
    start_load_kv reads it back into a zeroed cache of the same shape; the
    caches must match bit for bit.
    """

    BLOCK, CHUNK, PROMPT = 4, 8, 64

    def _modern_cache(self):
        kv = torch.empty(16, 2, self.BLOCK, 1, 1)
        k = torch.arange(64, dtype=torch.float32)
        kv[:, 0] = k.reshape(16, self.BLOCK, 1, 1)
        kv[:, 1] = 1000 + k.reshape(16, self.BLOCK, 1, 1)
        return kv

    def _make_worker(self):
        return make_worker(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_use_layerwise": True},
        )

    def test_roundtrip(self):
        from types import SimpleNamespace

        # Store round: save every chunk of the prompt.
        src = self._modern_cache()
        writer = self._make_worker()
        stored = attach_capturing_handler(writer, min_alloc_bytes=4)
        writer._handler.store.side_effect = lambda key, handle=None: (
            stored.__setitem__(key, "DONE") or True
        )
        writer._num_layers = 1
        token_ids = list(range(self.PROMPT))
        metadata = store_metadata(
            token_ids=token_ids,
            block_ids=list(range(16)),
            num_scheduled_tokens=self.PROMPT,
            num_computed_tokens=0,
        )
        writer.save_kv_layer(
            "model.layers.0.self_attn", src, make_flash_attn_metadata(), metadata
        )
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert all(f"{k}_L0" in stored for k in chunk_keys)

        # Load round: a second engine with a zeroed cache of the same shape
        # reads the shared pool back.
        dst = torch.zeros_like(src)
        reader = self._make_worker()
        reader._handler = MagicMock()
        reader._handler.batch_retrieve.side_effect = lambda keys: [
            SimpleNamespace(view=memoryview(stored[k]), region_id=0, page_index=i)
            for i, k in enumerate(keys)
        ]
        reader._num_layers = 1
        fwd = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=dst)
            },
            attn_metadata=None,
        )
        reader.start_load_kv(
            fwd,
            load_metadata(
                token_ids=token_ids,
                block_ids=list(range(16)),
                num_matched_chunks=len(chunk_keys),
            ),
        )
        assert reader.get_finished_loading() == {"r1"}
        assert reader.take_failed_load_blocks() == set()

        torch.testing.assert_close(dst, src)


# =============================================================================
# Packed (default chunkwise) store -> load round trip
# =============================================================================


class TestPackedStoreLoadRoundtrip:
    """The default packed format's full loop, across more than one layer.

    ``TestStoreLoadRoundtripModernLayout`` drives the same public API with
    ``maru_use_layerwise=True`` and a single layer. The default format — one
    CXL object per chunk holding every layer as ``[2, num_layers,
    chunk_tokens, hidden]`` — had no loop test, so a store/load disagreement
    about the slab's layer or K/V axis would not surface here.

    ``test_slab_bytes_are_kv_2ltd`` pins the on-media arrangement against a
    reading built here rather than the connector's own, because a round trip
    alone still passes when both halves share one wrong convention — the case
    that matters when the producer and the consumer are different processes.

    CPU only, so ``lmcache.c_ops`` is unavailable and both halves take the
    per-layer fallback. The fused-kernel and GPU-staging
    (``maru_async_store``) paths need a GPU.
    """

    BLOCK, CHUNK, PROMPT = 4, 8, 64
    LAYERS, HEADS, HEAD_SIZE = 3, 2, 3
    NUM_BLOCKS = PROMPT // BLOCK
    HIDDEN = HEADS * HEAD_SIZE

    def _layer_names(self):
        return [f"model.layers.{i}.self_attn" for i in range(self.LAYERS)]

    def _source_caches(self):
        """One distinct cache per layer at the vLLM 0.23 shape.

        Shape is ``(num_blocks, 2, block_size, num_heads, head_size)``; each
        layer is offset by 10,000 so a layer swap inside the slab cannot pass.
        """
        shape = (self.NUM_BLOCKS, 2, self.BLOCK, self.HEADS, self.HEAD_SIZE)
        numel = self.NUM_BLOCKS * 2 * self.BLOCK * self.HEADS * self.HEAD_SIZE
        return {
            name: (idx * 10_000 + torch.arange(numel, dtype=torch.float32)).reshape(
                shape
            )
            for idx, name in enumerate(self._layer_names())
        }

    def _make_worker(self, caches):
        """A packed worker with caches registered but no handler connected."""
        worker = make_worker(block_size=self.BLOCK, kv_chunk_tokens=self.CHUNK)
        worker._kv_caches = caches
        worker._num_layers = len(caches)
        worker._kv_layout = worker._resolve_kv_layout(caches)
        return worker

    def _store(self, caches):
        """Run one store step over the whole prompt; return the pool and tokens."""
        writer = self._make_worker(caches)
        stored = attach_capturing_handler(writer, capture=bytearray)
        token_ids = list(range(self.PROMPT))
        metadata = store_metadata(
            token_ids=token_ids,
            block_ids=list(range(self.NUM_BLOCKS)),
            num_scheduled_tokens=self.PROMPT,
        )
        attn_metadata = make_flash_attn_metadata()
        for name in self._layer_names():
            writer.save_kv_layer(name, caches[name], attn_metadata, metadata)
        return stored, token_ids

    def test_slab_bytes_are_kv_2ltd(self):
        """Every stored slab holds K/V, layer and token on the declared axes."""
        caches = self._source_caches()
        stored, token_ids = self._store(caches)

        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(stored) == set(chunk_keys), "one object per chunk, no _L suffix"

        names = self._layer_names()
        for ci, base_key in enumerate(chunk_keys):
            slab = torch.frombuffer(stored[base_key], dtype=torch.float32).view(
                2, self.LAYERS, self.CHUNK, self.HIDDEN
            )
            for layer_idx, name in enumerate(names):
                cache = caches[name]
                for ti in range(self.CHUNK):
                    block, offset = divmod(ci * self.CHUNK + ti, self.BLOCK)
                    for kv in (0, 1):
                        torch.testing.assert_close(
                            slab[kv, layer_idx, ti],
                            cache[block, kv, offset].reshape(self.HIDDEN),
                        )

    def test_roundtrip_restores_every_layer(self):
        """A second engine reading the same pool rebuilds every layer exactly."""
        src = self._source_caches()
        stored, token_ids = self._store(src)
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)

        dst = {name: torch.zeros_like(tensor) for name, tensor in src.items()}
        reader = self._make_worker(dst)
        reader._handler = MagicMock()
        reader._handler.batch_retrieve.side_effect = lambda keys: [
            SimpleNamespace(view=memoryview(stored[key]), region_id=0, page_index=i)
            for i, key in enumerate(keys)
        ]
        forward_context = SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=tensor) for name, tensor in dst.items()
            },
            attn_metadata=make_flash_attn_metadata(),
        )

        reader.start_load_kv(
            forward_context,
            load_metadata(
                token_ids=token_ids,
                block_ids=list(range(self.NUM_BLOCKS)),
                num_matched_chunks=len(chunk_keys),
            ),
        )

        assert reader.get_finished_loading() == {"r1"}
        assert reader.take_failed_load_blocks() == set()
        for name in self._layer_names():
            torch.testing.assert_close(dst[name], src[name])

    def test_a_step_that_loads_stores_only_what_it_computes(self):
        """A sync load and the store of the chunks computed after it (#111)."""
        src = self._source_caches()
        stored, token_ids = self._store(src)
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        hit = 2
        loaded_tokens = hit * self.CHUNK

        dst = {name: torch.zeros_like(tensor) for name, tensor in src.items()}
        worker = self._make_worker(dst)
        new_objects = attach_capturing_handler(worker, capture=bytearray)
        worker._handler.batch_retrieve.side_effect = lambda keys: [
            SimpleNamespace(view=memoryview(stored[key]), region_id=0, page_index=i)
            for i, key in enumerate(keys)
        ]
        block_ids = list(range(self.NUM_BLOCKS))
        metadata = MaruConnectorMetadata(
            requests=[
                load_req_meta(
                    token_ids=token_ids,
                    block_ids=block_ids,
                    num_matched_chunks=hit,
                    async_load=False,
                ),
                store_req_meta(
                    token_ids=token_ids,
                    block_ids=block_ids,
                    num_computed_tokens=loaded_tokens,
                    num_scheduled_tokens=self.PROMPT - loaded_tokens,
                ),
            ]
        )
        forward_context = SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=tensor) for name, tensor in dst.items()
            },
            attn_metadata=make_flash_attn_metadata(),
        )

        worker.start_load_kv(forward_context, metadata)
        # The forward computes the tokens past the hit.
        for name in self._layer_names():
            dst[name][loaded_tokens // self.BLOCK :] = src[name][
                loaded_tokens // self.BLOCK :
            ]
        attn_metadata = make_flash_attn_metadata()
        for name in self._layer_names():
            worker.save_kv_layer(name, dst[name], attn_metadata, metadata)

        for name in self._layer_names():
            torch.testing.assert_close(dst[name], src[name])
        assert set(new_objects) == set(chunk_keys[hit:])
        for key in chunk_keys[hit:]:
            assert new_objects[key] == stored[key]

    def test_a_request_whose_load_fails_stores_nothing(self):
        """Its forward ran over blocks the load never filled (#111)."""
        src = self._source_caches()
        token_ids = list(range(self.PROMPT))
        other_ids = list(range(1000, 1000 + self.PROMPT))
        hit = 2
        loaded_tokens = hit * self.CHUNK
        worker = self._make_worker(src)
        new_objects = attach_capturing_handler(worker, capture=bytearray)
        # The hit was evicted after the scheduler looked it up.
        worker._handler.batch_retrieve.side_effect = lambda keys: [None] * len(keys)
        block_ids = list(range(self.NUM_BLOCKS))

        def store(req_id, tokens):
            return store_req_meta(
                token_ids=tokens,
                block_ids=block_ids,
                req_id=req_id,
                num_computed_tokens=loaded_tokens,
                num_scheduled_tokens=self.PROMPT - loaded_tokens,
            )

        def step(metadata):
            worker.handle_preemptions(metadata)
            worker.start_load_kv(forward_context, metadata)
            for name in self._layer_names():
                worker.save_kv_layer(name, src[name], attn_metadata, metadata)

        forward_context = SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=tensor) for name, tensor in src.items()
            },
            attn_metadata=make_flash_attn_metadata(),
        )
        attn_metadata = make_flash_attn_metadata()
        step(
            MaruConnectorMetadata(
                requests=[
                    load_req_meta(
                        token_ids=token_ids,
                        block_ids=block_ids,
                        num_matched_chunks=hit,
                        async_load=False,
                    ),
                    store("r1", token_ids),
                    store("r2", other_ids),
                ]
            )
        )
        other_keys = set(cxl_object_keys(other_ids, self.CHUNK)[hit:])
        assert set(new_objects) == other_keys

        # Nor in its later steps, until it finishes.
        step(MaruConnectorMetadata(requests=[store("r1", token_ids)]))
        assert set(new_objects) == other_keys
        step(MaruConnectorMetadata(finished_req_ids={"r1"}))
        assert not worker._unsound_kv_req_ids

    def test_an_async_load_failing_on_the_loader_thread_still_stores(self):
        """A failed batch of an async load does not stop storing its request."""
        worker = self._make_worker(self._source_caches())
        part = load_req_meta(
            token_ids=list(range(self.PROMPT)),
            block_ids=list(range(self.NUM_BLOCKS)),
            num_matched_chunks=2,
            async_load=False,
        )
        worker._inflight_async_load_req_ids.add(part.req_id)
        worker._fail_load(part, RuntimeError("copy failed"))
        assert worker.take_failed_load_blocks()
        assert not worker._unsound_kv_req_ids


# =============================================================================
# Packed store -> load round trip through the fused kernel (GPU)
# =============================================================================


class _HostPool:
    """Handler stand-in with a repeating pattern of pinned/pageable pages.

    Pageable pages model a CXL region whose CUDA registration failed. A
    stored key keeps the same bytes for the reader rather than copying them,
    which is also what the shared pool does.
    """

    def __init__(self, pinning=(True,)):
        self.objects: dict = {}
        self._live: list = []
        self._pinning = pinning

    def alloc(self, nbytes: int):
        pinned = self._pinning[len(self._live) % len(self._pinning)]
        backing = torch.empty(nbytes, dtype=torch.uint8, pin_memory=pinned)
        self._live.append(backing)
        return SimpleNamespace(buf=memoryview(backing.numpy()), backing=backing)

    def batch_store(self, keys, handles):
        for key, handle in zip(keys, handles, strict=True):
            self.objects[key] = handle
        return [True] * len(keys)

    def batch_retrieve(self, keys):
        return [
            SimpleNamespace(view=self.objects[key].buf, region_id=0, page_index=i)
            if key in self.objects
            else None
            for i, key in enumerate(keys)
        ]

    def attach(self, worker) -> None:
        handler = MagicMock()
        handler.alloc.side_effect = self.alloc
        handler.batch_store.side_effect = self.batch_store
        handler.batch_retrieve.side_effect = self.batch_retrieve
        worker._handler = handler


@pytest.mark.skipif(not torch.cuda.is_available(), reason="fused kernel needs CUDA")
class TestPackedKernelRoundtripGPU:
    """The packed loop on the two paths a CPU test cannot reach.

    The store side has two fused-kernel variants. The default writes the paged
    cache straight into the page-locked pool; ``maru_async_store`` gathers into
    a GPU staging slab first and copies that down. Both declare the same
    ``[2, num_layers, chunk_tokens, hidden]`` object, so a reader must not be
    able to tell which one produced it, and both must agree byte for byte.

    No CXL device is involved: page-locked host memory stands in for the
    mapping, which is what the kernel addresses either way.
    """

    BLOCK, CHUNK, PROMPT = 8, 8, 64
    LAYERS, HEADS, HEAD_SIZE = 3, 2, 8
    NUM_BLOCKS = PROMPT // BLOCK
    HIDDEN = HEADS * HEAD_SIZE

    @pytest.fixture(autouse=True)
    def _require_kv_ops(self):
        import maru_kv_ops

        if not maru_kv_ops.is_available():
            pytest.skip(f"fused kernel unavailable: {maru_kv_ops.import_error()}")

    def _layer_names(self):
        return [f"model.layers.{i}.self_attn" for i in range(self.LAYERS)]

    def _source_caches(self):
        """One distinct CUDA cache per layer at the vLLM 0.23 shape."""
        shape = (self.NUM_BLOCKS, 2, self.BLOCK, self.HEADS, self.HEAD_SIZE)
        numel = self.NUM_BLOCKS * 2 * self.BLOCK * self.HEADS * self.HEAD_SIZE
        return {
            name: (idx * 10_000 + torch.arange(numel, dtype=torch.float32))
            .reshape(shape)
            .cuda()
            for idx, name in enumerate(self._layer_names())
        }

    def _make_worker(self, caches, extra_config=None):
        worker = make_worker(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config=extra_config,
            num_kv_heads=self.HEADS,
            head_size=self.HEAD_SIZE,
            # What vLLM 0.23-0.25 reports for this shape; the kernel format
            # depends on it.
            kv_cache_layout="NHD",
        )
        worker._kv_caches = caches
        worker._num_layers = len(caches)
        worker._kv_layout = worker._resolve_kv_layout(caches)
        assert worker._kv_layout is not None, "layout must resolve"
        assert worker._kv_layout.format_name is not None, "kernel format required"
        return worker

    def _store(self, caches, *, write_behind: bool, pinning=(True,)):
        """Run one store step; return the pool and the prompt's token ids."""
        pool = _HostPool(pinning)
        worker = self._make_worker(
            caches, extra_config={"maru_async_store": True} if write_behind else None
        )
        pool.attach(worker)
        token_ids = list(range(self.PROMPT))
        metadata = store_metadata(
            token_ids=token_ids,
            block_ids=list(range(self.NUM_BLOCKS)),
            num_scheduled_tokens=self.PROMPT,
        )
        attn_metadata = make_flash_attn_metadata()
        for name in self._layer_names():
            worker.save_kv_layer(name, caches[name], attn_metadata, metadata)

        expected = self.PROMPT // self.CHUNK
        deadline = time.monotonic() + 30.0
        while (
            write_behind
            and len(pool.objects) < expected
            and time.monotonic() < deadline
        ):
            worker.get_finished_saving(set())
            time.sleep(0.01)
        assert len(pool.objects) == expected, (
            f"{len(pool.objects)} of {expected} chunks registered"
        )
        worker.shutdown()
        return pool, token_ids

    def _load(self, pool, token_ids, num_chunks, *, is_async=True):
        """Read the pool back into zeroed caches; return them."""
        src = self._source_caches()
        dst = {name: torch.zeros_like(tensor) for name, tensor in src.items()}
        reader = self._make_worker(dst)
        reader._handler = MagicMock()
        reader._handler.batch_retrieve.side_effect = pool.batch_retrieve
        forward_context = SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=tensor) for name, tensor in dst.items()
            },
            attn_metadata=make_flash_attn_metadata(),
        )
        reader.start_load_kv(
            forward_context,
            load_metadata(
                token_ids=token_ids,
                block_ids=list(range(self.NUM_BLOCKS)),
                num_matched_chunks=num_chunks,
                async_load=is_async,
            ),
        )
        if is_async:
            # On CUDA an async packed load always goes to the background
            # loader thread, so the request is reported on a later call.
            deadline = time.monotonic() + 30.0
            finished = None
            while finished is None and time.monotonic() < deadline:
                finished = reader.get_finished_loading()
                if finished is None:
                    time.sleep(0.01)
            assert finished == {"r1"}
        assert reader.take_failed_load_blocks() == set()
        reader.shutdown()
        return dst

    def _slab_bytes(self, pool, token_ids):
        keys = cxl_object_keys(token_ids, self.CHUNK)
        return [bytes(pool.objects[key].buf) for key in keys]

    @pytest.mark.parametrize(
        "pinning",
        [(True,), (False,), (True, False)],
        ids=["pinned", "pageable", "mixed"],
    )
    @pytest.mark.parametrize("write_behind", [False, True], ids=["direct", "staging"])
    def test_roundtrip_restores_every_layer(self, write_behind, pinning):
        """Either store variant round-trips every layer of every chunk exactly.

        The async load reads back slabs whose region may have failed CUDA
        registration, so every pin state must survive it too.
        """
        src = self._source_caches()
        pool, token_ids = self._store(src, write_behind=write_behind, pinning=pinning)
        dst = self._load(pool, token_ids, self.PROMPT // self.CHUNK)
        for name in self._layer_names():
            torch.testing.assert_close(dst[name], src[name])

    def test_staging_and_direct_stores_agree_byte_for_byte(self):
        """GPU staging must not change the stored object's arrangement."""
        caches = self._source_caches()
        direct, token_ids = self._store(caches, write_behind=False)
        staged, _ = self._store(caches, write_behind=True)
        assert self._slab_bytes(direct, token_ids) == self._slab_bytes(
            staged, token_ids
        )

    def test_slab_bytes_are_kv_2ltd(self):
        """The stored object holds K/V, layer and token on the declared axes."""
        caches = self._source_caches()
        pool, token_ids = self._store(caches, write_behind=False)

        names = self._layer_names()
        host = {name: tensor.cpu() for name, tensor in caches.items()}
        for ci, raw in enumerate(self._slab_bytes(pool, token_ids)):
            slab = torch.frombuffer(bytearray(raw), dtype=torch.float32).view(
                2, self.LAYERS, self.CHUNK, self.HIDDEN
            )
            for layer_idx, name in enumerate(names):
                for ti in range(self.CHUNK):
                    block, offset = divmod(ci * self.CHUNK + ti, self.BLOCK)
                    for kv in (0, 1):
                        torch.testing.assert_close(
                            slab[kv, layer_idx, ti],
                            host[name][block, kv, offset].reshape(self.HIDDEN),
                        )

    @pytest.mark.parametrize(
        "pinning",
        [(True,), (False,), (True, False)],
        ids=["pinned", "pageable", "mixed"],
    )
    def test_sync_roundtrip_with_pin_states(self, pinning, monkeypatch):
        """Failed pinning must preserve KV bytes without staging pinned pages."""
        import maru_kv_ops

        transfer = maru_kv_ops.multi_layer_kv_transfer
        calls = []

        def record_transfer(slab, ptrs, slots, device, pbs, direction, *args, **kwargs):
            calls.append((direction, slab.device.type, slab.data_ptr()))
            return transfer(slab, ptrs, slots, device, pbs, direction, *args, **kwargs)

        monkeypatch.setattr(maru_kv_ops, "multi_layer_kv_transfer", record_transfer)
        src = self._source_caches()
        pool, token_ids = self._store(src, write_behind=False, pinning=pinning)
        dst = self._load(pool, token_ids, self.PROMPT // self.CHUNK, is_async=False)
        for name in self._layer_names():
            torch.testing.assert_close(dst[name], src[name], rtol=0, atol=0)

        # Pinned pages still go straight to/from the kernel. Pageable pages
        # reach it through a device copy, one launch per chunk either way.
        # Pageable stores share one device slab, so staging does not grow
        # with the request.
        store_calls = [c for c in calls if c[0] == maru_kv_ops.TransferDirection.D2H]
        load_calls = [c for c in calls if c[0] == maru_kv_ops.TransferDirection.H2D]
        staging_ptrs = set()
        keys = cxl_object_keys(token_ids, self.CHUNK)
        assert len(store_calls) == len(load_calls) == len(keys)
        for key, store, load in zip(keys, store_calls, load_calls, strict=True):
            backing = pool.objects[key].backing
            if backing.is_pinned():
                assert store[1:] == ("cpu", backing.data_ptr())
                assert load[1:] == ("cpu", backing.data_ptr())
            else:
                assert store[1] == "cuda" and load[1] == "cuda"
                staging_ptrs.add(store[2])
        assert len(staging_ptrs) <= 1

    def test_sync_load_from_pageable_write_behind_store(self):
        """Exercise sync load independently of the direct store fallback."""
        import maru_kv_ops

        src = self._source_caches()
        pool, token_ids = self._store(src, write_behind=True, pinning=(False,))
        with patch.object(
            maru_kv_ops,
            "multi_layer_kv_transfer",
            wraps=maru_kv_ops.multi_layer_kv_transfer,
        ) as transfer:
            dst = self._load(pool, token_ids, self.PROMPT // self.CHUNK, is_async=False)
        for name in self._layer_names():
            torch.testing.assert_close(dst[name], src[name], rtol=0, atol=0)
        # Some GPUs can access pageable DRAM directly; even there, verify the
        # dispatch contract needed on GPUs/mappings that require registration.
        assert transfer.call_count == self.PROMPT // self.CHUNK
        for call in transfer.call_args_list:
            assert call.args[0].is_cuda


@pytest.mark.skipif(not torch.cuda.is_available(), reason="CUDA registration")
def test_registered_mapping_reports_pinned():
    """``is_pinned()`` must see a mapping registered the way DaxMapper does it.

    Packed transfers pick the direct kernel path from ``is_pinned()`` on a
    tensor aliasing the CXL mapping. The pools above are cudaHostAlloc memory,
    but production maps are registered with ``cudaHostRegister``. If torch
    stopped reporting those as pinned, every slab would silently take the
    staged path.
    """
    import ctypes
    import mmap

    from maru_handler.memory.mapper import _cuda_rc

    torch.cuda.init()
    nbytes = 1 << 20
    view = memoryview(mmap.mmap(-1, nbytes))
    slab = torch.frombuffer(view[4096 : 2 * 4096], dtype=torch.uint8)
    assert not slab.is_pinned()

    cudart = torch.cuda.cudart()
    addr = ctypes.addressof(ctypes.c_char.from_buffer(view))
    assert _cuda_rc(cudart.cudaHostRegister(addr, nbytes, 0)) == 0
    try:
        assert slab.is_pinned()
    finally:
        assert _cuda_rc(cudart.cudaHostUnregister(addr)) == 0
    assert not slab.is_pinned()


# =============================================================================
# build_connector_meta: store-side block accumulation across steps
# =============================================================================


class TestBuildConnectorMetaStoreAccumulation:
    CHUNK = 8

    def _make_scheduler(self):
        return make_scheduler(block_size=4, kv_chunk_tokens=self.CHUNK)

    @staticmethod
    def _output(new_reqs, cached, num_scheduled):
        return fake_scheduler_output(new_reqs, cached, num_scheduled)

    @staticmethod
    def _cached(req_ids, new_block_ids, num_computed, resumed=()):
        return fake_cached_reqs(req_ids, new_block_ids, num_computed, resumed)

    def test_continuation_meta_carries_accumulated_blocks(self):
        sched = self._make_scheduler()
        token_ids = list(range(64))

        new_req = fake_new_request_data(
            prompt_token_ids=token_ids, block_ids=[0, 1, 2, 3, 4]
        )
        meta1 = sched.build_connector_meta(
            self._output([new_req], self._cached([], [], []), {"r1": 20})
        )
        assert meta1.requests[0].block_ids == [0, 1, 2, 3, 4]

        meta2 = sched.build_connector_meta(
            self._output(
                [], self._cached(["r1"], [([5, 6, 7, 8, 9],)], [20]), {"r1": 20}
            )
        )
        req = meta2.requests[0]
        assert req.is_store
        assert req.block_ids == list(range(10))
        assert req.num_computed_tokens == 20
        assert req.num_scheduled_tokens == 20

        meta3 = sched.build_connector_meta(
            self._output(
                [],
                self._cached(["r1"], [(list(range(10, 16)),)], [40]),
                {"r1": 24},
            )
        )
        assert meta3.requests[0].block_ids == list(range(16))
        # 64 tokens complete -> tracking dropped
        assert "r1" not in sched._requests_need_store

    def test_continuation_step_without_new_blocks_still_stores(self):
        sched = self._make_scheduler()
        token_ids = list(range(64))
        new_req = fake_new_request_data(
            prompt_token_ids=token_ids, block_ids=list(range(15))
        )
        sched.build_connector_meta(
            self._output([new_req], self._cached([], [], []), {"r1": 58})
        )

        meta = sched.build_connector_meta(
            self._output([], self._cached(["r1"], [None], [58]), {"r1": 2})
        )
        assert len(meta.requests) == 1
        req = meta.requests[0]
        assert req.is_store
        assert req.block_ids == list(range(15))
        assert req.num_computed_tokens == 58

    def test_sync_load_stores_the_chunks_computed_after_it(self):
        """A request that loads a hit stores what it computes past it (#111)."""
        sched = self._make_scheduler()
        sched._count_matched_chunks = lambda tokens, keys=None: 2
        token_ids = list(range(64))
        request = SimpleNamespace(request_id="r1", prompt_token_ids=token_ids)
        assert sched.get_num_new_matched_tokens(request, 0) == (16, False)
        sched.update_state_after_alloc(request, MagicMock(), 16)
        new_req = fake_new_request_data(token_ids, list(range(10)))
        new_req.num_computed_tokens = 16

        meta = sched.build_connector_meta(
            self._output([new_req], self._cached([], [], []), {"r1": 24})
        )
        load, store = meta.requests
        assert not load.is_store and load.num_matched_chunks == 2
        assert store.is_store
        assert (store.num_computed_tokens, store.num_scheduled_tokens) == (16, 24)
        assert store.block_ids == list(range(10))
        assert store.store_start_token == 16

        # Later chunked-prefill steps store the rest of the prompt.
        meta = sched.build_connector_meta(
            self._output(
                [], self._cached(["r1"], [(list(range(10, 16)),)], [40]), {"r1": 24}
            )
        )
        (store,) = meta.requests
        assert store.is_store and store.block_ids == list(range(16))
        # Write-behind stores from the first chunk the request computed.
        assert store.store_start_token == 16
        assert "r1" not in sched._requests_need_store

    def _preempt_mid_prefill(self, sched, token_ids):
        """Run r1's first prefill step over 20 tokens, then preempt it."""
        new_req = fake_new_request_data(token_ids, list(range(5)))
        sched.build_connector_meta(
            self._output([new_req], self._cached([], [], []), {"r1": 20})
        )
        preempted = self._output([], self._cached([], [], []), {})
        preempted.preempted_req_ids = {"r1"}
        assert sched.build_connector_meta(preempted).requests == []

    def test_a_request_preempted_mid_prefill_stores_on_when_it_resumes(self):
        """The V1 model runner sends it back as a resumed cached request (#111)."""
        sched = self._make_scheduler()
        token_ids = list(range(64))
        self._preempt_mid_prefill(sched, token_ids)

        # vLLM's prefix cache covers its first 8 tokens; its blocks are new.
        meta = sched.build_connector_meta(
            self._output(
                [],
                self._cached(["r1"], [(list(range(20, 30)),)], [8], resumed=["r1"]),
                {"r1": 32},
            )
        )
        (store,) = meta.requests
        assert store.is_store and store.token_ids == token_ids
        assert store.block_ids == list(range(20, 30))
        assert (store.num_computed_tokens, store.num_scheduled_tokens) == (8, 32)
        # Write-behind has not stored what it computed before the preemption.
        assert store.store_start_token == 0

        meta = sched.build_connector_meta(
            self._output(
                [], self._cached(["r1"], [(list(range(30, 36)),)], [40]), {"r1": 24}
            )
        )
        (store,) = meta.requests
        assert store.block_ids == list(range(20, 36))
        assert store.store_start_token == 0
        assert "r1" not in sched._requests_need_store

    def test_a_request_resumed_as_a_new_request_drops_its_old_entry(self):
        """The V2 model runner sends a resumed request as a new request."""
        sched = self._make_scheduler()
        token_ids = list(range(64))
        self._preempt_mid_prefill(sched, token_ids)

        resumed = fake_new_request_data(token_ids, list(range(20, 36)))
        resumed.num_computed_tokens = 8
        meta = sched.build_connector_meta(
            self._output([resumed], self._cached([], [], []), {"r1": 56})
        )
        (store,) = meta.requests
        assert store.block_ids == list(range(20, 36))
        assert (store.num_computed_tokens, store.store_start_token) == (8, 0)
        assert "r1" not in sched._requests_need_store

    def test_a_preempted_request_that_finishes_drops_its_entry(self):
        sched = self._make_scheduler()
        self._preempt_mid_prefill(sched, list(range(64)))
        finished = self._output([], self._cached([], [], []), {})
        finished.finished_req_ids = {"r1"}
        sched.build_connector_meta(finished)
        assert "r1" not in sched._requests_need_store

    def test_resumed_load_stores_the_chunks_computed_after_it(self):
        sched = self._make_scheduler()
        token_ids = list(range(64))
        request = SimpleNamespace(
            request_id="r1", prompt_token_ids=token_ids, all_token_ids=token_ids
        )
        sched.update_state_after_alloc(request, MagicMock(), 16)

        meta = sched.build_connector_meta(
            self._output(
                [],
                self._cached(["r1"], [(list(range(10)),)], [16], resumed=["r1"]),
                {"r1": 24},
            )
        )
        load, store = meta.requests
        assert not load.is_store
        assert store.is_store and store.token_ids == token_ids
        assert store.block_ids == list(range(10))
        assert (store.num_computed_tokens, store.num_scheduled_tokens) == (16, 24)
        assert "r1" in sched._requests_need_store

    def test_preempted_ids_are_forwarded_for_store_stream_safety(self):
        sched = self._make_scheduler()
        output = self._output([], self._cached([], [], []), {})
        output.preempted_req_ids = {"preempted-1", "preempted-2"}

        meta = sched.build_connector_meta(output)

        assert meta.preempted_req_ids == {"preempted-1", "preempted-2"}

    @pytest.mark.parametrize("enabled", [False, True])
    def test_request_finished_transfers_block_ownership_only_for_write_behind(
        self, enabled
    ):
        sched = make_scheduler(
            block_size=4,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_enable_write_behind": enabled},
        )

        owns_blocks, params = sched.request_finished(MagicMock(), [1, 2])

        assert owns_blocks is enabled
        assert params is None


class TestSyncPartialHitStoresComputedChunks:
    """A request that loads its leading chunks stores only what it computes.

    From #100. A fully cached prompt holds one block back for vLLM to
    compute, inside a chunk Maru already has, so that chunk is not stored.
    """

    CHUNK = 8
    BLOCK = 4

    def _scheduler_with_load(self, num_tokens, cached_chunks, num_computed=0):
        sched = make_scheduler(
            block_size=self.BLOCK, kv_chunk_tokens=self.CHUNK, extra_config={}
        )
        sched._handler = MagicMock()
        total_chunks = num_tokens // self.CHUNK
        sched._handler.batch_exists.return_value = [True] * cached_chunks + [False] * (
            total_chunks - cached_chunks
        )
        request = SimpleNamespace(
            request_id="r1",
            prompt_token_ids=list(range(num_tokens)),
            all_token_ids=list(range(num_tokens)),
        )
        matched, load_async = sched.get_num_new_matched_tokens(request, num_computed)
        assert load_async is False
        blocks = MagicMock()
        blocks.get_block_ids.return_value = (list(range(num_tokens // self.BLOCK)),)
        sched.update_state_after_alloc(request, blocks, matched)
        return sched, num_computed + matched

    def _new_req(self, num_tokens, num_computed):
        return fake_new_request_data(
            prompt_token_ids=list(range(num_tokens)),
            block_ids=list(range(-(-num_tokens // self.BLOCK))),
            num_computed_tokens=num_computed,
        )

    def test_full_hit_held_back_block_stores_nothing(self):
        # 40 tokens = exactly 5 chunks, all cached: one block is held back for
        # the engine to compute. Every chunk already exists, so no store.
        sched, computed = self._scheduler_with_load(40, cached_chunks=5)
        assert computed == 36
        meta = sched.build_connector_meta(
            fake_scheduler_output([self._new_req(40, computed)], None, {"r1": 4})
        )
        assert [r.is_store for r in meta.requests] == [False]

    def test_full_hit_resumed_with_a_load_stores_nothing(self):
        """The same full hit, loaded when the request resumes (V1 runner)."""
        sched, computed = self._scheduler_with_load(40, cached_chunks=5)
        meta = sched.build_connector_meta(
            fake_scheduler_output(
                [],
                fake_cached_reqs(["r1"], [(list(range(10)),)], [computed], ["r1"]),
                {"r1": 4},
            )
        )
        assert [r.is_store for r in meta.requests] == [False]

    def test_stores_start_at_store_start_token(self):
        """The per-step stores skip the chunk the held-back block is in."""
        meta = store_req_meta(
            token_ids=list(range(40)),
            block_ids=list(range(10)),
            num_computed_tokens=36,
            num_scheduled_tokens=4,
        )
        assert list(_step_chunks(meta, self.CHUNK, 5)) == [4]
        meta.store_start_token = 40
        assert list(_step_chunks(meta, self.CHUNK, 5)) == []


class TestStoreStartsPastTheHit:
    """A request stores none of the chunks its lookup found in Maru.

    Each case drives one request (8-token chunks, 4-token blocks) through the
    scheduler as vLLM does: lookup, allocation, the async load when
    ``maru_async_load`` is on, and prefill steps, with a preemption and a
    resume where the case needs one. The V1 model runner sends a resumed
    request as a cached one ("resumed"), the V2 runner as a new one ("new").
    """

    CHUNK = 8
    BLOCK = 4

    def _scheduler(self, async_load=False):
        sched = make_scheduler(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_async_load": async_load},
        )
        sched._handler = MagicMock()
        return sched

    def _admit(self, sched, tokens, cached_chunks, local=0):
        """Look the request up and allocate it; return its computed tokens.

        Maru holds the prompt's first ``cached_chunks`` chunks and vLLM's own
        prefix cache its first ``local`` tokens. An async load completes.
        """
        sched._known_keys.clear()
        sched._handler.batch_exists.side_effect = lambda keys: [
            i < cached_chunks for i in range(len(keys))
        ]
        request = SimpleNamespace(
            request_id="r1",
            prompt_token_ids=list(range(tokens)),
            all_token_ids=list(range(tokens)),
        )
        matched, is_async = sched.get_num_new_matched_tokens(request, local)
        blocks = MagicMock()
        blocks.get_block_ids.return_value = (self._blocks(tokens),)
        sched.update_state_after_alloc(request, blocks, matched)
        if is_async and matched:
            sched.build_connector_meta(fake_scheduler_output([], None, {}))
            sched.update_state_after_alloc(request, blocks, 0)
        return local + matched

    def _blocks(self, tokens):
        return list(range(-(-tokens // self.BLOCK)))

    def _step(self, sched, tokens, computed, scheduled, how):
        """Schedule one step; return its store entries.

        ``how``: "new" (a new request, or a resume the V2 runner sends),
        "resumed" (a resume the V1 runner sends) or "cached" (a later step).
        """
        prompt = list(range(tokens))
        if how == "new":
            new = fake_new_request_data(
                prompt, self._blocks(tokens), num_computed_tokens=computed
            )
            output = fake_scheduler_output([new], None, {"r1": scheduled})
        else:
            resumed = how == "resumed"
            cached = fake_cached_reqs(
                ["r1"],
                [(self._blocks(tokens),) if resumed else None],
                [computed],
                ["r1"] if resumed else [],
            )
            output = fake_scheduler_output([], cached, {"r1": scheduled})
        meta = sched.build_connector_meta(output)
        return [r for r in meta.requests if r.is_store]

    def _preempt(self, sched):
        output = fake_scheduler_output([], None, {})
        output.preempted_req_ids = {"r1"}
        sched.build_connector_meta(output)

    def test_an_async_full_hit_stores_nothing(self):
        sched = self._scheduler(async_load=True)
        computed = self._admit(sched, 40, cached_chunks=5)
        assert computed == 36
        assert self._step(sched, 40, computed, 4, "new") == []

    def test_a_hit_vllm_prefix_cache_covers_stores_nothing(self):
        """Nothing loads, but the chunk the held-back block is in is in Maru."""
        sched = self._scheduler()
        computed = self._admit(sched, 40, cached_chunks=5, local=36)
        assert computed == 36
        assert self._step(sched, 40, computed, 4, "new") == []

    @pytest.mark.parametrize("how", ["resumed", "new"])
    @pytest.mark.parametrize("async_load", [False, True], ids=["sync", "async"])
    def test_a_full_hit_after_a_preemption_stores_nothing(self, async_load, how):
        """The start kept from before the preemption stays past the hit."""
        sched = self._scheduler(async_load)
        self._step(sched, 40, self._admit(sched, 40, 0), 8, "new")
        self._preempt(sched)
        computed = self._admit(sched, 40, cached_chunks=5)
        assert computed == 36
        assert self._step(sched, 40, computed, 4, how) == []

    @pytest.mark.parametrize("how", ["resumed", "new"])
    @pytest.mark.parametrize("async_load", [False, True], ids=["sync", "async"])
    def test_a_partial_hit_after_a_preemption_stores_from_its_end(
        self, async_load, how
    ):
        """Write-behind starts here: it must not copy the loaded chunks again."""
        sched = self._scheduler(async_load)
        self._step(sched, 40, self._admit(sched, 40, 0), 8, "new")
        self._preempt(sched)
        computed = self._admit(sched, 40, cached_chunks=2)
        assert computed == 16
        (store,) = self._step(sched, 40, computed, 24, how)
        assert store.store_start_token == 16

    def test_a_failed_async_load_stores_what_it_computes(self):
        """vLLM recomputes the request, and the chunks it lost may be gone."""
        sched = self._scheduler(async_load=True)
        assert self._admit(sched, 40, cached_chunks=3) == 24
        # The load failed: the request computes from its own prefix cache.
        (store,) = self._step(sched, 40, 0, 40, "new")
        assert store.store_start_token == 0

    def test_a_request_preempted_in_its_prompt_tail_stores_on(self):
        """It may compute chunks it once had from vLLM's prefix cache.

        20 tokens: 2 full chunks and a 4-token tail. vLLM's prefix cache
        covers chunk 0 at first; after the preemption it does not.
        """
        sched = self._scheduler()
        computed = self._admit(sched, 20, cached_chunks=0, local=8)
        assert computed == 8
        (store,) = self._step(sched, 20, 8, 8, "new")
        # The prefix-cached chunk is not in Maru; store it with the new one.
        assert list(_step_chunks(store, self.CHUNK, 2)) == [0, 1]
        # Every full chunk is in: the tail stores nothing, but stays tracked.
        assert self._step(sched, 20, 16, 2, "cached") == []
        assert "r1" in sched._requests_need_store
        self._preempt(sched)
        assert self._admit(sched, 20, cached_chunks=0) == 0
        (store,) = self._step(sched, 20, 0, 20, "resumed")
        assert list(_step_chunks(store, self.CHUNK, 2)) == [0, 1]
        assert "r1" not in sched._requests_need_store


# =============================================================================
# Requests whose KV depends on more than their token ids (CXL backend)
# =============================================================================


class TestUncacheableRequests:
    """Images, LoRA, cache salts and prompt embeddings skip Maru (#116)."""

    CHUNK = 8
    EXTRA = {
        "mm_features": [object()],
        "lora_request": object(),
        "cache_salt": "tenant-a",
        "prompt_embeds": torch.ones(2, 2),
    }

    def _scheduler(self, extra_config=None):
        sched = make_scheduler(
            block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=extra_config
        )
        sched._handler = MagicMock()
        sched._handler.batch_exists.return_value = [True] * 8
        return sched

    @staticmethod
    def _request(req_id, **extra):
        return SimpleNamespace(
            request_id=req_id, prompt_token_ids=list(range(70)), **extra
        )

    def _new_req(self, field, req_id="r1"):
        """vLLM's NewRequestData: it carries no cache_salt."""
        new_req = fake_new_request_data(list(range(70)), list(range(18)), req_id)
        if field != "cache_salt":
            setattr(new_req, field, self.EXTRA[field])
        return new_req

    @staticmethod
    def _meta(sched, new_reqs=(), cached=None, scheduled=None, preempted=()):
        output = fake_scheduler_output(
            list(new_reqs),
            cached or fake_cached_reqs([], [], []),
            {"r1": 20} if scheduled is None else scheduled,
        )
        output.preempted_req_ids = set(preempted)
        return sched.build_connector_meta(output)

    @pytest.mark.parametrize("async_load", [False, True])
    @pytest.mark.parametrize("field", list(EXTRA))
    def test_neither_loads_nor_stores(self, field, async_load):
        sched = self._scheduler({"maru_async_load": async_load})

        matched, load_async = sched.get_num_new_matched_tokens(
            self._request("r1", **{field: self.EXTRA[field]}), 0
        )

        assert (matched, load_async) == (0, False)
        sched._handler.batch_exists.assert_not_called()
        # The cache_salt case is skipped by the id recorded when matching.
        meta = self._meta(sched, [self._new_req(field)])
        assert meta.requests == []
        assert "r1" not in sched._requests_need_store
        # Nor does a later chunked-prefill step store it.
        meta = self._meta(sched, cached=fake_cached_reqs(["r1"], [None], [20]))
        assert meta.requests == []

    def test_a_request_never_matched_is_skipped_by_its_inputs(self):
        sched = self._scheduler()

        meta = self._meta(sched, [self._new_req("mm_features")])

        assert meta.requests == []

    def test_a_resumed_request_is_skipped_again(self):
        """Preemption forgets the id; vLLM matches the request again on resume."""
        sched = self._scheduler()
        request = self._request("r1", cache_salt="tenant-a")
        sched.get_num_new_matched_tokens(request, 0)
        self._meta(sched, [self._new_req("cache_salt")])

        self._meta(sched, scheduled={}, preempted={"r1"})
        assert "r1" not in sched._bypass_requests

        assert sched.get_num_new_matched_tokens(request, 0) == (0, False)
        assert self._meta(sched, [self._new_req("cache_salt")]).requests == []

    @pytest.mark.parametrize("write_behind", [False, True])
    def test_a_skipped_request_finishes_once(self, tmp_path, write_behind):
        """With write-behind, vLLM keeps a finished request's blocks until the
        worker reports it; the report must come exactly once, after vLLM still
        tracks the request (its ``req_id in self.requests`` assertion)."""
        from vllm.sampling_params import SamplingParams
        from vllm.v1.outputs import KVConnectorOutput
        from vllm.v1.request import Request, RequestStatus

        from maru_vllm.connector import MaruKVConnector

        config = {"maru_async_store": write_behind}
        engine = make_vllm_scheduler(tmp_path, 4, 8, config)
        sched = engine.connector._scheduler
        worker = make_worker(4, 8, config)
        facade = SimpleNamespace(_worker=worker, _scheduler=sched)
        pool = engine.kv_cache_manager.block_pool
        free_blocks = pool.get_num_free_blocks()

        request = Request(
            "r1",
            list(range(8)),
            SamplingParams(max_tokens=1),
            None,
            cache_salt="tenant-a",
        )
        engine.add_request(request)
        engine.schedule()
        assert "r1" in sched._bypass_requests

        def consume(result):
            sending, recving = result
            engine._update_from_kv_xfer_finished(
                KVConnectorOutput(finished_sending=sending, finished_recving=recving)
            )

        engine.finish_requests("r1", RequestStatus.FINISHED_ABORTED)
        output = engine.schedule()
        worker.handle_preemptions(output.kv_connector_metadata)
        consume(MaruKVConnector.get_finished(facade, output.finished_req_ids))
        consume(MaruKVConnector.get_finished(facade, set()))
        assert not engine.requests
        assert pool.get_num_free_blocks() == free_blocks

    def test_text_requests_still_load_and_store(self):
        sched = self._scheduler()

        matched, _ = sched.get_num_new_matched_tokens(
            self._request("r1", mm_features=[], lora_request=None), 0
        )
        assert matched == 64

        new_req = fake_new_request_data(list(range(70)), list(range(18)), "r2")
        meta = self._meta(sched, [new_req], scheduled={"r2": 20})
        assert [r.req_id for r in meta.requests] == ["r2"]
        assert meta.requests[0].is_store


# =============================================================================
# Async (between-step) loading
# =============================================================================


class TestAsyncLoading:
    CHUNK = 8

    def _make_scheduler(self, is_async=True, layerwise_overlap=False):
        sched = make_scheduler(
            block_size=4,
            kv_chunk_tokens=self.CHUNK,
            extra_config={
                "maru_enable_deferred_loading": is_async,
                "maru_enable_layerwise_overlap": layerwise_overlap,
            },
        )
        sched._handler = MagicMock()
        return sched

    def _request(self, num_tokens=64):
        return SimpleNamespace(
            request_id="r1", prompt_token_ids=list(range(num_tokens))
        )

    def test_matched_tokens_reported_async(self):
        # 70 tokens is eight full chunks plus a remainder, so every cached
        # chunk is reportable. An exact-multiple prompt is a different case:
        # one token is held back so the engine still has work, which
        # TestFullPromptHitLeavesWorkForTheEngine covers.
        sched = self._make_scheduler()
        sched._handler.batch_exists.return_value = [True] * 8
        matched, load_async = sched.get_num_new_matched_tokens(self._request(70), 0)
        assert matched == 64 and load_async is True

    def test_sync_mode_reports_sync(self):
        sched = self._make_scheduler(is_async=False)
        sched._handler.batch_exists.return_value = [True] * 8
        _, load_async = sched.get_num_new_matched_tokens(self._request(), 0)
        assert load_async is False

    def test_async_load_meta_emitted_once_with_alloc_blocks(self):
        sched = self._make_scheduler()
        sched._handler.batch_exists.return_value = [True] * 8
        request = self._request()
        sched.get_num_new_matched_tokens(request, 0)

        blocks = MagicMock()
        blocks.get_block_ids.return_value = ([3, 4, 5],)
        sched.update_state_after_alloc(request, blocks, 64)

        out = fake_scheduler_output()
        meta = sched.build_connector_meta(out)
        assert len(meta.requests) == 1
        req = meta.requests[0]
        assert req.async_load and not req.is_store
        assert req.block_ids == [3, 4, 5]
        assert req.num_matched_chunks == 8
        # Emitted exactly once
        assert sched.build_connector_meta(out).requests == []

    def test_second_alloc_call_after_load_is_ignored(self):
        sched = self._make_scheduler()
        sched.update_state_after_alloc(self._request(), MagicMock(), 0)
        assert sched._pending_async_loads == {}

    def test_second_alloc_activates_layerwise_load_once(self):
        sched = self._make_scheduler(layerwise_overlap=True)
        request = self._request()
        sched._last_match_result[request.request_id] = 8
        blocks = MagicMock()
        blocks.get_block_ids.return_value = ([3, 4, 5],)
        sched.update_state_after_alloc(request, blocks, 64)

        empty = fake_scheduler_output()
        first = sched.build_connector_meta(empty)
        assert first.requests[0].async_load
        assert first.requests[0].layerwise_load
        assert first.layerwise_load_req_ids == set()

        sched.update_state_after_alloc(request, MagicMock(), 0)
        resumed = fake_new_request_data(
            prompt_token_ids=request.prompt_token_ids, block_ids=[3, 4, 5]
        )
        output = fake_scheduler_output(
            [resumed], empty.scheduled_cached_reqs, {"r1": 1}
        )

        second = sched.build_connector_meta(output)
        assert second.layerwise_load_req_ids == {"r1"}
        assert sched.build_connector_meta(empty).layerwise_load_req_ids == set()

    def test_every_request_in_a_concurrent_batch_takes_the_layerwise_path(self):
        """Request count no longer gates the path.

        The transfers are serialised on one stream, so each request's own
        layers arrive faster than its attention consumes them however many
        requests are loading at once.
        """
        sched = self._make_scheduler(layerwise_overlap=True)
        for req_id in ("r1", "r2"):
            request = SimpleNamespace(
                request_id=req_id,
                prompt_token_ids=list(range(64)),
            )
            sched._last_match_result[req_id] = 8
            blocks = MagicMock()
            blocks.get_block_ids.return_value = ([3, 4, 5],)
            sched.update_state_after_alloc(request, blocks, 64)

        output = fake_scheduler_output()
        metadata = sched.build_connector_meta(output)

        assert len(metadata.requests) == 2
        assert all(request.layerwise_load for request in metadata.requests)
        assert sched._async_layerwise_waiting == {"r1", "r2"}

    def test_overlap_off_keeps_every_request_on_the_whole_request_path(self):
        sched = self._make_scheduler(layerwise_overlap=False)
        for req_id in ("r1", "r2"):
            request = SimpleNamespace(
                request_id=req_id,
                prompt_token_ids=list(range(64)),
            )
            sched._last_match_result[req_id] = 8
            blocks = MagicMock()
            blocks.get_block_ids.return_value = ([3, 4, 5],)
            sched.update_state_after_alloc(request, blocks, 64)

        metadata = sched.build_connector_meta(fake_scheduler_output())

        assert not any(request.layerwise_load for request in metadata.requests)
        assert sched._async_layerwise_waiting == set()

    def test_staggered_admission_tracks_live_async_load_requests(self):
        sched = self._make_scheduler(layerwise_overlap=True)
        output = fake_scheduler_output()

        first_request = self._request()
        sched._last_match_result[first_request.request_id] = 8
        first_blocks = MagicMock()
        first_blocks.get_block_ids.return_value = ([3, 4, 5],)
        sched.update_state_after_alloc(first_request, first_blocks, 64)
        first = sched.build_connector_meta(output)
        assert first.requests[0].layerwise_load

        second_request = SimpleNamespace(
            request_id="r2",
            prompt_token_ids=list(range(64)),
        )
        sched._last_match_result[second_request.request_id] = 8
        second_blocks = MagicMock()
        second_blocks.get_block_ids.return_value = ([6, 7, 8],)
        sched.update_state_after_alloc(second_request, second_blocks, 64)
        second = sched.build_connector_meta(output)

        assert second.requests[0].layerwise_load
        assert sched._active_async_load_req_ids == {"r1", "r2"}

        finished = SimpleNamespace(**vars(output))
        finished.finished_req_ids = {"r1"}
        sched.build_connector_meta(finished)
        assert sched._active_async_load_req_ids == {"r2"}

    def test_failed_async_load_reports_blocks_and_completion(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=self.CHUNK)
        meta = load_req_meta(
            token_ids=list(range(64)),
            block_ids=[7, 8, 9],
            num_matched_chunks=8,
        )
        worker._handle_unavailable_kv(meta)
        assert worker.get_finished_loading() == {"r1"}
        assert worker.get_finished_loading() is None
        assert worker.take_failed_load_blocks() == {7, 8, 9}
        assert worker.take_failed_load_blocks() == set()

    def test_cpu_async_load_completes_synchronously(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=self.CHUNK)
        kv = torch.zeros(2, 16, 4, 1)
        chunk_bytes = 2 * self.CHUNK * 4  # K/V x tokens x fp32
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray([layer + 1] * chunk_bytes)),
                region_id=0,
                page_index=i,
            )
            for layer in range(1)
            for i in range(8)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos
        worker._num_layers = 1

        layer = SimpleNamespace(kv_cache=kv)
        fwd = SimpleNamespace(no_compile_layers={"l0": layer}, attn_metadata=None)
        metadata = load_metadata(
            token_ids=list(range(64)),
            block_ids=list(range(16)),
            num_matched_chunks=8,
        )
        worker.start_load_kv(fwd, metadata)
        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == set()
        assert kv.abs().sum() > 0  # KV was actually injected

    def test_load_failure_recomputes_instead_of_raising(self):
        """An inject refusal during load must never escape start_load_kv.

        vLLM calls start_load_kv outside its own try, so a raise here kills
        the engine. The request's blocks must go through the failed-blocks
        path (get_block_ids_with_load_errors) so vLLM recomputes them, and
        the request must still resume via get_finished_loading.
        """
        worker = make_worker(block_size=4, kv_chunk_tokens=self.CHUNK)
        chunk_bytes = 2 * self.CHUNK * 4
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray(chunk_bytes)), region_id=0, page_index=i
            )
            for i in range(8)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos
        worker._num_layers = 1

        bad_cache = torch.zeros(3, 5)  # unrecognizable layout: inject refuses
        fwd = SimpleNamespace(
            no_compile_layers={"l0": SimpleNamespace(kv_cache=bad_cache)},
            attn_metadata=None,
        )
        metadata = load_metadata(
            token_ids=list(range(64)),
            block_ids=list(range(16)),
            num_matched_chunks=8,
        )

        worker.start_load_kv(fwd, metadata)  # must not raise
        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))


class TestAsyncPackedLoad:
    """Truly asynchronous loads: retrieve + H2D run on the loader thread."""

    CHUNK = 8

    def _make_worker(self):
        return make_worker(block_size=4, kv_chunk_tokens=self.CHUNK)

    def _async_load_meta(self):
        return load_req_meta(
            token_ids=list(range(64)),
            block_ids=list(range(16)),
            num_matched_chunks=8,
        )

    def _poll_finished(self, worker, timeout_s=5.0):
        import time as _time

        deadline = _time.monotonic() + timeout_s
        done: set = set()
        while _time.monotonic() < deadline:
            finished = worker.get_finished_loading()
            if finished:
                done |= finished
                return done
            _time.sleep(0.01)
        return done

    def test_submit_refused_without_registered_caches(self):
        worker = self._make_worker()
        assert worker._try_submit_async_load(self._async_load_meta()) is False

    def test_submit_refused_on_cpu_caches(self):
        worker = self._make_worker()
        worker._kv_caches = {"l0": torch.zeros(2, 16, 4, 1)}
        worker._num_layers = 1
        assert worker._try_submit_async_load(self._async_load_meta()) is False

    def test_layerwise_mode_background_job_stops_after_retrieve(self):
        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=self.CHUNK,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        )
        worker._num_layers = 1
        slab_bytes = 2 * self.CHUNK * 4
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray([i + 1] * slab_bytes)),
                region_id=0,
                page_index=i,
            )
            for i in range(8)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos
        meta = self._async_load_meta()
        meta.layerwise_load = True

        worker._async_load_job(
            meta,
            [("l0", torch.zeros(2, 16, 4, 1), 0)],
            torch.device("cpu"),
        )

        assert worker.get_finished_loading() == {"r1"}
        retained = worker._async_layerwise_loads["r1"]
        assert retained[0] is meta
        assert retained[3] == infos
        assert worker._async_load_events == {}

    def test_layerwise_activation_cpu_fallback_preserves_chunkwise_layout(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        source = torch.arange(2 * 2 * 4, dtype=torch.float32).view(2, 2, 4, 1)
        info = SimpleNamespace(
            view=memoryview(bytearray(source.numpy().tobytes())),
            region_id=0,
            page_index=0,
        )
        meta = self._async_load_meta()
        meta.num_matched_chunks = 1
        meta.block_ids = [0]
        worker._async_layerwise_loads["r1"] = (
            meta,
            1,
            torch.arange(4),
            [info],
        )
        kv0 = torch.zeros(2, 1, 4, 1)
        kv1 = torch.zeros_like(kv0)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        torch.testing.assert_close(kv0, source[:, 0].view_as(kv0))
        torch.testing.assert_close(kv1, source[:, 1].view_as(kv1))
        assert worker._async_layerwise_loads == {}
        assert worker._layer_load_events == {}

    def test_a_failed_layerwise_activation_stops_its_request_storing(self):
        """The resumed forward computes over what the activation left unfilled."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        meta = self._async_load_meta()
        meta.num_matched_chunks = 1
        meta.block_ids = [0]
        # Too short for a chunk slab: the copy into the layers fails.
        info = SimpleNamespace(view=memoryview(bytearray(4)), region_id=0, page_index=0)
        worker._async_layerwise_loads["r1"] = (meta, 1, torch.arange(4), [info])
        kv = torch.zeros(2, 1, 4, 1)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv.clone()),
            },
            attn_metadata=None,
        )
        # r2 has nothing to activate: its load failed earlier and was
        # reported, so vLLM computes it in full.
        metadata = MaruConnectorMetadata(
            requests=[
                store_req_meta(
                    token_ids=list(range(8)),
                    block_ids=[0, 1],
                    req_id=req_id,
                    num_computed_tokens=4,
                    num_scheduled_tokens=4,
                )
                for req_id in ("r1", "r2")
            ],
            layerwise_load_req_ids={"r1", "r2"},
        )

        worker.start_load_kv(forward, metadata)

        assert worker._unsound_kv_req_ids == {"r1"}
        assert [r.req_id for r in worker._store_entries(metadata)] == ["r2"]

    @pytest.mark.parametrize("layerwise", [False, True], ids=["chunkwise", "layerwise"])
    def test_layerwise_activation_cpu_fallback_places_an_mla_latent(self, layerwise):
        """An async load can resume before any forward has given attention
        metadata to tell MLA by; the worker knows it from the model. A
        chunkwise slab holds one latent plane per layer."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
                "maru_use_layerwise": layerwise,
            },
            use_mla=True,
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        source = torch.arange(2 * 4 * 3, dtype=torch.float32).view(1, 2, 4, 3)

        def info(t):
            return SimpleNamespace(
                view=memoryview(bytearray(t.contiguous().numpy().tobytes())),
                region_id=0,
                page_index=0,
            )

        infos = (
            [[info(source[0, layer])] for layer in range(2)]
            if layerwise
            else [info(source)]
        )
        meta = self._async_load_meta()
        meta.num_matched_chunks = 1
        meta.block_ids = [0]
        worker._async_layerwise_loads["r1"] = (meta, 1, torch.arange(4), infos)
        kv0 = torch.zeros(1, 4, 3)  # [blocks, block, latent]
        kv1 = torch.zeros_like(kv0)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        torch.testing.assert_close(kv0, source[0, 0].view_as(kv0))
        torch.testing.assert_close(kv1, source[0, 1].view_as(kv1))

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_layerwise_activation_records_one_event_per_layer(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        source = torch.arange(2 * 2 * 2 * 4, dtype=torch.float32).view(2, 2, 2, 4, 1)
        region = bytearray(source.numpy().tobytes())
        page_bytes = source[0].numel() * source.element_size()
        infos = [
            SimpleNamespace(
                view=memoryview(region)[i * page_bytes : (i + 1) * page_bytes],
                region_id=0,
                page_index=i,
            )
            for i in range(2)
        ]
        worker._effective_page_size_bytes = page_bytes
        meta = self._async_load_meta()
        meta.num_matched_chunks = 2
        meta.block_ids = [0, 1]
        worker._async_layerwise_loads["r1"] = (
            meta,
            2,
            torch.arange(8),
            infos,
        )
        kv0 = torch.zeros(2, 2, 4, 1, device="cuda")
        kv1 = torch.zeros_like(kv0)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        assert set(worker._layer_load_events) == {
            "model.layers.0.self_attn",
            "model.layers.1.self_attn",
        }
        worker.wait_for_layer_load("model.layers.0.self_attn")
        worker.wait_for_layer_load("model.layers.1.self_attn")
        torch.cuda.synchronize()
        torch.testing.assert_close(kv0.cpu(), source[:, :, 0].permute(1, 0, 2, 3))
        torch.testing.assert_close(kv1.cpu(), source[:, :, 1].permute(1, 0, 2, 3))

    def test_preemption_discards_retained_layerwise_load(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=self.CHUNK,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
            },
        )
        worker._async_layerwise_loads["r1"] = MagicMock()

        worker.handle_preemptions(MaruConnectorMetadata(preempted_req_ids={"r1"}))

        assert worker._async_layerwise_loads == {}

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    @pytest.mark.parametrize("timing", [False, True])
    def test_offthread_load_completes_via_event(self, timing, capsys):
        worker = make_worker(4, self.CHUNK, {"maru_log_timing": timing})
        # 4-dim layer keeps _packed_load_kernel_ctx unusable (dim != 5), so
        # the job takes the per-layer inject fallback that plain host
        # bytearrays support.
        kv = torch.zeros(2, 16, 4, 1, device="cuda")
        worker._kv_caches = {"l0": kv}
        worker._num_layers = 1
        slab_bytes = 2 * 1 * self.CHUNK * 1 * 4  # K/V x layers x tokens x fp32
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray([i + 1] * slab_bytes)),
                region_id=0,
                page_index=i,
            )
            for i in range(8)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos

        assert worker._try_submit_async_load(self._async_load_meta()) is True
        assert self._poll_finished(worker) == {"r1"}
        assert worker.take_failed_load_blocks() == set()
        torch.cuda.synchronize()
        assert kv.abs().sum() > 0  # KV was actually injected
        worker.shutdown()
        lines = capsys.readouterr().err.splitlines()
        loads = [
            _trace_fields(line) for line in lines if line.startswith("GPU-LOAD-QOS")
        ]
        if timing:
            assert len(loads) == 1
            assert loads[0]["req"] == "r1"
            assert int(loads[0]["bytes"]) == 8 * slab_bytes
            assert float(loads[0]["dur_ms"]) >= 0
        else:
            assert not loads

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_offthread_load_retains_pinned_slot_source_until_event(self):
        worker = self._make_worker()
        kv = torch.zeros(2, 16, 4, 1, device="cuda")
        worker._kv_caches = {"l0": kv}
        worker._num_layers = 1
        slab_bytes = 2 * self.CHUNK * 4
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray([i + 1] * slab_bytes)),
                region_id=0,
                page_index=i,
            )
            for i in range(8)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos
        meta = self._async_load_meta()

        worker._async_load_job(
            meta,
            [("l0", kv, 0)],
            kv.device,
        )

        refs = worker._async_load_refs["r1"]
        assert refs[0] == infos
        assert refs[1].device.type == "cpu"
        assert refs[1].is_pinned()
        assert refs[2].device.type == "cuda"
        torch.cuda.synchronize()
        assert worker.get_finished_loading() == {"r1"}

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_offthread_retrieve_failure_reports_blocks(self):
        worker = self._make_worker()
        worker._kv_caches = {"l0": torch.zeros(2, 16, 4, 1, device="cuda")}
        worker._num_layers = 1
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.side_effect = RuntimeError("rpc down")

        assert worker._try_submit_async_load(self._async_load_meta()) is True
        assert self._poll_finished(worker) == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_offthread_miss_reports_blocks(self):
        worker = self._make_worker()
        worker._kv_caches = {"l0": torch.zeros(2, 16, 4, 1, device="cuda")}
        worker._num_layers = 1
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = [None] * 8

        assert worker._try_submit_async_load(self._async_load_meta()) is True
        assert self._poll_finished(worker) == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))


class TestPreIssuedLayerwiseHandoff:
    """Copies queued during a request's async load reach the forward as events.

    The forward must not re-issue them, and a batch may mix pre-issued
    requests with ones whose copies still have to be issued in the forward.
    """

    LAYERS = ("model.layers.0.self_attn", "model.layers.1.self_attn")

    def _worker(self, **extra):
        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={
                "maru_enable_deferred_loading": True,
                "maru_enable_layerwise_overlap": True,
                **extra,
            },
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        return worker

    def _forward(self):
        kv = [torch.zeros(2, 1, 4, 1) for _ in self.LAYERS]
        return SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=t)
                for name, t in zip(self.LAYERS, kv, strict=True)
            },
            attn_metadata=None,
        )

    def test_pre_issued_events_install_without_reissuing(self, monkeypatch):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        events = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(events)
        reissued: list[set[str]] = []
        monkeypatch.setattr(
            worker,
            "_schedule_async_layerwise_loads",
            lambda layers, req_ids, attn: reissued.append(set(req_ids)),
        )

        worker.start_load_kv(
            self._forward(),
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        assert reissued == []
        assert worker._layer_load_events == {
            name: [event] for name, event in events.items()
        }
        assert worker._async_layerwise_events == {}

    def test_mixed_batch_issues_only_the_request_without_queued_copies(
        self, monkeypatch
    ):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        events = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(events)
        reissued: list[set[str]] = []
        monkeypatch.setattr(
            worker,
            "_schedule_async_layerwise_loads",
            lambda layers, req_ids, attn: reissued.append(set(req_ids)),
        )

        worker.start_load_kv(
            self._forward(),
            MaruConnectorMetadata(layerwise_load_req_ids={"r1", "r2"}),
        )

        assert reissued == [{"r2"}]
        assert worker._layer_load_events == {
            name: [event] for name, event in events.items()
        }

    def test_release_gate_follows_execution_order(self):
        """Layer index orders the wait; the events dict does not carry it."""
        worker = self._worker(maru_overlap_release_after_layers=1)
        first, second = MagicMock(), MagicMock()
        # Dict order reversed against execution order on purpose.
        events = {self.LAYERS[1]: second, self.LAYERS[0]: first}
        layers = [(self.LAYERS[0], None, 0), (self.LAYERS[1], None, 1)]

        assert worker._async_load_gate_event(events, layers) is first

    def test_release_gate_is_none_without_queued_copies(self):
        worker = self._worker()
        layers = [(name, None, i) for i, name in enumerate(self.LAYERS)]

        assert worker._async_load_gate_event({}, layers) is None

    def test_release_gate_clamps_to_the_layers_that_exist(self):
        worker = self._worker(maru_overlap_release_after_layers=99)
        first, second = MagicMock(), MagicMock()
        events = {self.LAYERS[0]: first, self.LAYERS[1]: second}
        layers = [(self.LAYERS[0], None, 0), (self.LAYERS[1], None, 1)]

        assert worker._async_load_gate_event(events, layers) is second

    def test_traced_load_reports_gate_layer_in_execution_order(self, capsys):
        """maru_log_timing hands the queued copies to the poller with K."""
        worker = self._worker(maru_log_timing=True, maru_overlap_release_after_layers=2)
        tracked = []
        worker._trace_poller.add_load = lambda *args, **kwargs: tracked.append(args)
        start, first, second = MagicMock(), MagicMock(), MagicMock()
        from maru_vllm.trace import _LayerLoadEvents

        # The actual end follows enqueue order; the gate follows execution order.
        events = _LayerLoadEvents({self.LAYERS[1]: second, self.LAYERS[0]: first})
        layers = [(self.LAYERS[0], None, 0), (self.LAYERS[1], None, 1)]
        events.start, events.nbytes = start, 1024

        gate = worker._async_load_gate_event(events, layers)
        worker._trace_queued_load("r1", events, layers, gate)

        assert tracked == [("r1", start, second, first, 1024, 2)]
        assert "REQ-TRACE enqueue req=r1 " in capsys.readouterr().err

    def test_release_gate_honours_the_knob(self):
        """The layer the gate picks is the knob's, in execution order."""
        worker = self._worker(maru_overlap_release_after_layers=2)
        first, second = MagicMock(), MagicMock()
        events = {self.LAYERS[1]: second, self.LAYERS[0]: first}
        layers = [(self.LAYERS[0], None, 0), (self.LAYERS[1], None, 1)]

        assert worker._async_load_gate_event(events, layers) is second

    def test_release_gate_parses_its_knob(self):
        """The default is what shipped; a higher count is a sweep's answer."""
        assert self._worker()._release_after == 1
        assert self._worker(maru_overlap_release_after_layers=7)._release_after == 7
        assert self._worker(maru_overlap_release_after_layers="3")._release_after == 3
        assert self._worker(maru_overlap_release_after_layers=0)._release_after == 1
        assert self._worker(maru_overlap_release_after_layers="x")._release_after == 1

    def test_release_gate_warns_when_the_overlap_is_off(self, caplog):
        with caplog.at_level("WARNING"):
            worker = make_worker(
                block_size=4,
                kv_chunk_tokens=4,
                extra_config={
                    "maru_async_load": True,
                    "maru_overlap_load_with_compute": False,
                    "maru_overlap_release_after_layers": 7,
                },
            )
        assert not worker._layerwise_overlap
        assert "maru_overlap_release_after_layers=7 has no effect" in caplog.text
        assert "maru_overlap_load_with_compute" in caplog.text

    def test_release_gate_is_silent_when_the_overlap_is_on(self, caplog):
        with caplog.at_level("WARNING"):
            worker = self._worker(maru_overlap_release_after_layers=7)
        assert worker._layerwise_overlap
        assert "has no effect" not in caplog.text

    def test_release_gate_at_its_default_does_not_warn(self, caplog):
        """Leaving the count alone is not a request, so it stays silent."""
        with caplog.at_level("WARNING"):
            make_worker(block_size=4, kv_chunk_tokens=4, extra_config={})
        assert "maru_overlap_release_after_layers" not in caplog.text

    def test_preempting_a_request_drains_its_queued_copies(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        events = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(events)

        worker.handle_preemptions(MaruConnectorMetadata(preempted_req_ids={"r1"}))

        # The blocks are about to be reassigned, so the copies must finish
        # rather than be forgotten while still writing.
        for event in events.values():
            event.synchronize.assert_called_once_with()
        assert worker._async_layerwise_events == {}

    def test_aborting_an_async_request_drains_before_reporting_it(self):
        """An aborted request's blocks are freed the moment loading is
        reported, and its forward never runs to wait on the later layers."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        events = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(events)
        # Gate has not fired: the request is still waiting mid-transfer.
        gate = MagicMock()
        gate.query.return_value = False
        worker._async_load_events["r1"] = gate

        worker.handle_preemptions(MaruConnectorMetadata(finished_req_ids={"r1"}))

        for event in events.values():
            event.synchronize.assert_called_once_with()
        assert worker._async_layerwise_events == {}
        # The report is still owed — vLLM holds the blocks until it arrives —
        # but only now that every copy has landed.
        assert worker.get_finished_loading() == {"r1"}
        assert worker._async_load_events == {}
        # And exactly once: the request is gone from vLLM after the free.
        assert worker.get_finished_loading() is None

    def test_aborting_mid_retrieve_defers_the_report_to_the_loader(self, monkeypatch):
        """The abort can land while the loader thread is still retrieving,
        when there is nothing queued yet for the drain to wait on."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        worker._inflight_async_load_req_ids.add("r1")

        worker.handle_preemptions(MaruConnectorMetadata(finished_req_ids={"r1"}))

        # Nothing to report yet — the copies do not exist.
        assert worker.get_finished_loading() is None
        assert worker._abandoned_req_ids == {"r1"}

        # The loader queues them a moment later and finds the request gone.
        events = {name: MagicMock() for name in self.LAYERS}
        meta = load_req_meta(
            token_ids=list(range(8)),
            block_ids=[0, 1],
            num_matched_chunks=2,
        )
        meta.layerwise_load = True
        monkeypatch.setattr(
            worker, "_batch_retrieve_all", lambda keys: [MagicMock(), MagicMock()]
        )
        monkeypatch.setattr(
            worker,
            "_issue_layerwise_copies_offthread",
            lambda *args, **kwargs: events,
        )

        worker._async_load_job(meta, [], torch.device("cpu"))

        # Copies finished before the report that frees the blocks.
        for event in events.values():
            event.synchronize.assert_called_once_with()
        assert worker.get_finished_loading() == {"r1"}
        # No handoff was installed for a request that will never run.
        assert worker._async_layerwise_events == {}
        assert worker._async_load_events == {}
        assert worker._abandoned_req_ids == set()
        assert worker._inflight_async_load_req_ids == set()

    def test_abort_landing_between_queueing_and_publishing_is_not_lost(
        self, monkeypatch
    ):
        """The narrowest window: the engine thread drains while the loader is
        between queueing its copies and publishing them."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        worker._inflight_async_load_req_ids.add("r1")
        events = {name: MagicMock() for name in self.LAYERS}
        meta = load_req_meta(
            token_ids=list(range(8)),
            block_ids=[0, 1],
            num_matched_chunks=2,
        )
        meta.layerwise_load = True
        monkeypatch.setattr(
            worker, "_batch_retrieve_all", lambda keys: [MagicMock(), MagicMock()]
        )

        def issue_then_abort(*args, **kwargs):
            worker.handle_preemptions(MaruConnectorMetadata(finished_req_ids={"r1"}))
            return events

        monkeypatch.setattr(
            worker, "_issue_layerwise_copies_offthread", issue_then_abort
        )

        worker._async_load_job(meta, [], torch.device("cpu"))

        for event in events.values():
            event.synchronize.assert_called_once_with()
        assert worker.get_finished_loading() == {"r1"}
        assert worker._async_load_events == {}

    def test_draining_an_already_reported_request_does_not_report_again(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        events = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(events)
        # No gate: get_finished_loading() already reported this request.

        worker.handle_preemptions(MaruConnectorMetadata(finished_req_ids={"r1"}))

        for event in events.values():
            event.synchronize.assert_called_once_with()
        assert worker.get_finished_loading() is None

    def test_finishing_a_request_that_never_loaded_async_costs_nothing(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()

        worker.handle_preemptions(MaruConnectorMetadata(finished_req_ids={"r9"}))

        assert worker.get_finished_loading() is None

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_issue_failure_spares_the_events_of_other_requests(self, monkeypatch):
        """A forward-issue failure says nothing about requests whose copies
        the loader thread already queued and handed over."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker()
        pre_issued = {name: MagicMock() for name in self.LAYERS}
        worker._async_layerwise_events["r1"] = dict(pre_issued)
        failing = load_req_meta(
            token_ids=list(range(8)),
            block_ids=[7, 8],
            num_matched_chunks=2,
        )
        worker._async_layerwise_loads["r2"] = (
            failing,
            2,
            torch.arange(8),
            [MagicMock(), MagicMock()],
        )
        monkeypatch.setattr(
            worker,
            "_copy_chunkwise_layer_to_device",
            MagicMock(side_effect=RuntimeError("copy failed")),
        )
        kv = [torch.zeros(2, 2, 4, 1, device="cuda") for _ in self.LAYERS]
        forward = SimpleNamespace(
            no_compile_layers={
                name: SimpleNamespace(kv_cache=t)
                for name, t in zip(self.LAYERS, kv, strict=True)
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1", "r2"}),
        )

        # r1 is loading correctly; its forward must still wait per layer.
        assert worker._layer_load_events == {
            name: [event] for name, event in pre_issued.items()
        }
        # Only the request that failed is recomputed.
        assert worker.take_failed_load_blocks() == {7, 8}


class TestLayerwiseFormatOverlap:
    """Overlap load-with-compute on the layerwise storage format.

    The overlap machinery originally required the chunkwise layout; these
    tests pin the extension that lets `maru_use_layerwise=true` deployments
    keep it.
    """

    CHUNK = 8
    CONFIG = {
        "maru_use_layerwise": True,
        "maru_async_load": True,
        "maru_overlap_load_with_compute": True,
    }

    def test_gates_open_for_layerwise_format(self, caplog):
        with caplog.at_level("WARNING"):
            scheduler = make_scheduler(
                block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(self.CONFIG)
            )
            worker = make_worker(
                block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(self.CONFIG)
            )

        assert scheduler._layerwise_overlap is True
        assert worker._layerwise_overlap is True
        assert "disabling" not in caplog.text

    def test_overlap_still_requires_async_load(self, caplog):
        config = {"maru_use_layerwise": True, "maru_overlap_load_with_compute": True}
        with caplog.at_level("WARNING"):
            scheduler = make_scheduler(
                block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(config)
            )
            worker = make_worker(
                block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(config)
            )

        assert scheduler._layerwise_overlap is False
        assert worker._layerwise_overlap is False
        assert "disabling" in caplog.text

    def test_layerwise_gather_coalesces_runs_and_keeps_gapped_pages(self):
        """Consecutive per-(chunk,layer) pages combine into one copy; a
        gapped page is copied alone; output is chunk-ordered and flat."""
        worker = make_worker(
            block_size=4, kv_chunk_tokens=4, extra_config=dict(self.CONFIG)
        )
        kv_cache_layer = torch.zeros(2, 1, 4, 1)  # dtype/device donor
        obj_elems = 2 * 4 * 1  # K/V x tokens x hidden
        obj_bytes = obj_elems * 4
        worker._effective_page_size_bytes = obj_bytes
        src = torch.arange(3 * obj_elems, dtype=torch.float32)
        region = bytearray(src[: 2 * obj_elems].numpy().tobytes())
        infos = [
            SimpleNamespace(
                view=memoryview(region)[i * obj_bytes : (i + 1) * obj_bytes],
                region_id=0,
                page_index=i,
            )
            for i in range(2)
        ]
        infos.append(
            SimpleNamespace(
                view=memoryview(bytearray(src[2 * obj_elems :].numpy().tobytes())),
                region_id=1,
                page_index=7,
            )
        )

        out = worker._copy_layerwise_layer_to_device(infos, 3, kv_cache_layer)

        assert out.shape == (3 * obj_elems,)
        torch.testing.assert_close(out, src)

    def test_scheduler_marks_layerwise_load_on_async_load_meta(self):
        sched = make_scheduler(
            block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(self.CONFIG)
        )
        sched._handler = MagicMock()
        request = SimpleNamespace(request_id="r1", prompt_token_ids=list(range(64)))
        sched._last_match_result[request.request_id] = 8
        blocks = MagicMock()
        blocks.get_block_ids.return_value = ([3, 4, 5],)
        sched.update_state_after_alloc(request, blocks, 64)

        meta = sched.build_connector_meta(fake_scheduler_output())
        assert meta.requests[0].async_load
        assert meta.requests[0].layerwise_load

    def _layerwise_worker(self, num_layers=2):
        worker = make_worker(
            block_size=4, kv_chunk_tokens=self.CHUNK, extra_config=dict(self.CONFIG)
        )
        worker._handler = MagicMock()
        worker._num_layers = num_layers
        return worker

    def _async_load_meta(self):
        meta = load_req_meta(
            token_ids=list(range(64)),
            block_ids=list(range(16)),
            num_matched_chunks=8,
        )
        meta.layerwise_load = True
        return meta

    def test_offthread_job_retrieves_layer_major_keys(self):
        """The loader thread resolves every (chunk, layer) key before any
        release gate can exist, and retains them keyed by true layer index."""
        worker = self._layerwise_worker()
        obj_bytes = 2 * self.CHUNK * 4
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray([i + 1] * obj_bytes)),
                region_id=0,
                page_index=i,
            )
            for i in range(16)  # 8 chunks x 2 layers
        ]
        worker._handler.batch_retrieve.return_value = infos
        meta = self._async_load_meta()

        worker._async_load_job(
            meta,
            [("l0", torch.zeros(2, 16, 4, 1), 0), ("l1", torch.zeros(2, 16, 4, 1), 1)],
            torch.device("cpu"),
        )

        chunk_keys = cxl_object_keys(meta.token_ids, self.CHUNK)
        expected_keys = [f"{ck}_L0" for ck in chunk_keys] + [
            f"{ck}_L1" for ck in chunk_keys
        ]
        worker._handler.batch_retrieve.assert_called_once_with(expected_keys)
        # CPU makes the off-thread issue fail, so the job retains the views
        # for the resumed forward — keyed by true layer index.
        retained = worker._async_layerwise_loads["r1"]
        assert retained[3] == {0: infos[:8], 1: infos[8:]}
        assert worker.get_finished_loading() == {"r1"}

    def test_offthread_job_miss_recomputes_during_its_async_load(self):
        """Any missing (chunk, layer) object fails the whole load before the
        request is released — vLLM recomputes instead of consuming holes."""
        worker = self._layerwise_worker()
        obj_bytes = 2 * self.CHUNK * 4
        infos: list = [
            SimpleNamespace(
                view=memoryview(bytearray(obj_bytes)), region_id=0, page_index=i
            )
            for i in range(16)
        ]
        infos[12] = None  # one (chunk, layer) object of the last layer evicted
        worker._handler.batch_retrieve.return_value = infos

        worker._async_load_job(
            self._async_load_meta(),
            [("l0", torch.zeros(2, 16, 4, 1), 0), ("l1", torch.zeros(2, 16, 4, 1), 1)],
            torch.device("cpu"),
        )

        # The failed lookup really covered every (chunk, layer) key.
        (retrieved_keys,) = worker._handler.batch_retrieve.call_args.args
        assert len(retrieved_keys) == 16
        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))
        assert worker._async_layerwise_loads == {}
        assert worker._async_layerwise_events == {}

    def test_offthread_job_truncated_retrieve_recomputes_during_its_async_load(self):
        """A short batch_retrieve response (fewer infos than keys, no Nones)
        must fail the load during its async load — never inject an uninitialized
        staging tail as if it were a successful cache hit."""
        worker = self._layerwise_worker()
        obj_bytes = 2 * self.CHUNK * 4
        infos = [
            SimpleNamespace(
                view=memoryview(bytearray(obj_bytes)), region_id=0, page_index=i
            )
            for i in range(15)  # one short of 8 chunks x 2 layers
        ]
        worker._handler.batch_retrieve.return_value = infos

        worker._async_load_job(
            self._async_load_meta(),
            [("l0", torch.zeros(2, 16, 4, 1), 0), ("l1", torch.zeros(2, 16, 4, 1), 1)],
            torch.device("cpu"),
        )

        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))
        assert worker._async_layerwise_loads == {}
        assert worker._async_layerwise_events == {}

    def test_sync_path_truncated_retrieve_recomputes(self, caplog):
        """The synchronous load path rejects a short retrieve response the
        same way, before any per-layer indexing can misattribute objects."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={"maru_use_layerwise": True, "maru_async_load": True},
        )
        worker._num_layers = 2
        worker._handler = MagicMock()
        obj_bytes = 2 * 4 * 4
        worker._handler.batch_retrieve.return_value = [
            SimpleNamespace(
                view=memoryview(bytearray(obj_bytes)), region_id=0, page_index=0
            )
        ]  # one short of 1 chunk x 2 layers
        meta = load_req_meta(
            token_ids=list(range(4)), block_ids=[0], num_matched_chunks=1
        )

        with caplog.at_level("ERROR"):
            worker.start_load_kv(
                self._forward(torch.zeros(2, 1, 4, 1), torch.zeros(2, 1, 4, 1)),
                MaruConnectorMetadata(requests=[meta]),
            )

        assert "1 infos for 2 keys" in caplog.text
        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == {0}

    def test_layerwise_gather_rejects_short_layer_infos(self):
        worker = make_worker(
            block_size=4, kv_chunk_tokens=4, extra_config=dict(self.CONFIG)
        )
        info = SimpleNamespace(
            view=memoryview(bytearray(2 * 4 * 4)), region_id=0, page_index=0
        )

        with pytest.raises(ValueError):
            worker._copy_layerwise_layer_to_device([info], 2, torch.zeros(2, 1, 4, 1))

    def test_mismarked_layerwise_request_logs_an_error(self, caplog):
        """The defensive guard in the off-thread job must be loud: a request
        reaching it means a wiring bug, and silently recomputing would look
        like a cache-hit-rate drop with no diagnostic."""
        worker = self._layerwise_worker()
        meta = self._async_load_meta()
        meta.layerwise_load = False

        with caplog.at_level("ERROR"):
            worker._async_load_job(
                meta,
                [("l0", torch.zeros(2, 16, 4, 1), 0)],
                torch.device("cpu"),
            )

        assert "layerwise" in caplog.text.lower()
        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == set(range(16))

    def test_activation_cpu_fallback_preserves_layerwise_objects(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4, kv_chunk_tokens=4, extra_config=dict(self.CONFIG)
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        sources = [
            torch.arange(2 * 4, dtype=torch.float32).view(2, 4, 1) + 100 * li
            for li in range(2)
        ]
        payload = {
            li: [
                SimpleNamespace(
                    view=memoryview(bytearray(src.numpy().tobytes())),
                    region_id=li,
                    page_index=0,
                )
            ]
            for li, src in enumerate(sources)
        }
        meta = self._async_load_meta()
        meta.num_matched_chunks = 1
        meta.block_ids = [0]
        worker._async_layerwise_loads["r1"] = (meta, 1, torch.arange(4), payload)
        kv0 = torch.zeros(2, 1, 4, 1)
        kv1 = torch.zeros_like(kv0)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        torch.testing.assert_close(kv0, sources[0].view_as(kv0))
        torch.testing.assert_close(kv1, sources[1].view_as(kv1))
        assert worker._async_layerwise_loads == {}
        assert worker._layer_load_events == {}

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_activation_records_one_event_per_layer_for_layerwise_objects(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4, kv_chunk_tokens=4, extra_config=dict(self.CONFIG)
        )
        worker._handler = MagicMock()
        worker._num_layers = 2
        # Per layer: 2 chunks, each object [2(KV), 4 tokens, 1 hidden], laid
        # out consecutively in one region so _chunk_runs coalesces them.
        sources = [
            torch.arange(2 * 2 * 4, dtype=torch.float32).view(2, 2, 4, 1) + 100 * li
            for li in range(2)
        ]
        obj_bytes = sources[0][0].numel() * sources[0].element_size()
        worker._effective_page_size_bytes = obj_bytes
        payload = {}
        for li, src in enumerate(sources):
            region = bytearray(src.numpy().tobytes())
            payload[li] = [
                SimpleNamespace(
                    view=memoryview(region)[ci * obj_bytes : (ci + 1) * obj_bytes],
                    region_id=li,
                    page_index=ci,
                )
                for ci in range(2)
            ]
        meta = self._async_load_meta()
        meta.num_matched_chunks = 2
        meta.block_ids = [0, 1]
        worker._async_layerwise_loads["r1"] = (meta, 2, torch.arange(8), payload)
        kv0 = torch.zeros(2, 2, 4, 1, device="cuda")
        kv1 = torch.zeros_like(kv0)
        forward = SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=None,
        )

        worker.start_load_kv(
            forward,
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )

        assert set(worker._layer_load_events) == {
            "model.layers.0.self_attn",
            "model.layers.1.self_attn",
        }
        worker.wait_for_layer_load("model.layers.0.self_attn")
        worker.wait_for_layer_load("model.layers.1.self_attn")
        torch.cuda.synchronize()
        torch.testing.assert_close(kv0.cpu(), sources[0].permute(1, 0, 2, 3))
        torch.testing.assert_close(kv1.cpu(), sources[1].permute(1, 0, 2, 3))

    def _forward(self, kv0, kv1):
        return SimpleNamespace(
            no_compile_layers={
                "model.layers.0.self_attn": SimpleNamespace(kv_cache=kv0),
                "model.layers.1.self_attn": SimpleNamespace(kv_cache=kv1),
            },
            attn_metadata=make_flash_attn_metadata(),
        )

    def test_start_load_kv_submits_layerwise_overlap_offthread(self, monkeypatch):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._layerwise_worker()
        submitted: list[str] = []
        monkeypatch.setattr(
            worker,
            "_try_submit_async_load",
            lambda req_meta: submitted.append(req_meta.req_id) or True,
        )
        meta = self._async_load_meta()

        worker.start_load_kv(
            self._forward(torch.zeros(2, 16, 4, 1), torch.zeros(2, 16, 4, 1)),
            MaruConnectorMetadata(requests=[meta]),
        )

        assert submitted == ["r1"]
        worker._handler.batch_retrieve.assert_not_called()

    def test_overlap_off_layerwise_keeps_the_sync_path(self, monkeypatch):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={"maru_use_layerwise": True, "maru_async_load": True},
        )
        worker._num_layers = 2
        submitted: list[str] = []
        monkeypatch.setattr(
            worker,
            "_try_submit_async_load",
            lambda req_meta: submitted.append(req_meta.req_id) or True,
        )
        sources = [
            torch.arange(2 * 4, dtype=torch.float32).view(2, 4, 1) + 100 * li
            for li in range(2)
        ]
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = [
            SimpleNamespace(
                view=memoryview(bytearray(src.numpy().tobytes())),
                region_id=li,
                page_index=0,
            )
            for li, src in enumerate(sources)
        ]
        meta = load_req_meta(
            token_ids=list(range(4)), block_ids=[0], num_matched_chunks=1
        )
        assert meta.layerwise_load is False  # overlap off: scheduler never marks
        kv0 = torch.zeros(2, 1, 4, 1)
        kv1 = torch.zeros_like(kv0)

        worker.start_load_kv(
            self._forward(kv0, kv1), MaruConnectorMetadata(requests=[meta])
        )

        assert submitted == []
        (retrieved_keys,) = worker._handler.batch_retrieve.call_args.args
        base = cxl_object_keys(meta.token_ids, 4)[0]
        assert retrieved_keys == [f"{base}_L0", f"{base}_L1"]
        assert worker.get_finished_loading() == {"r1"}
        torch.testing.assert_close(kv0, sources[0].view_as(kv0))
        torch.testing.assert_close(kv1, sources[1].view_as(kv1))

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    @pytest.mark.parametrize("timing", [False, True])
    def test_offthread_overlap_end_to_end_on_cuda(self, timing, capsys):
        """Loader thread queues per-layer copies from layerwise objects, the
        gate resumes the request, and the resumed forward waits per layer."""
        import time as _time

        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=4,
            extra_config={**self.CONFIG, "maru_log_timing": timing},
        )
        kv0 = torch.zeros(2, 2, 4, 1, device="cuda")
        kv1 = torch.zeros_like(kv0)
        worker._kv_caches = {
            "model.layers.0.self_attn": kv0,
            "model.layers.1.self_attn": kv1,
        }
        worker._num_layers = 2
        sources = [
            torch.arange(2 * 2 * 4, dtype=torch.float32).view(2, 2, 4, 1) + 100 * li
            for li in range(2)
        ]
        obj_bytes = sources[0][0].numel() * sources[0].element_size()
        infos = []
        for src in sources:  # layer-major, matching the job's key order
            region = bytearray(src.numpy().tobytes())
            infos.extend(
                SimpleNamespace(
                    view=memoryview(region)[ci * obj_bytes : (ci + 1) * obj_bytes],
                    region_id=0,
                    page_index=ci,
                )
                for ci in range(2)
            )
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = infos
        meta = load_req_meta(
            token_ids=list(range(8)), block_ids=[0, 1], num_matched_chunks=2
        )
        meta.layerwise_load = True

        worker.start_load_kv(
            self._forward(kv0, kv1), MaruConnectorMetadata(requests=[meta])
        )

        deadline = _time.monotonic() + 5.0
        finished: set = set()
        while _time.monotonic() < deadline and not finished:
            finished = worker.get_finished_loading() or set()
            _time.sleep(0.01)
        assert finished == {"r1"}
        # The copies were queued off-thread; the resumed forward only
        # installs their events and waits per layer.
        worker.start_load_kv(
            self._forward(kv0, kv1),
            MaruConnectorMetadata(layerwise_load_req_ids={"r1"}),
        )
        assert set(worker._layer_load_events) == set(worker._kv_caches)
        for name in worker._kv_caches:
            worker.wait_for_layer_load(name)
        worker.trace_forward_end()
        torch.cuda.synchronize()
        torch.testing.assert_close(kv0.cpu(), sources[0].permute(1, 0, 2, 3))
        torch.testing.assert_close(kv1.cpu(), sources[1].permute(1, 0, 2, 3))
        worker.shutdown()
        lines = capsys.readouterr().err.splitlines()
        loads = [
            _trace_fields(line) for line in lines if line.startswith("GPU-LOAD-QOS")
        ]
        steps = [_trace_fields(line) for line in lines if line.startswith("STEP-GPU")]
        if timing:
            assert len(loads) == len(steps) == 1
            assert int(loads[0]["bytes"]) == sum(
                src.numel() * src.element_size() for src in sources
            )
            assert int(loads[0]["gate_layer"]) == 1
            assert 0 <= int(steps[0]["waits"]) <= 2
            assert float(steps[0]["layer_wait_ms"]) >= 0
            assert worker._trace_poller._closed
        else:
            assert not loads and not steps


class _FakeAdmissionEvent:
    """Stand-in CUDA event: query() flips true after synchronize()."""

    def __init__(self, complete: bool = False):
        self.complete = complete
        self.sync_calls = 0

    def query(self) -> bool:
        return self.complete

    def synchronize(self) -> None:
        self.sync_calls += 1
        self.complete = True


class TestLoadAdmissionWindow:
    """Enqueue-time admission: bound in-flight async loads."""

    def _make_worker(self, window):
        return make_worker(
            block_size=4,
            kv_chunk_tokens=8,
            extra_config={"maru_load_admission_window": window},
        )

    def test_window_disabled_by_default(self):
        worker = make_worker(block_size=4, kv_chunk_tokens=8)
        assert worker._load_admission_window == 0

    def test_window_parsed_from_extra_config(self):
        assert self._make_worker(2)._load_admission_window == 2
        assert self._make_worker("1")._load_admission_window == 1

    def test_gate_waits_on_oldest_incomplete_load(self):
        worker = self._make_worker(1)
        oldest = _FakeAdmissionEvent()
        newer = _FakeAdmissionEvent()
        worker._async_load_events = {"r1": oldest, "r2": newer}

        worker._wait_for_load_admission("r3")

        assert oldest.sync_calls == 1
        # After the oldest completes, one incomplete load (newer) remains —
        # still at the window, so the gate waits on it too before admitting.
        assert newer.sync_calls == 1

    def test_gate_passes_below_window_without_waiting(self):
        worker = self._make_worker(2)
        outstanding = _FakeAdmissionEvent()
        worker._async_load_events = {"r1": outstanding}

        worker._wait_for_load_admission("r2")

        assert outstanding.sync_calls == 0

    def test_gate_ignores_completed_events(self):
        worker = self._make_worker(1)
        done = _FakeAdmissionEvent(complete=True)
        worker._async_load_events = {"r1": done}

        worker._wait_for_load_admission("r2")

        assert done.sync_calls == 0

    def test_gate_noop_with_empty_stream(self):
        worker = self._make_worker(1)

        worker._wait_for_load_admission("r1")

        assert worker._async_load_events == {}


# =============================================================================
# Packed-store write-behind lifecycle
# =============================================================================


class TestWriteBehindStoreLifecycle:
    def _make_worker(self):
        worker = make_worker(
            block_size=4,
            kv_chunk_tokens=8,
            extra_config={"maru_enable_write_behind": True},
        )
        worker._handler = MagicMock()
        return worker

    @staticmethod
    def _reserve(worker, key="k1", req_ids=("r1",)):
        worker._pending_store_keys.add(key)
        worker._store_key_waiters[key] = set(req_ids)
        for req_id in req_ids:
            worker._request_pending_store_keys.setdefault(req_id, set()).add(key)

    def test_finished_request_waits_until_all_keys_complete(self):
        worker = self._make_worker()
        self._reserve(worker, "k1")
        self._reserve(worker, "k2")

        assert worker.get_finished_saving({"r1"}) is None
        worker._complete_write_behind_keys(["k1"], [True])
        assert worker.get_finished_saving(set()) is None
        worker._complete_write_behind_keys(["k2"], [True])

        assert worker.get_finished_saving(set()) == {"r1"}
        assert worker.get_finished_saving(set()) is None
        assert worker._stored_keys == {"k1", "k2"}

    def test_failure_releases_request_without_publishing_key(self):
        worker = self._make_worker()
        self._reserve(worker)

        assert worker.get_finished_saving({"r1"}) is None
        worker._complete_write_behind_keys(["k1"], [False])

        assert worker.get_finished_saving(set()) == {"r1"}
        assert "k1" not in worker._stored_keys
        assert worker._pending_store_keys == set()

    def test_shared_key_releases_all_waiters(self):
        worker = self._make_worker()
        self._reserve(worker, req_ids=("r1", "r2"))

        assert worker.get_finished_saving({"r1", "r2"}) is None
        worker._complete_write_behind_keys(["k1"], [True])

        assert worker.get_finished_saving(set()) == {"r1", "r2"}

    def test_background_registration_publishes_only_after_event(self):
        worker = self._make_worker()
        self._reserve(worker)
        worker._handler.batch_store.return_value = [True]
        event = MagicMock()
        refs = [object()]
        handle = object()

        worker._finish_write_behind_store(event, ["k1"], [handle], refs)

        event.synchronize.assert_called_once_with()
        worker._handler.batch_store.assert_called_once_with(["k1"], [handle])
        assert refs == []
        assert worker._stored_keys == {"k1"}

    def test_background_registration_exception_frees_handles(self):
        worker = self._make_worker()
        self._reserve(worker)
        worker._handler.batch_store.side_effect = RuntimeError("rpc down")
        event = MagicMock()
        handle = object()

        worker._finish_write_behind_store(event, ["k1"], [handle], [])

        worker._handler.free.assert_called_once_with(handle)
        assert worker._stored_keys == set()
        assert worker._pending_store_keys == set()

    def test_unconfirmed_copy_keeps_handle_and_request_blocks(self):
        """The D2H may still read the request's GPU blocks and write the page:
        the request never finishes, the handle is not freed and the worker
        stops."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        self._reserve(worker)
        assert worker.get_finished_saving({"r1"}) is None
        event = MagicMock()
        event.synchronize.side_effect = cuda_error()
        handle = object()

        worker._finish_write_behind_store(event, ["k1"], [handle], [])

        worker._handler.free.assert_not_called()
        worker._handler.batch_store.assert_not_called()
        assert "r1" in worker._request_pending_store_keys  # never finishes
        assert holds(worker, handle)
        for hook in (
            lambda: worker.get_finished_saving(set()),
            worker.get_finished_loading,
            lambda: worker.handle_preemptions(MaruConnectorMetadata()),
            lambda: worker.start_load_kv(None, MaruConnectorMetadata()),
        ):
            with pytest.raises(_UnconfirmedCopyError, match="could not be confirmed"):
                hook()

    def test_a_failed_d2h_that_is_not_a_cuda_error_frees_as_before(self):
        worker = self._make_worker()
        self._reserve(worker)
        event = MagicMock()
        event.synchronize.side_effect = RuntimeError("event destroyed")
        handle = object()
        worker._finish_write_behind_store(event, ["k1"], [handle], [])
        worker._handler.free.assert_called_once_with(handle)
        assert worker.get_finished_saving({"r1"}) == {"r1"}
        assert worker._stopped is None

    @pytest.mark.parametrize("ended", [True, False])
    def test_a_batch_without_a_handler_still_waits_for_its_copies(self, ended):
        """Requests finish only once the copies are known to have ended."""
        worker = self._make_worker()
        self._reserve(worker)
        worker._handler = None
        event = MagicMock()
        if not ended:
            event.synchronize.side_effect = cuda_error()
        worker._finish_write_behind_store(event, ["k1"], [object()], [])
        event.synchronize.assert_called_once_with()
        if ended:
            assert worker.get_finished_saving({"r1"}) == {"r1"}
            return
        assert "r1" in worker._request_pending_store_keys
        with pytest.raises(_UnconfirmedCopyError):
            worker.get_finished_saving({"r1"})

    def test_store_copies_of_preempted_requests_that_cannot_be_waited_for_raise(
        self,
    ):
        """The stop persists, and the batch whose copies the stream wait
        covered registers and frees nothing when its own wait succeeds."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        self._reserve(worker)
        staging = torch.zeros(4)
        worker._store_staging = staging
        worker._store_stream = MagicMock()
        worker._store_stream.synchronize.side_effect = cuda_error()
        with pytest.raises(_UnconfirmedCopyError):
            worker.handle_preemptions(MaruConnectorMetadata(preempted_req_ids={"r"}))
        assert worker._store_staging is staging and holds(worker, staging)
        handle, refs = object(), [torch.zeros(2)]
        worker._finish_write_behind_store(MagicMock(), ["k1"], [handle], refs)
        worker._handler.batch_store.assert_not_called()
        worker._handler.free.assert_not_called()
        assert len(refs) == 1 and holds(worker, handle)
        assert "r1" in worker._request_pending_store_keys
        worker._store_stream.synchronize.side_effect = None
        for hook in (
            lambda: worker.handle_preemptions(MaruConnectorMetadata()),
            worker.get_finished_loading,
            lambda: worker.get_finished_saving({"r1"}),
        ):
            with pytest.raises(_UnconfirmedCopyError, match="could not be confirmed"):
                hook()

    def test_a_stop_during_a_batch_wait_keeps_the_batch(self):
        """Another thread stops the worker while the batch waits: its own
        wait then succeeds, but it registers, frees and drops nothing."""
        worker = self._make_worker()
        self._reserve(worker)
        event = MagicMock()
        event.synchronize.side_effect = lambda: worker._stop_if_unconfirmed(
            cuda_error()
        )
        handle, refs = object(), [torch.zeros(2)]
        worker._finish_write_behind_store(event, ["k1"], [handle], refs)
        event.synchronize.assert_called_once_with()
        worker._handler.batch_store.assert_not_called()
        worker._handler.free.assert_not_called()
        assert len(refs) == 1 and holds(worker, handle) and holds(worker, refs[0])
        assert "r1" in worker._request_pending_store_keys

    def test_a_completion_job_after_a_stop_stores_nothing_at_shutdown(self):
        """Shutdown's drain of the write-behind thread runs a batch queued
        before the stop: it registers, frees and finishes nothing."""
        from concurrent.futures import ThreadPoolExecutor

        worker = self._make_worker()
        handler = worker._handler
        self._reserve(worker)
        gate = threading.Event()
        worker._store_executor = ThreadPoolExecutor(max_workers=1)
        worker._store_executor.submit(gate.wait, 5)
        handle = object()
        worker._store_executor.submit(
            worker._finish_write_behind_store, MagicMock(), ["k1"], [handle], []
        )
        worker._stop_if_unconfirmed(cuda_error())
        gate.set()
        worker.shutdown()
        handler.batch_store.assert_not_called()
        handler.free.assert_not_called()
        handler.close.assert_not_called()
        assert holds(worker, handle)
        assert "r1" in worker._request_pending_store_keys

    def test_a_kept_copy_outlives_later_drains_shutdowns_and_the_worker(self):
        """Once a copy's end is unknown, a later wait that succeeds does not
        give back what it may use: no free, no close of the handler."""
        from maru_vllm import connector

        worker = self._make_worker()
        handler = worker._handler
        self._reserve(worker)
        event = MagicMock()
        event.synchronize.side_effect = cuda_error()
        handle = object()
        worker._finish_write_behind_store(event, ["k1"], [handle], [])
        worker.shutdown()  # every stream drains now
        kept = len(connector._KEPT_UNTIL_EXIT)
        worker.shutdown()
        assert len(connector._KEPT_UNTIL_EXIT) == kept  # nothing new to keep
        handler.free.assert_not_called()
        handler.close.assert_not_called()
        assert worker._handler is handler and holds(worker, handle)
        del worker
        gc.collect()
        assert any(holds(owner, handle) for owner, _ in connector._KEPT_UNTIL_EXIT)

    def test_a_failed_shutdown_wait_keeps_load_buffers_and_mappings(self):
        """A queued copy may still read the CXL views: they and the
        mapping handler stay until the process ends."""
        from maru_vllm import connector

        worker = self._make_worker()
        handler = worker._handler
        refs = worker._active_load_refs
        refs.append((MagicMock(), [object()]))
        worker._load_stream = MagicMock()
        worker._load_stream.synchronize.side_effect = cuda_error()
        worker.shutdown()
        handler.close.assert_not_called()
        assert worker._active_load_refs is refs and len(refs) == 1
        assert worker._handler is handler
        assert any(owner is worker for owner, _ in connector._KEPT_UNTIL_EXIT)

    def test_preemption_drains_store_stream_before_block_reuse(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        worker._store_stream = MagicMock()

        worker.handle_preemptions(
            MaruConnectorMetadata(preempted_req_ids={"preempted"})
        )

        worker._store_stream.synchronize.assert_called_once_with()

    def test_shutdown_launches_batches_skipped_by_final_get_finished(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        kernel = ("ops",) * 6
        metadata = MaruConnectorMetadata()
        worker._queued_store_batches = [(kernel, metadata)]
        worker._store_packed_slabs_write_behind = MagicMock()

        worker.shutdown()

        worker._store_packed_slabs_write_behind.assert_called_once_with(
            kernel, metadata
        )
        assert worker._queued_store_batches == []

    def test_shutdown_drains_the_sync_store_stream(self):
        worker = self._make_worker()
        stream = MagicMock()
        worker._sync_store_stream = stream

        worker.shutdown()

        stream.synchronize.assert_called_once_with()
        assert worker._sync_store_stream is None

    def test_shutdown_drains_layerwise_streams_before_unmapping(self):
        """Copies queued off-thread read pinned buffers and CXL views that
        closing the handler unmaps, and they run on no other stream."""
        worker = self._make_worker()
        order: list[str] = []
        stream = MagicMock()
        stream.synchronize.side_effect = lambda: order.append("drain")
        worker._layerwise_streams = [stream]
        handler = MagicMock()
        handler.close.side_effect = lambda: order.append("unmap")
        worker._handler = handler
        worker._active_load_refs.append((MagicMock(), ["cxl view"]))
        # A run where every request took the off-thread path never creates
        # _load_stream, which is what the release used to hang off.
        assert worker._load_stream is None

        worker.shutdown()

        assert order == ["drain", "unmap"]
        assert worker._layerwise_streams == []
        assert worker._active_load_refs == []


# =============================================================================
# P6: chunk-packed (non-layerwise) storage
# =============================================================================


class TestPackedStorage:
    """Default (non-layerwise) path: one CXL object per chunk holding all
    layers, one key = base_key. Verifies store->retrieve->inject reconstructs
    the same KV the layerwise path would, and that key granularity drops to
    one per chunk.
    """

    BLOCK = 4
    CHUNK = 8
    NUM_LAYERS = 3
    PROMPT = 16  # 2 chunks

    def _make_worker(self, store_after_forward: bool = False):
        from maru_vllm.connector import MaruWorkerConnector

        worker = MaruWorkerConnector(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={},
            store_after_forward=store_after_forward,
        )
        assert worker._use_layerwise is False  # default
        worker._num_layers = self.NUM_LAYERS
        store: dict[str, bytes] = {}

        def _alloc(nbytes):
            return SimpleNamespace(buf=memoryview(bytearray(nbytes)))

        def _batch_store(keys, handles):
            for k, h in zip(keys, handles, strict=True):
                store[k] = bytes(h.buf)
            return [True] * len(keys)

        worker._handler = MagicMock()
        worker._handler.alloc.side_effect = _alloc
        worker._handler.batch_store.side_effect = _batch_store
        return worker, store

    def _kv_layers(self):
        # Distinct per-(layer, slot) values so a mis-sliced load is caught.
        # Flash layout: [2, num_blocks, block_size, head=1]
        layers = []
        for li in range(self.NUM_LAYERS):
            kv = torch.empty(2, 4, self.BLOCK, 1)
            base = li * 1000
            kv[0] = base + torch.arange(16, dtype=torch.float32).reshape(
                4, self.BLOCK, 1
            )
            kv[1] = (
                base
                + 500
                + torch.arange(16, dtype=torch.float32).reshape(4, self.BLOCK, 1)
            )
            layers.append(kv)
        return layers

    def _flash_attn(self):
        attn = MagicMock()
        attn.__class__ = type("FlashMetadata", (), {})
        return attn

    def test_mid_chunk_store_error_slab_reclaimed_at_next_step(self):
        """A mid-chunk store error must not leak the re-created slab.

        Layer 0 fills the slab; layer 1 raises inside the slab write (its
        float64 extract inflates slab_bytes past the allocated buffer — a
        stand-in for any transient copy error), discarding the original
        slab; layer 2 re-creates the entry with ``written={2}``, which can
        never reach ``_num_layers``. The next step boundary must reclaim it
        instead of pinning the CXL page forever.
        """
        from maru_vllm.connector import MaruConnectorMetadata

        worker, store = self._make_worker()
        kv_layers = self._kv_layers()
        attn = self._flash_attn()
        token_ids = list(range(self.CHUNK))  # 1 chunk
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]

        def _meta():
            return store_metadata(
                token_ids=token_ids,
                block_ids=[0, 1],
                num_scheduled_tokens=self.CHUNK,
            )

        worker.save_kv_layer(names[0], kv_layers[0], attn, _meta())
        worker.save_kv_layer(names[1], kv_layers[1].double(), attn, _meta())
        worker.save_kv_layer(names[2], kv_layers[2], attn, _meta())

        assert store == {}
        assert len(worker._pending_slabs) == 1  # re-created, unfinishable
        stale_handle = next(iter(worker._pending_slabs.values()))[0]

        forward = SimpleNamespace(
            no_compile_layers={
                names[0]: SimpleNamespace(kv_cache=kv_layers[0]),
            },
            attn_metadata=None,
        )
        worker.start_load_kv(forward, MaruConnectorMetadata())

        assert worker._pending_slabs == {}
        worker._handler.free.assert_called_with(stale_handle)

    def test_store_one_key_per_chunk_then_load_roundtrip(self):
        from maru_vllm.connector import (
            MaruConnectorMetadata,
            MaruReqMeta,
        )

        worker, store = self._make_worker()
        kv_layers = self._kv_layers()
        attn = self._flash_attn()
        token_ids = list(range(self.PROMPT))
        # names map to indices 0..N-1 via _get_layer_index fallback
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]

        # Store: vLLM calls save_kv_layer once per layer.
        for li, name in enumerate(names):
            meta = MaruConnectorMetadata(
                requests=[
                    MaruReqMeta(
                        req_id="r1",
                        token_ids=token_ids,
                        block_ids=[0, 1, 2, 3],
                        is_store=True,
                        num_scheduled_tokens=self.PROMPT,
                        num_computed_tokens=0,
                    )
                ]
            )
            worker.save_kv_layer(name, kv_layers[li], attn, meta)

        # One key per chunk (2), not per (chunk, layer) (6).
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(store.keys()) == set(chunk_keys)
        assert worker._pending_slabs == {}

        # Each slab holds all layers.
        slab_bytes = len(store[chunk_keys[0]])
        assert slab_bytes == self.NUM_LAYERS * (2 * self.CHUNK * 1 * 4)

        # Load through the real _load_packed (CPU tensors; current stream).
        from maru_handler.memory.types import MemoryInfo
        from maru_vllm.connector import MaruReqMeta

        slab_infos = [
            MemoryInfo(view=memoryview(bytearray(store[ck])), region_id=i, page_index=0)
            for i, ck in enumerate(chunk_keys)
        ]
        dst_layers = [torch.zeros_like(kv) for kv in kv_layers]
        packed_layers = [
            (names[li], dst_layers[li], li) for li in range(self.NUM_LAYERS)
        ]
        slot_mapping = worker._build_slot_mapping([0, 1, 2, 3], self.PROMPT)
        req = MaruReqMeta(
            req_id="r1",
            token_ids=token_ids,
            block_ids=[0, 1, 2, 3],
            is_store=False,
            num_matched_chunks=len(chunk_keys),
        )
        worker._load_packed(
            packed_layers,
            [(req, len(chunk_keys), slot_mapping, slab_infos)],
            attn,
        )
        for li in range(self.NUM_LAYERS):
            assert torch.equal(dst_layers[li], kv_layers[li]), f"layer {li} mismatch"

    def test_scheduler_checks_base_key_not_done(self):
        from maru_vllm.connector import MaruSchedulerConnector

        sched = MaruSchedulerConnector(
            block_size=self.BLOCK, kv_chunk_tokens=self.CHUNK, extra_config={}
        )
        assert sched._use_layerwise is False
        assert sched._chunk_exists_key("kv_abc") == "kv_abc"
        sched_lw = MaruSchedulerConnector(
            block_size=self.BLOCK,
            kv_chunk_tokens=self.CHUNK,
            extra_config={"maru_use_layerwise": True},
        )
        assert sched_lw._chunk_exists_key("kv_abc") == "kv_abc_DONE"

    def _fake_store_kernel(self, kv_layers):
        """Fake multi_layer_kv_transfer ctx mirroring the c_ops D2H branch.

        For engine_kv_format NL_X_TWO_NB_BS_NH_HS the D2H direction gathers
        ``paged[:, slots]`` of every layer into the KV_2LTD slab
        ``[2, num_layers, tokens, hidden]`` (the exact inverse of the H2D
        scatter pinned by test_kv2ltd_slab_scatter_contract).
        """
        direction = SimpleNamespace(H2D="H2D", D2H="D2H")

        def _transfer(
            slab, ptrs, slots, dev, pbs, dir_, fmt, block_size=None, head_size=None
        ):
            assert dir_ == "D2H"
            assert ptrs.tolist() == [kv.data_ptr() for kv in kv_layers]
            for li, kv in enumerate(kv_layers):
                flat = kv.reshape(2, -1, kv.shape[-1])  # [2, page_buffer, hidden]
                slab[:, li] = flat[:, slots]

        ops = SimpleNamespace(
            multi_layer_kv_transfer=MagicMock(side_effect=_transfer),
            TransferDirection=direction,
        )
        ptrs = torch.tensor([kv.data_ptr() for kv in kv_layers], dtype=torch.int64)
        return (ops, ptrs, 16, self.BLOCK, 1, "FMT")

    @pytest.mark.parametrize("order", ["forward", "reversed"])
    def test_kernel_store_defers_all_work_to_final_call(self, order):
        """With a usable kernel ctx, per-layer calls are no-ops; only the
        physically last call of the step — whatever the layer order — stores
        the whole step once (no per-layer alloc/copy)."""
        from maru_vllm.connector import MaruConnectorMetadata, MaruReqMeta

        worker, _ = self._make_worker()
        worker._packed_store_kernel_ctx = lambda attn: ("ops",) * 6
        worker._store_packed_slabs = MagicMock()
        attn = self._flash_attn()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        kv_layers = self._kv_layers()

        indices = list(range(self.NUM_LAYERS))
        if order == "reversed":
            indices.reverse()
        for pos, li in enumerate(indices):
            meta = MaruConnectorMetadata(
                requests=[
                    MaruReqMeta(
                        req_id="r1",
                        token_ids=list(range(self.PROMPT)),
                        block_ids=[0, 1, 2, 3],
                        is_store=True,
                        num_scheduled_tokens=self.PROMPT,
                        num_computed_tokens=0,
                    )
                ]
            )
            worker.save_kv_layer(names[li], kv_layers[li], attn, meta)
            expected_calls = 1 if pos == self.NUM_LAYERS - 1 else 0
            assert worker._store_packed_slabs.call_count == expected_calls

        # No per-layer fallback work happened, and the per-step layer set was
        # cleared so the next step starts fresh.
        assert worker._handler.alloc.call_count == 0
        assert worker._pending_slabs == {}
        assert worker._store_layers_seen == set()

    def test_write_behind_launches_only_after_forward_completion(self):
        from maru_vllm.connector import MaruConnectorMetadata, MaruReqMeta

        worker, _ = self._make_worker()
        worker._write_behind = True
        kernel = ("ops",) * 6
        worker._packed_store_kernel_ctx = lambda attn: kernel
        worker._store_packed_slabs_write_behind = MagicMock()
        attn = self._flash_attn()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        metadata = MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=list(range(self.PROMPT)),
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )

        for layer_name, kv_layer in zip(names, self._kv_layers(), strict=True):
            worker.save_kv_layer(layer_name, kv_layer, attn, metadata)

        worker._store_packed_slabs_write_behind.assert_not_called()
        assert worker._queued_store_batches == [(kernel, metadata)]

        worker.get_finished_saving(set())

        worker._store_packed_slabs_write_behind.assert_called_once_with(
            kernel, metadata
        )
        assert worker._queued_store_batches == []

    def _store_meta(self):
        from maru_vllm.connector import MaruConnectorMetadata, MaruReqMeta

        return MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=list(range(self.PROMPT)),
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )

    def test_draft_layers_are_stored_after_the_forward(self):
        """A DSpark draft layer that never calls save_kv_layer still lands in
        each chunk's slab, stored from wait_for_save."""
        worker, store = self._make_worker(store_after_forward=True)
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        worker._packed_store_kernel_ctx = lambda attn: None  # per-layer fallback
        attn = self._flash_attn()
        meta = self._store_meta()

        # The target's layers call save_kv_layer; the last, the drafter's, not.
        # Each call writes its layer into the chunks' slabs, as without DSpark.
        chunk_keys = cxl_object_keys(list(range(self.PROMPT)), self.CHUNK)
        for name, kv in zip(names[:-1], kv_layers[:-1], strict=True):
            worker.save_kv_layer(name, kv, attn, meta)
        assert store == {}
        assert set(worker._pending_slabs) == set(chunk_keys)

        worker.wait_for_save(meta)

        assert set(store) == set(chunk_keys)
        assert worker._pending_slabs == {}
        slots = worker._build_slot_mapping([0, 1, 2, 3], self.PROMPT)
        for ci, key in enumerate(chunk_keys):
            slab = torch.frombuffer(bytearray(store[key]), dtype=torch.float32)
            slab = slab.view(2, self.NUM_LAYERS, self.CHUNK, 1)
            chunk_slots = slots[ci * self.CHUNK : (ci + 1) * self.CHUNK]
            for li, kv in enumerate(kv_layers):
                expected = kv.reshape(2, -1, 1)[:, chunk_slots]
                assert torch.equal(slab[:, li], expected), f"chunk {ci} layer {li}"

    def test_dspark_layers_that_all_save_store_from_the_last_call(self):
        """When the drafter runs eagerly every layer calls save_kv_layer, and
        the chunks are stored from the last call, as without DSpark;
        wait_for_save adds nothing."""
        worker, store = self._make_worker(store_after_forward=True)
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        worker._packed_store_kernel_ctx = lambda attn: None  # per-layer fallback
        attn = self._flash_attn()
        meta = self._store_meta()

        for name, kv in zip(names, kv_layers, strict=True):
            worker.save_kv_layer(name, kv, attn, meta)
        chunk_keys = cxl_object_keys(list(range(self.PROMPT)), self.CHUNK)
        assert set(store) == set(chunk_keys)
        allocs = worker._handler.alloc.call_count

        worker.wait_for_save(meta)

        assert set(store) == set(chunk_keys)
        assert worker._handler.alloc.call_count == allocs

    def _dspark_kernel_worker(self, write_behind):
        worker, _ = self._make_worker(store_after_forward=True)
        worker._write_behind = write_behind
        kernel = ("ops",) * 6
        worker._packed_store_kernel_ctx = lambda attn: kernel
        worker._store_packed_slabs = MagicMock()
        worker._store_packed_slabs_write_behind = MagicMock()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, self._kv_layers(), strict=True))
        return worker, kernel

    @pytest.mark.parametrize("write_behind", [False, True])
    def test_dspark_kernel_store_runs_once_after_the_forward(self, write_behind):
        """With the drafter's layer missing, nothing is stored or queued from
        save_kv_layer; wait_for_save stores the step once, a write-behind
        store launched at once."""
        worker, kernel = self._dspark_kernel_worker(write_behind)
        attn = self._flash_attn()
        meta = self._store_meta()

        for name, kv in list(worker._kv_caches.items())[:-1]:
            worker.save_kv_layer(name, kv, attn, meta)
        worker._store_packed_slabs.assert_not_called()
        worker._store_packed_slabs_write_behind.assert_not_called()
        assert worker._queued_store_batches == []

        worker.wait_for_save(meta)

        used, unused = (
            worker._store_packed_slabs_write_behind,
            worker._store_packed_slabs,
        )
        if not write_behind:
            used, unused = unused, used
        used.assert_called_once_with(kernel, meta)
        unused.assert_not_called()
        assert worker._store_layers_seen == set()

    @pytest.mark.parametrize("write_behind", [False, True])
    def test_dspark_kernel_store_of_layers_that_all_save_runs_once(self, write_behind):
        """When every layer calls save_kv_layer the last call stores the step,
        as without DSpark, and wait_for_save does not store it again. A
        write-behind store that the last call queued is launched from
        wait_for_save."""
        worker, kernel = self._dspark_kernel_worker(write_behind)
        attn = self._flash_attn()
        meta = self._store_meta()

        for name, kv in worker._kv_caches.items():
            worker.save_kv_layer(name, kv, attn, meta)
        worker.wait_for_save(meta)

        used, unused = (
            worker._store_packed_slabs_write_behind,
            worker._store_packed_slabs,
        )
        if not write_behind:
            used, unused = unused, used
        used.assert_called_once_with(kernel, meta)
        unused.assert_not_called()
        assert worker._queued_store_batches == []

    def test_dspark_kernel_step_with_nothing_to_store_keeps_no_layers(self):
        """The layers a step saw are dropped at its wait_for_save even when
        the step stores nothing, so they cannot complete a later step."""
        from maru_vllm.connector import MaruConnectorMetadata

        worker, _ = self._dspark_kernel_worker(False)
        attn = self._flash_attn()
        meta = MaruConnectorMetadata(requests=[])

        for name, kv in list(worker._kv_caches.items())[:-1]:
            worker.save_kv_layer(name, kv, attn, meta)
        worker.wait_for_save(meta)

        assert worker._store_layers_seen == set()
        worker._store_packed_slabs.assert_not_called()

    def _load_hook(self, worker, meta):
        """start_load_kv as vLLM 0.29+ calls it in a step without a sync
        load: after the forward, before wait_for_save."""
        forward = SimpleNamespace(no_compile_layers={}, attn_metadata=None)
        worker.start_load_kv(forward, meta)

    def test_dspark_slabs_begun_by_the_hooks_survive_the_load_hook(self):
        """vLLM 0.29+ calls start_load_kv between the forward and
        wait_for_save. The slabs the target's layers began must still be
        there for wait_for_save to complete: no slab is allocated twice."""
        worker, store = self._make_worker(store_after_forward=True)
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        worker._packed_store_kernel_ctx = lambda attn: None  # per-layer fallback
        attn = self._flash_attn()
        meta = self._store_meta()
        chunk_keys = cxl_object_keys(list(range(self.PROMPT)), self.CHUNK)

        for name, kv in zip(names[:-1], kv_layers[:-1], strict=True):
            worker.save_kv_layer(name, kv, attn, meta)
        self._load_hook(worker, meta)
        worker.wait_for_save(meta)

        assert set(store) == set(chunk_keys)
        assert worker._handler.alloc.call_count == len(chunk_keys)
        worker._handler.free.assert_not_called()
        slots = worker._build_slot_mapping([0, 1, 2, 3], self.PROMPT)
        for ci, key in enumerate(chunk_keys):
            slab = torch.frombuffer(bytearray(store[key]), dtype=torch.float32)
            slab = slab.view(2, self.NUM_LAYERS, self.CHUNK, 1)
            chunk_slots = slots[ci * self.CHUNK : (ci + 1) * self.CHUNK]
            for li, kv in enumerate(kv_layers):
                expected = kv.reshape(2, -1, 1)[:, chunk_slots]
                assert torch.equal(slab[:, li], expected), f"chunk {ci} layer {li}"

    def test_dspark_slab_left_incomplete_is_freed_at_wait_for_save(self):
        """With DSpark the step's store ends in wait_for_save, so a slab
        that is still incomplete there (a layer failed mid-step) is freed
        then, not at the next start_load_kv."""
        worker, store = self._make_worker(store_after_forward=True)
        worker._packed_store_kernel_ctx = lambda attn: None
        handle = SimpleNamespace(buf=memoryview(bytearray(4)))
        worker._pending_slabs["chunk-a"] = (handle, {1})
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, self._kv_layers(), strict=True))

        from maru_vllm.connector import MaruConnectorMetadata

        worker.wait_for_save(MaruConnectorMetadata(requests=[]))

        assert worker._pending_slabs == {}
        worker._handler.free.assert_called_once_with(handle)

    def test_dspark_kernel_store_from_the_last_call_is_not_repeated(self):
        """Every layer called, so the last call stored the step. The
        start_load_kv that vLLM makes before wait_for_save must not make
        wait_for_save store it again."""
        worker, kernel = self._dspark_kernel_worker(False)
        attn = self._flash_attn()
        meta = self._store_meta()

        for name, kv in worker._kv_caches.items():
            worker.save_kv_layer(name, kv, attn, meta)
        self._load_hook(worker, meta)
        worker.wait_for_save(meta)

        worker._store_packed_slabs.assert_called_once_with(kernel, meta)

    def test_dspark_kernel_store_of_a_missing_layer_survives_the_load_hook(self):
        """start_load_kv between the forward and wait_for_save does not make
        wait_for_save lose track of the step: it still stores once."""
        worker, kernel = self._dspark_kernel_worker(False)
        attn = self._flash_attn()
        meta = self._store_meta()

        for name, kv in list(worker._kv_caches.items())[:-1]:
            worker.save_kv_layer(name, kv, attn, meta)
        self._load_hook(worker, meta)
        worker.wait_for_save(meta)

        worker._store_packed_slabs.assert_called_once_with(kernel, meta)
        assert worker._store_layers_seen == set()

    def test_dspark_write_behind_store_queued_after_get_finished_is_launched(self):
        """vLLM 0.33+ calls get_finished_saving before the drafter. A store
        that the drafter's last save_kv_layer call queues would then wait
        for the next step, when the request's blocks may be another's:
        wait_for_save launches it."""
        worker, kernel = self._dspark_kernel_worker(True)
        attn = self._flash_attn()
        meta = self._store_meta()
        layers = list(worker._kv_caches.items())

        for name, kv in layers[:-1]:
            worker.save_kv_layer(name, kv, attn, meta)
        worker.get_finished_saving(set())
        worker.save_kv_layer(*layers[-1], attn, meta)
        assert worker._queued_store_batches == [(kernel, meta)]

        worker.wait_for_save(meta)

        worker._store_packed_slabs_write_behind.assert_called_once_with(kernel, meta)
        assert worker._queued_store_batches == []

    def test_a_cuda_error_after_the_forward_stops_the_worker(self):
        """A CUDA error making the store's kernel context stops the worker, as
        from save_kv_layer; the next wait_for_save raises before it stores."""
        worker, store = self._make_worker(store_after_forward=True)
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, self._kv_layers(), strict=True))
        worker._packed_store_kernel_ctx = MagicMock(side_effect=cuda_error())
        worker._store_packed_slabs = MagicMock()
        meta = self._store_meta()

        with pytest.raises(_UnconfirmedCopyError, match="could not be confirmed"):
            worker.wait_for_save(meta)
        assert worker._stopped is not None

        with pytest.raises(_UnconfirmedCopyError):
            worker.wait_for_save(meta)
        worker._packed_store_kernel_ctx.assert_called_once()
        worker._store_packed_slabs.assert_not_called()
        assert store == {}

    def test_without_dspark_wait_for_save_stores_nothing(self):
        """A single-group model stores from save_kv_layer, as before."""
        worker, store = self._make_worker()
        assert not worker.stores_after_forward
        worker._packed_store_kernel_ctx = lambda attn: None
        worker._kv_caches = dict(
            zip(
                [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)],
                self._kv_layers(),
                strict=True,
            )
        )

        worker.wait_for_save(self._store_meta())

        assert store == {}
        worker._handler.alloc.assert_not_called()

    def test_kernel_ctx_caching_contract(self):
        """_packed_store_kernel_ctx resolves once and caches the outcome:
        empty caches -> unresolved (re-probed later), unusable kernel ->
        unusable flag (never re-probed), usable -> tuple reused without rebuild."""
        worker, _ = self._make_worker()
        attn = self._flash_attn()

        # Not registered yet: unresolved, not cached.
        assert worker._packed_store_kernel_ctx(attn) is None
        assert worker._store_kernel_ctx is None

        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))

        # Unusable (CPU tensors fail the device gate): cached separately,
        # the probe is never repeated.
        probe = MagicMock(wraps=worker._packed_load_kernel_ctx)
        worker._packed_load_kernel_ctx = probe
        assert worker._packed_store_kernel_ctx(attn) is None
        assert worker._store_kernel_ctx is None
        assert worker._store_kernel_unusable is True
        assert worker._packed_store_kernel_ctx(attn) is None
        assert probe.call_count == 1

        # Usable: the resolved tuple is cached and reused without rebuild.
        worker2, _ = self._make_worker()
        worker2._kv_caches = dict(zip(names, kv_layers, strict=True))
        sentinel = ("ops",) * 6
        worker2._packed_load_kernel_ctx = MagicMock(return_value=sentinel)
        assert worker2._packed_store_kernel_ctx(attn) is sentinel
        assert worker2._packed_store_kernel_ctx(attn) is sentinel
        assert worker2._packed_load_kernel_ctx.call_count == 1

    def test_node_kernel_ctx_waits_for_page_locked_pools(self):
        """On maru_node the kernel is decided only once the node's pools are
        page-locked: a node adds its first pool when stores ask for room, so
        deciding at the first store would fall back to the per-layer path
        for good."""
        worker, _ = self._make_worker()
        attn = self._flash_attn()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, self._kv_layers(), strict=True))
        worker._node_mode = True
        locked = False
        worker._handler.storage_gpu_accessible = lambda: locked
        sentinel = ("ops",) * 6
        # Like the real probe: no kernel over pageable node buffers
        worker._packed_load_kernel_ctx = MagicMock(
            side_effect=lambda *args, **kwargs: sentinel if locked else None
        )

        assert worker._packed_store_kernel_ctx(attn) is None
        assert worker._store_kernel_unusable is False
        worker._packed_load_kernel_ctx.assert_not_called()

        locked = True
        assert worker._packed_store_kernel_ctx(attn) is sentinel
        assert worker._store_kernel_ctx is sentinel

    def test_kernel_store_dedupes_shared_prefix_across_requests(self):
        """Two same-step requests sharing a prefix store each chunk once."""
        from maru_vllm.connector import (
            MaruConnectorMetadata,
            MaruReqMeta,
        )

        worker, store = self._make_worker()
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        token_ids = list(range(self.PROMPT))

        def _req(rid):
            return MaruReqMeta(
                req_id=rid,
                token_ids=token_ids,
                block_ids=[0, 1, 2, 3],
                is_store=True,
                num_scheduled_tokens=self.PROMPT,
                num_computed_tokens=0,
            )

        meta = MaruConnectorMetadata(requests=[_req("r1"), _req("r2")])
        worker._store_packed_slabs(kernel, meta)

        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(store.keys()) == set(chunk_keys)
        assert kernel[0].multi_layer_kv_transfer.call_count == len(chunk_keys)
        assert worker._handler.batch_store.call_count == 1

    def test_kernel_store_frees_handles_when_batch_store_raises(self):
        """A batch_store RPC exception must not leak the slab handles."""
        from maru_vllm.connector import MaruConnectorMetadata, MaruReqMeta

        worker, _ = self._make_worker()
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        allocated = []
        worker._handler.alloc.side_effect = lambda n: (
            allocated.append(SimpleNamespace(buf=memoryview(bytearray(n))))
            or allocated[-1]
        )
        worker._handler.batch_store.side_effect = RuntimeError("connection lost")
        freed = []
        worker._handler.free.side_effect = freed.append

        meta = MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=list(range(self.PROMPT)),
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )
        worker._store_packed_slabs(kernel, meta)
        assert len(allocated) == 2  # one slab per chunk
        assert freed == allocated  # every handle returned on the except path
        assert worker._stored_keys == set()

    def test_kernel_store_registers_nothing_whose_copy_failed(self):
        """A slab whose copy cannot be confirmed is not registered (another
        instance would read incomplete KV as a hit) and not freed (the copy
        may still write it)."""
        if not torch.cuda.is_available():
            pytest.skip("needs CUDA")
        from maru_vllm.connector import MaruConnectorMetadata, MaruReqMeta

        worker, store = self._make_worker()
        kv_layers = [kv.cuda() for kv in self._kv_layers()]
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        allocated = []
        worker._handler.alloc.side_effect = lambda n: (
            allocated.append(SimpleNamespace(buf=memoryview(bytearray(n))))
            or allocated[-1]
        )
        freed = []
        worker._handler.free.side_effect = freed.append
        device = kv_layers[0].device
        worker._sync_store_stream = FailingSyncStream(torch.cuda.Stream(device))
        worker._sync_store_stream_device = device

        meta = MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=list(range(self.PROMPT)),
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )
        with pytest.raises(RuntimeError, match="injected"):
            worker._store_packed_slabs(kernel, meta)
        assert len(allocated) == 2  # one slab per chunk
        worker._handler.batch_store.assert_not_called()
        assert store == {}
        assert worker._stored_keys == set()
        assert freed == []
        assert all(holds(worker, h) for h in allocated)

    def test_kernel_store_writes_kv2ltd_slab_roundtrip(self):
        """_store_packed_slabs: one kernel D2H per chunk, one key per chunk,
        and the slab roundtrips through _load_packed bit-exactly."""
        from maru_handler.memory.types import MemoryInfo
        from maru_vllm.connector import (
            MaruConnectorMetadata,
            MaruReqMeta,
        )

        worker, store = self._make_worker()
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        token_ids = list(range(self.PROMPT))

        meta = MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=token_ids,
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )
        worker._store_packed_slabs(kernel, meta)

        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(store.keys()) == set(chunk_keys)
        assert kernel[0].multi_layer_kv_transfer.call_count == len(chunk_keys)
        slab_bytes = self.NUM_LAYERS * (2 * self.CHUNK * 1 * 4)
        assert all(len(store[ck]) == slab_bytes for ck in chunk_keys)

        # Roundtrip through the real _load_packed (CPU fallback inject).
        attn = self._flash_attn()
        slab_infos = [
            MemoryInfo(view=memoryview(bytearray(store[ck])), region_id=i, page_index=0)
            for i, ck in enumerate(chunk_keys)
        ]
        dst_layers = [torch.zeros_like(kv) for kv in kv_layers]
        packed_layers = [
            (names[li], dst_layers[li], li) for li in range(self.NUM_LAYERS)
        ]
        slot_mapping = worker._build_slot_mapping([0, 1, 2, 3], self.PROMPT)
        req = MaruReqMeta(
            req_id="r1",
            token_ids=token_ids,
            block_ids=[0, 1, 2, 3],
            is_store=False,
            num_matched_chunks=len(chunk_keys),
        )
        worker._load_packed(
            packed_layers,
            [(req, len(chunk_keys), slot_mapping, slab_infos)],
            attn,
        )
        for li in range(self.NUM_LAYERS):
            assert torch.equal(dst_layers[li], kv_layers[li]), f"layer {li} mismatch"

    def test_kernel_store_chunked_prefill_stores_only_completed_chunks(self):
        """Chunked prefill: only chunks completed this step are transferred,
        and absolute slot positions are used (mirrors 023ece2 semantics)."""
        from maru_vllm.connector import (
            MaruConnectorMetadata,
            MaruReqMeta,
        )

        worker, store = self._make_worker()
        kv_layers = self._kv_layers()
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        token_ids = list(range(self.PROMPT))
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)

        def _meta(computed, scheduled):
            return MaruConnectorMetadata(
                requests=[
                    MaruReqMeta(
                        req_id="r1",
                        token_ids=token_ids,
                        block_ids=[0, 1, 2, 3],
                        is_store=True,
                        num_scheduled_tokens=scheduled,
                        num_computed_tokens=computed,
                    )
                ]
            )

        # Step 1 covers tokens [0, 12): only chunk 0 completes (boundary
        # straddler is left for the finishing step).
        worker._store_packed_slabs(kernel, _meta(0, 12))
        assert set(store.keys()) == {chunk_keys[0]}
        # Step 2 covers tokens [12, 16): chunk 1 completes; chunk 0 skipped
        # via _stored_keys.
        worker._store_packed_slabs(kernel, _meta(12, 4))
        assert set(store.keys()) == set(chunk_keys)
        assert kernel[0].multi_layer_kv_transfer.call_count == 2

    @pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
    def test_write_behind_gpu_store_reports_completion(self):
        """Exercise staged D2H and background registration."""
        import time as _time

        from maru_vllm.connector import (
            MaruConnectorMetadata,
            MaruReqMeta,
        )

        worker, store = self._make_worker()
        worker._write_behind = True
        kv_layers = [kv.cuda() for kv in self._kv_layers()]
        names = [f"model.layers.{i}.self_attn" for i in range(self.NUM_LAYERS)]
        worker._kv_caches = dict(zip(names, kv_layers, strict=True))
        kernel = self._fake_store_kernel(kv_layers)
        token_ids = list(range(self.PROMPT))
        meta = MaruConnectorMetadata(
            requests=[
                MaruReqMeta(
                    req_id="r1",
                    token_ids=token_ids,
                    block_ids=[0, 1, 2, 3],
                    is_store=True,
                    num_scheduled_tokens=self.PROMPT,
                    num_computed_tokens=0,
                )
            ]
        )

        worker._store_packed_slabs_write_behind(kernel, meta)
        done = worker.get_finished_saving({"r1"})
        deadline = _time.monotonic() + 5.0
        while done is None and _time.monotonic() < deadline:
            _time.sleep(0.01)
            done = worker.get_finished_saving(set())

        assert done == {"r1"}
        chunk_keys = cxl_object_keys(token_ids, self.CHUNK)
        assert set(store) == set(chunk_keys)
        assert kernel[0].multi_layer_kv_transfer.call_count == len(chunk_keys)
        assert worker._pending_store_keys == set()
        assert worker._request_pending_store_keys == {}
        worker.shutdown()

    def test_kv2ltd_slab_scatter_contract(self):
        """Pin the KV_2LTD slab ↔ paged-buffer scatter contract the no-staging
        kernel relies on (design note P6 v2 시도 3).

        Mirrors LMCache python_ops_fallback.multi_layer_kv_transfer's
        non-mla/non-flashinfer H2D branch:
            paged_tensor.index_copy_(1, slots, key_value[:, layer, valid, :])
        i.e. for engine_kv_format NL_X_TWO_NB_BS_NH_HS the slab must be
        [2, num_layers, tokens, hidden] and each layer's paged buffer
        [2, page_buffer_size, hidden]. If our _save_kv_layer_packed layout ever
        diverges from this, the (bit-exact) assertion breaks. The real c_ops
        kernel is validated end-to-end by the device benchmark.
        """
        num_layers, ct, hidden = 3, self.CHUNK, 2
        page_buffer_size = 32
        slab = torch.arange(2 * num_layers * ct * hidden, dtype=torch.float32).reshape(
            2, num_layers, ct, hidden
        )  # KV_2LTD, as _save_kv_layer_packed writes
        paged = [torch.zeros(2, page_buffer_size, hidden) for _ in range(num_layers)]
        slots = torch.arange(ct, dtype=torch.long) + 5

        # The exact operation the kernel performs, per layer.
        for li in range(num_layers):
            paged[li].index_copy_(1, slots, slab[:, li, :, :])

        for li in range(num_layers):
            for ti in range(ct):
                assert torch.equal(paged[li][:, int(slots[ti]), :], slab[:, li, ti, :])


# =============================================================================
# start_load_kv early-return safety and step-boundary state reset
# =============================================================================


class TestStartLoadKvEarlyReturnSafety:
    """Early returns must release waiting requests and reset per-step state.

    ``start_load_kv`` can return before iterating ``metadata.requests``
    (worker handler in connect backoff, no attention layers). Requests in
    WAITING_FOR_REMOTE_KVS must be released for recomputation
    to recompute via ``get_finished_loading``/``take_failed_load_blocks``
    instead of hanging. Independently, the previous step's packed-store
    dispatch state (``_store_layers_seen``, incomplete ``_pending_slabs``)
    must be reset at the step boundary even when the method bails out early.
    """

    def _make_worker(self):
        return make_worker(block_size=4, kv_chunk_tokens=8)

    def _worker_in_backoff(self):
        import time as _time

        worker = self._make_worker()
        worker._handler = None
        worker._handler_retry_after = _time.monotonic() + 60.0
        return worker

    def _metadata(self, is_async=True):
        return load_metadata(
            token_ids=list(range(16)),
            block_ids=[0, 1, 2, 3],
            num_matched_chunks=2,
            async_load=is_async,
        )

    def _forward(self, with_layer=True):
        layers = {}
        if with_layer:
            layers["model.layers.0.self_attn"] = SimpleNamespace(
                kv_cache=torch.zeros(2, 4, 4, 1)
            )
        return SimpleNamespace(no_compile_layers=layers, attn_metadata=None)

    def test_handler_outage_degrades_async_load_to_recompute(self):
        worker = self._worker_in_backoff()

        worker.start_load_kv(self._forward(), self._metadata())

        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == {0, 1, 2, 3}

    def test_no_attention_layers_degrades_async_load_to_recompute(self):
        worker = self._make_worker()
        worker._handler = MagicMock()

        worker.start_load_kv(self._forward(with_layer=False), self._metadata())

        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == {0, 1, 2, 3}

    def test_sync_load_unaffected_by_handler_outage(self):
        worker = self._worker_in_backoff()

        worker.start_load_kv(self._forward(), self._metadata(is_async=False))

        assert worker.get_finished_loading() is None
        assert worker.take_failed_load_blocks() == set()

    def test_zero_matched_chunks_degrades_async_load_to_recompute(self):
        """A request waiting for KV needs a completion even with zero chunks.

        `update_state_after_alloc` defaults its match result to 0 when the
        entry is missing, so the scheduler can emit an async load with
        `num_matched_chunks=0`. The worker reaches its request loop normally
        in that case — the early returns never fire — so the loop itself has
        to report the request or it stays waiting forever.
        """
        worker = self._make_worker()
        worker._handler = MagicMock()
        metadata = self._metadata()
        metadata.requests[0].num_matched_chunks = 0

        worker.start_load_kv(self._forward(), metadata)

        assert worker.get_finished_loading() == {"r1"}
        assert worker.take_failed_load_blocks() == {0, 1, 2, 3}

    def test_zero_matched_chunks_sync_load_unaffected(self):
        worker = self._make_worker()
        worker._handler = MagicMock()
        metadata = self._metadata(is_async=False)
        metadata.requests[0].num_matched_chunks = 0

        worker.start_load_kv(self._forward(), metadata)

        assert worker.get_finished_loading() is None
        assert worker.take_failed_load_blocks() == set()

    def test_carried_store_layer_state_cleared_at_step_boundary(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        worker._handler = MagicMock()
        worker._num_layers = 4
        worker._store_layers_seen.update({2, 3})

        worker.start_load_kv(self._forward(), MaruConnectorMetadata())

        assert worker._store_layers_seen == set()

    def test_store_layer_state_cleared_even_in_handler_outage(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker_in_backoff()
        worker._store_layers_seen.update({2, 3})

        worker.start_load_kv(self._forward(), MaruConnectorMetadata())

        assert worker._store_layers_seen == set()

    def test_stale_pending_slab_reclaimed_at_step_boundary(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._make_worker()
        handler = MagicMock()
        worker._handler = handler
        handle = SimpleNamespace(buf=memoryview(bytearray(4)))
        worker._pending_slabs["chunk-a"] = (handle, {1})

        worker.start_load_kv(self._forward(), MaruConnectorMetadata())

        assert worker._pending_slabs == {}
        handler.free.assert_called_once_with(handle)

    def test_slab_orphaned_through_outage_is_freed_on_recovery(self):
        """An outage must neither leak the handle nor leave it reusable.

        The sweep cannot free a handle while the handler is down, so it
        queues it. Leaving the entry in ``_pending_slabs`` instead would let
        a later layer of the same chunk — once the handler recovers
        mid-step — resume writing into a slab that was already condemned,
        mixing planes written in different steps.
        """
        from maru_vllm.connector import MaruConnectorMetadata

        worker = self._worker_in_backoff()
        handle = SimpleNamespace(buf=memoryview(bytearray(4)))
        worker._pending_slabs["chunk-a"] = (handle, {1})

        worker.start_load_kv(self._forward(), MaruConnectorMetadata())
        assert worker._pending_slabs == {}  # not reusable by a later layer
        assert worker._orphan_slab_handles == [handle]  # but not leaked

        handler = MagicMock()
        worker._handler = handler
        worker.start_load_kv(self._forward(), MaruConnectorMetadata())
        assert worker._orphan_slab_handles == []
        handler.free.assert_called_once_with(handle)


# =============================================================================
# Event-gated release of in-flight load references
# =============================================================================


class TestActiveLoadRefsRelease:
    """Load-batch refs are dropped only after their queued copies complete.

    Under vLLM async scheduling the next step's ``start_load_kv`` can run
    while the previous step's H2D copies are still queued on the load
    stream; releasing the pinned slot mappings and CXL mmap views on that
    time basis (instead of event completion) would let the copies read
    freed memory.
    """

    def _make_worker(self):
        return make_worker(block_size=4, kv_chunk_tokens=8)

    def test_pending_batch_survives_release(self):
        worker = self._make_worker()
        done = MagicMock()
        done.query.return_value = True
        pending = MagicMock()
        pending.query.return_value = False
        kept_refs = ["cxl-view"]
        worker._active_load_refs = [(done, ["drained-view"]), (pending, kept_refs)]

        worker._release_completed_load_refs()

        assert worker._active_load_refs == [(pending, kept_refs)]

    def test_completed_batches_all_drop(self):
        worker = self._make_worker()
        done = MagicMock()
        done.query.return_value = True
        worker._active_load_refs = [(done, ["a"]), (done, ["b"])]

        worker._release_completed_load_refs()

        assert worker._active_load_refs == []


# =============================================================================
# A full-prompt hit has to leave the engine something to run
# =============================================================================


class TestFullPromptHitLeavesWorkForTheEngine:
    """vLLM kills the engine when a scheduled request has nothing left to run.

    ``scheduler.py`` computes ``num_new_tokens = request.num_tokens -
    num_computed_tokens`` and asserts it is positive. A connector that reports
    every prompt token as an external hit drives that to zero, and the engine
    core dies with ``AssertionError`` rather than serving the request.

    The case is reached whenever the prompt length is an exact multiple of the
    chunk size, because then the chunk keys cover the prompt with no remainder.
    Prompts of 8,192 and 32,768 tokens against 256-token chunks are exactly
    that, which is why a workload built on round input sizes meets it and one
    built on arbitrary lengths never does.
    """

    CHUNK = 8
    BLOCK = 4

    def _make_scheduler(self):
        scheduler = make_scheduler(
            block_size=self.BLOCK, kv_chunk_tokens=self.CHUNK, extra_config={}
        )
        scheduler._handler = MagicMock()
        return scheduler

    @staticmethod
    def _request(num_tokens: int):
        return SimpleNamespace(
            request_id="r1", prompt_token_ids=list(range(num_tokens))
        )

    @pytest.mark.parametrize("num_tokens", [64, 128, 256])
    def test_exact_multiple_prompt_keeps_a_token_to_compute(self, num_tokens):
        scheduler = self._make_scheduler()
        scheduler._handler.batch_exists.return_value = [True] * (
            num_tokens // self.CHUNK
        )
        matched, _ = scheduler.get_num_new_matched_tokens(self._request(num_tokens), 0)
        assert matched < num_tokens, (
            f"reported {matched} of {num_tokens} prompt tokens as an external "
            "hit; the scheduler then has no token to run and raises "
            "assert num_new_tokens > 0, killing the engine core"
        )

    @pytest.mark.parametrize("num_tokens", [64, 128, 256])
    def test_reported_count_stays_block_aligned(self, num_tokens):
        scheduler = self._make_scheduler()
        scheduler._handler.batch_exists.return_value = [True] * (
            num_tokens // self.CHUNK
        )
        matched, _ = scheduler.get_num_new_matched_tokens(self._request(num_tokens), 0)
        assert matched % self.BLOCK == 0

    def test_prompt_with_a_partial_last_chunk_is_unchanged(self):
        """The common case keeps reporting every cached chunk."""
        scheduler = self._make_scheduler()
        scheduler._handler.batch_exists.return_value = [True] * 8
        matched, _ = scheduler.get_num_new_matched_tokens(self._request(70), 0)
        assert matched == 64


class TestKvOpsResolution:
    """The placement kernels are resolved once, and their absence is loud.

    An unbuilt extension costs measured throughput but raises nothing, so the
    warning is the only signal a deployment gets. These tests pin that it is
    emitted, that it names the fix, and that it does not repeat per load.
    """

    @staticmethod
    def _reset() -> None:
        import maru_vllm.connector as conn

        conn._kv_ops_module = None
        conn._kv_ops_warned = False

    def teardown_method(self) -> None:
        self._reset()

    def test_returns_module_when_extension_built(self, monkeypatch):
        import maru_vllm.connector as conn

        self._reset()
        stub = SimpleNamespace(is_available=lambda: True, import_error=lambda: None)
        monkeypatch.setitem(__import__("sys").modules, "maru_kv_ops", stub)

        assert conn._resolve_kv_ops() is stub

    def test_caches_the_resolved_module(self, monkeypatch):
        import maru_vllm.connector as conn

        self._reset()
        calls = []

        class Stub:
            @staticmethod
            def is_available():
                calls.append(1)
                return True

            @staticmethod
            def import_error():
                return None

        monkeypatch.setitem(__import__("sys").modules, "maru_kv_ops", Stub)

        assert conn._resolve_kv_ops() is Stub
        assert conn._resolve_kv_ops() is Stub
        assert len(calls) == 1

    def test_unbuilt_extension_warns_once_and_names_the_fix(self, monkeypatch, caplog):
        import maru_vllm.connector as conn

        self._reset()
        stub = SimpleNamespace(
            is_available=lambda: False,
            import_error=lambda: ImportError("no _C"),
        )
        monkeypatch.setitem(__import__("sys").modules, "maru_kv_ops", stub)

        with caplog.at_level("WARNING"):
            assert conn._resolve_kv_ops() is None
            assert conn._resolve_kv_ops() is None

        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert "nvcc" in message
        assert "Reinstall maru" in message

    def test_kernel_ctx_takes_the_fallback_when_unbuilt(self, monkeypatch):
        """An unbuilt extension must reach the per-layer path, not raise."""
        self._reset()
        stub = SimpleNamespace(
            is_available=lambda: False, import_error=lambda: ImportError("no _C")
        )
        monkeypatch.setitem(__import__("sys").modules, "maru_kv_ops", stub)
        worker = make_bare_worker()
        worker._kv_ops = None
        worker._kv_layout = SimpleNamespace(format_name="NL_X_NB_TWO_BS_NH_HS")
        monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
        layer = torch.zeros(2, 2, 4, 1)
        monkeypatch.setattr(
            type(layer), "device", property(lambda _self: torch.device("cuda"))
        )

        assert (
            worker._packed_load_kernel_ctx(
                [("l0", layer, 0)], make_flash_attn_metadata()
            )
            is None
        )


class TestAsyncLoadAdmissionFitsCache:
    """Async loads must leave room for the oldest one to resume.

    A request waiting for its async load holds blocks for its loaded prefix
    only, yet resumes only when its whole prompt fits. vLLM checks that fit
    for each request against the blocks free at that moment, so several
    requests waiting for KV can fill the pool while the oldest still needs more
    blocks. With nothing running, nothing frees a block and the engine stops.
    """

    # 200 tokens with 12 cached chunks: 24 blocks held, 50 needed in all.
    # 100 tokens with 12 cached chunks: 24 held, 25 needed.
    # 60 tokens with 7 cached chunks: 14 held, 15 needed.
    PROMPTS = {"big": (200, 12), "mid": (100, 12), "small": (60, 7)}

    def _engine(self, tmp_path):
        engine = make_vllm_scheduler(tmp_path, 4, 8, {"maru_async_load": True})
        chunks = dict(self.PROMPTS.values())
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: (
            chunks[len(ids)]
        )
        return engine

    def _add(self, engine, name):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request

        request = Request(
            name,
            list(range(self.PROMPTS[name][0])),
            SamplingParams(max_tokens=1),
            None,
        )
        engine.add_request(request)
        return request

    @staticmethod
    def _finish_loads(engine, req_ids):
        from vllm.v1.outputs import KVConnectorOutput

        engine._update_from_kv_xfer_finished(
            KVConnectorOutput(finished_sending=None, finished_recving=set(req_ids))
        )

    def test_oldest_async_request_resumes(self, tmp_path):
        from vllm.v1.request import RequestStatus

        engine = self._engine(tmp_path)
        requests = [self._add(engine, name) for name in self.PROMPTS]
        engine.schedule()
        is_async = [
            r.request_id
            for r in requests
            if r.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        ]
        assert "big" in is_async

        self._finish_loads(engine, is_async)
        output = engine.schedule()
        assert output.num_scheduled_tokens.get("big", 0) > 0

    def test_request_refused_blocks_keeps_its_place(self, tmp_path):
        # A request can fit the budget yet get no blocks from vLLM while
        # running requests hold them. It must stay ahead of later requests.
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = self._engine(tmp_path)
        chunks = dict(self.PROMPTS.values())
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: (
            chunks.get(len(ids), 0)
        )
        running = Request(
            "running", list(range(64)), SamplingParams(max_tokens=1), None
        )
        engine.add_request(running)  # 16 blocks, nothing in Maru
        engine.schedule()
        self._add(engine, "mid")
        engine.schedule()  # mid waits for its async load
        big, small = self._add(engine, "big"), self._add(engine, "small")
        engine.schedule()  # both wait for the budget, big first
        self._finish_loads(engine, ["mid"])
        for _ in range(3):
            # mid runs; big fits the budget but only 22 blocks are free
            # (63 usable: running holds 16, mid 25; big needs 50).
            engine.schedule()
            assert big.status == RequestStatus.WAITING
            assert small.status == RequestStatus.WAITING
        engine.finish_requests(["running", "mid"], RequestStatus.FINISHED_STOPPED)
        engine.schedule()
        assert big.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        assert small.status == RequestStatus.WAITING  # big 50 + small 15 > 63

    def test_requests_loading_async_alone_still_resume(self, tmp_path):
        from vllm.v1.request import RequestStatus

        engine = self._engine(tmp_path)
        big = self._add(engine, "big")
        engine.schedule()
        assert big.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        self._finish_loads(engine, ["big"])
        assert engine.schedule().num_scheduled_tokens.get("big", 0) > 0

    @pytest.mark.parametrize("method", ["draft_model", "eagle"])
    @pytest.mark.parametrize("prompt_tokens", [200, 201])
    @pytest.mark.parametrize("small_chunks", [4, 5])
    def test_speculative_requests_resume(
        self, tmp_path, method, prompt_tokens, small_chunks
    ):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path, 4, 8, {"maru_async_load": True}, speculative_method=method
        )
        # Prompt-only reservations fit in 63 blocks (50+13 or 51+12),
        # but the oldest needs four more blocks for its draft tokens.
        small_tokens = 52 if prompt_tokens == 200 else 48
        chunks = {prompt_tokens: 12, small_tokens: small_chunks}
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: (
            chunks[len(ids)]
        )
        requests = []
        for name, count in (("big", prompt_tokens), ("small", small_tokens)):
            request = Request(
                name, list(range(count)), SamplingParams(max_tokens=1), None
            )
            engine.add_request(request)
            requests.append(request)
        engine.schedule()
        is_async = [
            r.request_id
            for r in requests
            if r.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        ]
        assert "big" in is_async
        self._finish_loads(engine, is_async)
        assert any(
            engine.schedule().num_scheduled_tokens.get("big", 0) > 0 for _ in range(4)
        )

    @pytest.mark.parametrize("method", ["draft_model", "eagle"])
    def test_single_speculative_request_at_model_limit(self, tmp_path, method):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path,
            4,
            8,
            {"maru_async_load": True},
            speculative_method=method,
            max_model_len=252,
        )
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: 12
        request = Request("big", list(range(251)), SamplingParams(max_tokens=1), None)
        engine.add_request(request)
        engine.schedule()
        assert request.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        self._finish_loads(engine, ["big"])
        assert engine.schedule().num_scheduled_tokens.get("big", 0) > 0

    def test_ngram_does_not_reserve_draft_model_slots(self, tmp_path):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path, 4, 8, {"maru_async_load": True}, speculative_method="ngram"
        )
        chunks = {200: 12, 52: 6}
        sched = engine.connector._scheduler
        sched._count_matched_chunks = lambda ids, keys=None: chunks[len(ids)]
        requests = [
            Request(name, list(range(count)), SamplingParams(max_tokens=1), None)
            for name, count in (("big", 200), ("small", 52))
        ]
        for request in requests:
            engine.add_request(request)
        engine.schedule()
        # Without lookahead slots both prompts fit (50 + 13 of 63 blocks), so
        # Maru holds neither back. Whether small loads async too is vLLM's call:
        # 0.31+ reserves every speculative method's draft slots for an async
        # load itself (Scheduler._spec_decode_step_blocks), older vLLM none.
        assert sched._num_lookahead_tokens == 0
        assert not sched._admission_waiters
        assert requests[0].status == RequestStatus.WAITING_FOR_REMOTE_KVS
        if not hasattr(engine, "_spec_decode_step_blocks"):
            assert requests[1].status == RequestStatus.WAITING_FOR_REMOTE_KVS

    @pytest.mark.parametrize("method", ["draft_model", "eagle"])
    def test_model_limit_does_not_overreserve_speculative_loads(self, tmp_path, method):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path,
            4,
            8,
            {"maru_async_load": True},
            num_blocks=68,
            speculative_method=method,
            max_model_len=200,
        )
        chunks = {199: 12, 52: 4}
        sched = engine.connector._scheduler
        sched._count_matched_chunks = lambda ids, keys=None: chunks[len(ids)]
        requests = [
            Request(name, list(range(count)), SamplingParams(max_tokens=1), None)
            for name, count in (("big", 199), ("small", 52))
        ]
        for request in requests:
            engine.add_request(request)
        engine.schedule()
        # The model's 200-token limit caps big at 50 blocks. With small's
        # 17 blocks including lookahead, both fit the 67 usable blocks, so
        # Maru admits both. vLLM 0.31+ also reserves big's draft slots
        # itself and may hold small back on its own account.
        assert sched._resume_blocks_by_req.get("big") == 50
        assert not sched._admission_waiters
        assert requests[0].status == RequestStatus.WAITING_FOR_REMOTE_KVS
        if not hasattr(engine, "_spec_decode_step_blocks"):
            assert requests[1].status == RequestStatus.WAITING_FOR_REMOTE_KVS
        is_async = [
            r.request_id
            for r in requests
            if r.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        ]
        self._finish_loads(engine, is_async)
        assert engine.schedule().num_scheduled_tokens.get("big", 0) > 0

    def test_upstream_reservation_allows_overlapping_loads(self, tmp_path):
        import vllm
        from packaging.version import Version
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        if Version(vllm.__version__) < Version("0.23.0"):
            pytest.skip("upstream async-load reservation requires vLLM >= 0.23")
        engine = self._engine(tmp_path)
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: {
            200: 12,
            60: 6,
        }[len(ids)]
        big = self._add(engine, "big")
        engine.schedule()
        request = Request("next", list(range(60)), SamplingParams(max_tokens=1), None)
        engine.add_request(request)
        engine.schedule()
        assert big.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        assert request.status == RequestStatus.WAITING_FOR_REMOTE_KVS

    def _sched(self, num_gpu_blocks=64):
        sched = make_scheduler(4, 8, {"maru_async_load": True})
        sched._num_gpu_blocks = num_gpu_blocks
        chunks = dict(self.PROMPTS.values())
        sched._count_matched_chunks = lambda ids, keys=None: chunks[len(ids)]
        return sched

    def _request(self, name):
        n = self.PROMPTS[name][0]
        return SimpleNamespace(
            request_id=name, prompt_token_ids=list(range(n)), num_tokens=n
        )

    def _start_async_load(self, sched, request):
        matched, load_async = sched.get_num_new_matched_tokens(request, 0)
        assert matched and load_async
        blocks = MagicMock()
        blocks.get_block_ids.return_value = ([0],)
        sched.update_state_after_alloc(request, blocks, matched)

    def test_load_that_would_overfill_the_cache_waits(self):
        sched = self._sched()
        self._start_async_load(sched, self._request("big"))
        mid = self._request("mid")
        assert sched.get_num_new_matched_tokens(mid, 0) == (None, False)
        assert "mid" not in sched._last_match_result

    def test_waiting_request_keeps_its_place(self):
        sched = self._sched()
        big, mid, small = (self._request(n) for n in ("big", "mid", "small"))
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        # 50 + 15 fits 64 only without mid; mid asked first, so small waits.
        sched._num_gpu_blocks = 66
        assert sched.get_num_new_matched_tokens(small, 0)[0] is None
        sched.update_state_after_alloc(big, MagicMock(), 0)  # big resumed
        assert sched.get_num_new_matched_tokens(mid, 0)[1] is True
        assert sched.get_num_new_matched_tokens(small, 0)[1] is True

    def test_let_through_request_waits_until_it_gets_blocks(self):
        sched = self._sched()
        big, mid, small = (self._request(n) for n in ("big", "mid", "small"))
        self._start_async_load(sched, mid)
        assert sched.get_num_new_matched_tokens(big, 0)[0] is None
        assert sched.get_num_new_matched_tokens(small, 0)[0] is None
        sched.update_state_after_alloc(mid, MagicMock(), 0)  # mid resumed
        # big fits the budget, but vLLM has no blocks for it yet.
        assert sched.get_num_new_matched_tokens(big, 0)[1] is True
        assert sched.get_num_new_matched_tokens(small, 0) == (None, False)
        assert sched.get_num_new_matched_tokens(big, 0)[1] is True  # asked again
        assert sched.get_num_new_matched_tokens(small, 0) == (None, False)
        self._start_async_load(sched, big)  # vLLM gave big its blocks
        assert "big" not in sched._admission_waiters

    def test_finished_requests_release_their_room(self):
        sched = self._sched()
        big, mid = self._request("big"), self._request("mid")
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        sched.build_connector_meta(self._finished("big"))
        assert sched.get_num_new_matched_tokens(mid, 0)[1] is True

    def test_abandoned_waiter_stops_blocking(self):
        sched = self._sched(num_gpu_blocks=66)  # big 50 + small 15 fits
        big, mid, small = (self._request(n) for n in ("big", "mid", "small"))
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        assert sched.get_num_new_matched_tokens(small, 0)[0] is None
        sched.build_connector_meta(self._finished("mid"))
        assert sched.get_num_new_matched_tokens(small, 0)[1] is True

    def test_abort_after_match_before_allocation_clears_lookup(self, tmp_path):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.request import Request, RequestStatus

        engine = self._engine(tmp_path)
        chunks = dict(self.PROMPTS.values())
        sched = engine.connector._scheduler
        sched._count_matched_chunks = lambda ids, keys=None: chunks.get(len(ids), 0)
        engine.add_request(
            Request("running", list(range(64)), SamplingParams(max_tokens=1), None)
        )
        engine.schedule()  # 16 of the 63 usable blocks are occupied.
        big = self._add(engine, "big")
        engine.schedule()  # lookup succeeds, but its 50 blocks do not fit.
        assert big.status == RequestStatus.WAITING
        assert "big" in sched._last_match_result

        engine.finish_requests(["big"], RequestStatus.FINISHED_ABORTED)
        engine.schedule()
        assert "big" not in sched._last_match_result
        assert "big" not in sched._admission_waiters
        assert "big" not in sched._resume_blocks_by_req

    def test_failed_load_asked_again_drops_its_old_room(self):
        # A failed load that invalidates the first block sends the request
        # back to WAITING with its blocks freed, and vLLM asks again. It
        # computes without Maru, and its old reservation must not count
        # against the waiter it shares room with.
        sched = self._sched(num_gpu_blocks=70)
        big, mid = self._request("big"), self._request("mid")
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        assert sched.get_num_new_matched_tokens(big, 0) == (0, False)
        assert sched.get_num_new_matched_tokens(mid, 0)[1] is True

    def test_waiter_is_not_looked_up_again_until_it_fits(self):
        sched = self._sched()
        chunks = dict(self.PROMPTS.values())
        lookups = []

        def count(ids, keys=None):
            lookups.append(len(ids))
            return chunks[len(ids)]

        sched._count_matched_chunks = count
        big, mid = self._request("big"), self._request("mid")
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        lookups.clear()
        for _ in range(3):  # vLLM asks again every step
            assert sched.get_num_new_matched_tokens(mid, 0) == (None, False)
        assert lookups == []
        sched.build_connector_meta(self._finished("big"))
        assert sched.get_num_new_matched_tokens(mid, 0)[1] is True
        assert lookups == [100]

    def test_waiter_whose_prefix_is_gone_computes_once_it_fits(self):
        sched = self._sched()
        big, mid = self._request("big"), self._request("mid")
        self._start_async_load(sched, big)
        assert sched.get_num_new_matched_tokens(mid, 0)[0] is None
        # Evicted while it waited.
        sched._count_matched_chunks = lambda ids, keys=None: 0
        # The budget still has no room: mid keeps waiting without a lookup.
        assert sched.get_num_new_matched_tokens(mid, 0) == (None, False)
        sched.build_connector_meta(self._finished("big"))
        assert sched.get_num_new_matched_tokens(mid, 0) == (0, False)
        assert "mid" not in sched._admission_waiters

    @staticmethod
    def _finished(req_id):
        output = fake_scheduler_output()
        output.finished_req_ids = {req_id}
        return output

    def test_budget_uses_installed_vllm_version(self, tmp_path):
        import vllm
        from packaging.version import Version

        engine = self._engine(tmp_path)  # 64 blocks, one kept aside by vLLM
        expected = 63 if Version(vllm.__version__) < Version("0.23.0") else None
        assert engine.connector._scheduler._num_gpu_blocks == expected

    @pytest.mark.parametrize(
        "version,lookahead,expected",
        [
            ("0.22.1", 0, 63),
            ("0.23.0rc1", 0, 63),
            ("0.23.0.dev1", 0, 63),
            ("0.23.0", 0, None),
            ("0.23.0+local", 0, None),
            ("0.23.0.post1", 0, None),
            ("0.28.0", 0, None),
            ("0.23.0", 16, 63),
            ("0.28.0", 16, 63),
            ("unknown", 0, 63),
        ],
    )
    def test_budget_version_boundary(self, monkeypatch, version, lookahead, expected):
        import vllm

        from maru_vllm.connector import _async_load_budget

        monkeypatch.setattr(vllm, "__version__", version)
        config = SimpleNamespace(cache_config=SimpleNamespace(num_gpu_blocks=64))
        assert _async_load_budget(None, config, lookahead) == expected
        assert (
            _async_load_budget(SimpleNamespace(num_blocks=64), config, lookahead)
            == expected
        )

    def test_no_limit_without_block_count(self):
        sched = self._sched(num_gpu_blocks=None)
        self._start_async_load(sched, self._request("big"))
        assert sched.get_num_new_matched_tokens(self._request("mid"), 0)[1] is True


class TestAbortAsyncLoadWriteBehind:
    """Exercise both completion channels against vLLM's scheduler consumer."""

    @pytest.mark.parametrize("overlap", [False, True])
    @pytest.mark.parametrize("write_behind", [False, True])
    @pytest.mark.parametrize("timing", ["pending", "ready", "in_transit", "received"])
    def test_abort_frees_once(self, tmp_path, overlap, write_behind, timing):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.outputs import KVConnectorOutput
        from vllm.v1.request import Request, RequestStatus

        from maru_vllm.connector import MaruKVConnector

        config = {
            "maru_async_load": True,
            "maru_async_store": write_behind,
            "maru_overlap_load_with_compute": overlap,
        }
        # A real vLLM scheduler drives admission, abort and block release, so
        # the test follows the installed vLLM's own retention rules.
        engine = make_vllm_scheduler(tmp_path, 4, 8, config)
        sched = engine.connector._scheduler
        # One chunk of the 8-token prompt is in Maru, so vLLM holds the
        # request in WAITING_FOR_REMOTE_KVS for an async load.
        sched._count_matched_chunks = lambda token_ids, keys=None: 1
        worker = make_worker(4, 8, config)
        facade = SimpleNamespace(_worker=worker, _scheduler=sched)
        pool = engine.kv_cache_manager.block_pool
        free_blocks = pool.get_num_free_blocks()

        request = Request("r1", list(range(8)), SamplingParams(max_tokens=1), None)
        engine.add_request(request)
        engine.schedule()
        assert request.status == RequestStatus.WAITING_FOR_REMOTE_KVS

        def consume(result):
            sending, recving = result
            engine._update_from_kv_xfer_finished(
                KVConnectorOutput(finished_sending=sending, finished_recving=recving)
            )

        early = (None, None)
        if timing != "pending":
            worker._async_load_done.add("r1")
        if timing in ("in_transit", "received"):
            early = MaruKVConnector.get_finished(facade, set())
        if timing == "received":
            consume(early)

        engine.finish_requests("r1", RequestStatus.FINISHED_ABORTED)
        assert request.status == RequestStatus.FINISHED_ABORTED
        if timing != "received" or write_behind:
            assert pool.get_num_free_blocks() < free_blocks
            assert "r1" in engine.requests
        if timing == "in_transit":
            consume(early)

        output = engine.schedule()
        worker.handle_preemptions(output.kv_connector_metadata)
        result = MaruKVConnector.get_finished(facade, output.finished_req_ids)
        if timing == "pending":
            assert result == (None, None)  # No early send frees a live H2D target.
            assert pool.get_num_free_blocks() < free_blocks
            worker._async_load_done.add("r1")
            result = MaruKVConnector.get_finished(facade, set())
        # A second report for the same request would trip vLLM's own
        # ``req_id in self.requests`` assertion inside consume().
        consume(result)
        consume(MaruKVConnector.get_finished(facade, set()))
        assert not engine.requests
        assert pool.get_num_free_blocks() == free_blocks
        assert not worker._recv_only_finished_req_ids
        assert not sched._awaiting_async_load_recv

    def test_recv_only_abort_does_not_wait_for_unrelated_stores(self):
        from maru_vllm.connector import MaruConnectorMetadata

        worker = make_worker(4, 8, {"maru_async_store": True})
        worker._store_stream = MagicMock()
        worker.handle_preemptions(
            MaruConnectorMetadata(recv_only_finished_req_ids={"r1"})
        )
        worker._store_stream.synchronize.assert_not_called()
        # Keep the suppression until vLLM supplies its finished IDs, even if
        # that happens later than the metadata notification.
        assert worker.get_finished_saving(set()) is None
        assert worker.get_finished_saving({"r1"}) is None
        assert not worker._recv_only_finished_req_ids

    def test_received_load_keeps_normal_write_behind_drain(self):
        sched = make_scheduler(4, 8, {"maru_async_store": True})
        worker = make_worker(4, 8, {"maru_async_store": True})
        request = SimpleNamespace(request_id="r1")
        sched._awaiting_async_load_recv.add("r1")
        sched.update_connector_output(SimpleNamespace(finished_recving={"r1"}))
        assert sched.request_finished(request, [0, 1]) == (True, None)
        TestWriteBehindStoreLifecycle._reserve(worker)
        assert worker.get_finished_saving({"r1"}) is None
        worker._complete_write_behind_keys(["k1"], [True])
        assert worker.get_finished_saving(set()) == {"r1"}


@pytest.mark.parametrize("factory", [make_scheduler, make_worker])
@pytest.mark.parametrize("knob", ["maru_async_load", "maru_enable_deferred_loading"])
@pytest.mark.parametrize("version", ["0.14.0", "0.15.1", "0.16.0rc1", "unknown"])
def test_async_loading_rejects_unsafe_vllm(monkeypatch, factory, knob, version):
    import vllm

    monkeypatch.setattr(vllm, "__version__", version)
    with pytest.raises(ValueError, match="requires vLLM >= 0.16.0"):
        factory(4, 8, {knob: True})
    factory(4, 8, {knob: False})  # Synchronous loading retains older support.


@pytest.mark.parametrize("factory", [make_scheduler, make_worker])
@pytest.mark.parametrize("version", ["0.16.0", "0.16.0+local", "0.22.1rc1.dev31"])
def test_async_loading_accepts_supported_vllm(monkeypatch, factory, version):
    import vllm

    monkeypatch.setattr(vllm, "__version__", version)
    factory(4, 8, {"maru_async_load": True})


class _FakeTimingEvent:
    """CUDA timing-event stand-in: completes when told, records a GPU time."""

    def __init__(self, at_ms: float):
        self.at_ms = at_ms
        self.done = False

    def query(self) -> bool:
        return self.done

    def elapsed_time(self, other: "_FakeTimingEvent") -> float:
        return other.at_ms - self.at_ms


class _FakeTraceClock:
    error_ms = 0.0

    def to_mono(self, event):
        return 100.0 + event.at_ms


def _trace_fields(line: str) -> dict[str, str]:
    return dict(field.split("=", 1) for field in line.split() if "=" in field)


class TestRequestTrace:
    """maru_log_timing also writes request-timeline lines to stderr."""

    @pytest.mark.parametrize("timing", [True, False])
    def test_submission_is_traced_before_the_loader_can_start(
        self, monkeypatch, capsys, timing
    ):
        worker = make_worker(4, 8, {"maru_log_timing": timing})
        worker._kv_caches = {"l0": SimpleNamespace(device=torch.device("cuda:0"))}
        worker._num_layers = 1
        monkeypatch.setattr(torch.cuda, "is_available", lambda: True)

        class ImmediateExecutor:
            def submit(self, job, *args):
                # A real executor may start the job before submit returns.
                job(*args)

        worker._async_load_executor = ImmediateExecutor()

        def job(req_meta, layers, device):
            if timing:
                worker._trace_worker_req("job_start", req_meta.req_id)

        monkeypatch.setattr(worker, "_async_load_job", job)
        req_meta = load_req_meta(
            token_ids=list(range(8)), block_ids=[0, 1], num_matched_chunks=1
        )
        assert worker._try_submit_async_load(req_meta)
        events = [line.split()[1] for line in capsys.readouterr().err.splitlines()]
        assert events == (["retrieve_submit", "job_start"] if timing else [])

    def test_enqueue_is_traced_before_a_completed_load_can_be_reported(
        self, monkeypatch, capsys
    ):
        worker = make_worker(4, 8, {"maru_log_timing": True})
        worker._num_layers = 1
        worker._handler = MagicMock()
        worker._handler.batch_retrieve.return_value = [
            SimpleNamespace(view=memoryview(bytearray(2 * 8 * 4)))
        ]
        device = torch.device("cpu")
        worker._async_load_stream = MagicMock()
        worker._async_load_stream_device = device
        monkeypatch.setattr(torch.cuda, "set_device", lambda device: None)
        monkeypatch.setattr(
            torch.cuda, "stream", lambda stream: contextlib.nullcontext()
        )
        monkeypatch.setattr(torch.cuda, "Event", MagicMock)
        monkeypatch.setattr(
            worker, "_pin_slot_mapping_for_async_h2d", lambda slots: slots
        )
        monkeypatch.setattr(worker, "_packed_store_kernel_ctx", lambda attn: None)
        monkeypatch.setattr(worker, "_inject_slab_layers", lambda *args, **kwargs: None)
        monkeypatch.setattr(worker._trace_poller, "add_load", lambda *args: None)
        monkeypatch.setattr(
            worker._trace_poller, "event", lambda *args, **kw: MagicMock()
        )
        # This test isolates publication order; the copy helper is mocked too.
        monkeypatch.setattr(
            worker,
            "_inject_slab_layers",
            lambda *args, trace=None, **kwargs: setattr(trace, "start", MagicMock()),
        )
        ready_at_enqueue = []
        trace = worker._trace_worker_req

        def trace_req(event, req_id, **fields):
            if event == "enqueue":
                # Simulate the engine polling as soon as the copy completes.
                ready_at_enqueue.append(worker.get_finished_loading())
            trace(event, req_id, **fields)

        monkeypatch.setattr(worker, "_trace_worker_req", trace_req)
        req_meta = load_req_meta(
            token_ids=list(range(8)), block_ids=[0, 1], num_matched_chunks=1
        )
        worker._async_load_job(req_meta, [("l0", torch.zeros(2, 2, 4, 1), 0)], device)

        assert ready_at_enqueue == [None]
        assert worker.take_failed_load_blocks() == set()
        assert worker.get_finished_loading() == {"r1"}
        events = [
            line.split()[1]
            for line in capsys.readouterr().err.splitlines()
            if line.startswith("REQ-TRACE")
        ]
        assert events == ["job_start", "maru_rpc", "enqueue", "recv_reported"]

    def test_poller_reports_loads_and_forwards_once_complete(self, monkeypatch, capsys):
        from maru_vllm.connector import _TracePoller

        poller = _TracePoller(clock=_FakeTraceClock())
        start, gate, end = (_FakeTimingEvent(t) for t in (10.0, 16.0, 40.0))
        poller.add_load("r1", start, gate, end, 3_000_000, 2)
        fwd_start, fwd_end = _FakeTimingEvent(0.0), _FakeTimingEvent(9.0)
        waits = [
            (_FakeTimingEvent(1.0), _FakeTimingEvent(3.0)),
            (_FakeTimingEvent(4.0), _FakeTimingEvent(8.0)),
        ]
        poller.add_step(7, 123.0, fwd_start, fwd_end, waits)

        gate.done = True
        poller.poll()
        assert capsys.readouterr().err == ""
        end.done = fwd_end.done = True
        poller.poll()
        poller.poll()

        lines = capsys.readouterr().err.splitlines()
        assert len(lines) == 2
        load = _trace_fields(next(x for x in lines if x.startswith("GPU-LOAD-QOS")))
        assert (load["req"], load["bytes"], load["gate_layer"]) == (
            "r1",
            "3000000",
            "2",
        )
        assert (float(load["dur_ms"]), float(load["hold_ms"])) == (30.0, 6.0)
        assert float(load["GBps"]) == pytest.approx(0.1)
        assert float(load["gate_mono"]) <= float(load["end_mono"])
        step = _trace_fields(next(x for x in lines if x.startswith("STEP-GPU")))
        assert (step["wstep"], step["waits"]) == ("7", "2")
        assert (float(step["fwd_ms"]), float(step["layer_wait_ms"])) == (9.0, 6.0)

    def test_poller_timestamps_do_not_depend_on_observation_delay(self, capsys):
        from maru_vllm.connector import _TracePoller

        poller = _TracePoller(clock=_FakeTraceClock())
        start, gate, end = (_FakeTimingEvent(t) for t in (0.0, 1.0, 2.0))
        gate.done = end.done = True
        poller.add_load("r1", start, gate, end, 1024, 1)
        time.sleep(0.01)  # Poll well after the events actually completed.
        poller.poll()
        load = _trace_fields(capsys.readouterr().err.strip())
        assert float(load["start_mono"]) == 100.0
        assert float(load["gate_mono"]) == 101.0
        assert float(load["end_mono"]) == 102.0

    def test_shutdown_flushes_completed_records_without_starting_a_thread(self, capsys):
        from maru_vllm.connector import _TracePoller

        poller = _TracePoller(clock=_FakeTraceClock())
        start, gate, end = (_FakeTimingEvent(t) for t in (0.0, 1.0, 2.0))
        poller.add_load("r1", start, gate, end, 1024, 1)
        gate.done = end.done = True
        with patch("threading.Thread.start", side_effect=RuntimeError("no threads")):
            poller.shutdown()
        assert poller._closed
        assert capsys.readouterr().err.count("GPU-LOAD-QOS") == 1
        poller.add_load("after-shutdown", start, gate, end, 1024, 1)
        poller.add_step(2, 0.0, start, end, [])
        poller.shutdown()
        assert capsys.readouterr().err == ""

    def test_worker_shutdown_drains_copies_before_closing_the_poller(self):
        worker = make_worker(4, 8, {"maru_log_timing": True})
        order = []
        stream = MagicMock()
        stream.synchronize.side_effect = lambda: order.append("drain")
        worker._layerwise_streams = [stream]
        worker._trace_poller.shutdown = lambda: order.append("trace")
        worker._handler = MagicMock()
        worker._handler.close.side_effect = lambda: order.append("unmap")

        worker.shutdown()

        assert order == ["drain", "trace", "unmap"]

    def test_scheduler_drops_finished_and_preempted_loads(self, capsys):
        scheduler = make_scheduler(4, 8, {"maru_log_timing": True})
        scheduler._trace_loads.update(("finished", "preempted", "waiting"))
        output = fake_scheduler_output()
        output.total_num_scheduled_tokens = 0
        output.finished_req_ids = {"finished"}
        output.preempted_req_ids = {"preempted"}

        scheduler.build_connector_meta(output)

        assert scheduler._trace_loads == {"waiting"}
        assert _trace_fields(capsys.readouterr().err.strip())["loading"] == "1"

    @pytest.mark.parametrize("timing", [False, True])
    def test_reset_and_reload_in_one_step_keeps_the_new_load(
        self, tmp_path, capsys, timing
    ):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.outputs import KVConnectorOutput
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path,
            4,
            8,
            {
                "maru_async_load": True,
                "maru_overlap_load_with_compute": True,
                "maru_log_timing": timing,
            },
        )
        # Older schedulers do not report reset preemptions in the next output,
        # so they cannot exercise this same-step cleanup regression.
        if not hasattr(engine, "reset_preempted_req_ids"):
            pytest.skip("vLLM scheduler does not report reset preemptions")
        scheduler = engine.connector._scheduler
        scheduler._count_matched_chunks = lambda ids, keys=None: 1
        request = Request("r1", list(range(8)), SamplingParams(max_tokens=8), None)
        engine.add_request(request)
        engine.schedule()
        engine._update_from_kv_xfer_finished(KVConnectorOutput(finished_recving={"r1"}))
        engine.schedule()
        assert request.status == RequestStatus.RUNNING

        engine.reset_prefix_cache(reset_running_requests=True)
        reloading = engine.schedule()
        assert reloading.preempted_req_ids == {"r1"}
        assert request.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        assert "r1" in scheduler._awaiting_async_load_recv
        assert "r1" in scheduler._async_layerwise_waiting
        capsys.readouterr()

        engine._update_from_kv_xfer_finished(KVConnectorOutput(finished_recving={"r1"}))
        resumed = engine.schedule()
        assert resumed.kv_connector_metadata.layerwise_load_req_ids == {"r1"}
        lines = capsys.readouterr().err
        assert ("REQ-TRACE prefill_sched req=r1 " in lines) is timing

    @pytest.mark.parametrize(
        "key", ["maru_overlap_load_with_compute", "maru_enable_layerwise_overlap"]
    )
    def test_overlap_requests_piecewise_cuda_graphs(self, key):
        from maru_vllm.connector import MaruKVConnector

        assert MaruKVConnector.requires_piecewise_for_cudagraph({key: True})
        assert not MaruKVConnector.requires_piecewise_for_cudagraph({key: False})

    def test_abort_after_reset_reload_releases_blocks_once(self, tmp_path):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.outputs import KVConnectorOutput
        from vllm.v1.request import Request, RequestStatus

        engine = make_vllm_scheduler(
            tmp_path,
            4,
            8,
            {
                "maru_async_load": True,
                "maru_async_store": True,
                "maru_overlap_load_with_compute": True,
            },
        )
        engine.connector._scheduler._count_matched_chunks = lambda ids, keys=None: 1
        pool = engine.kv_cache_manager.block_pool
        free = pool.get_num_free_blocks()
        request = Request("r1", list(range(8)), SamplingParams(max_tokens=8), None)
        engine.add_request(request)
        engine.schedule()
        engine._update_from_kv_xfer_finished(KVConnectorOutput(finished_recving={"r1"}))
        engine.schedule()
        engine.reset_prefix_cache(reset_running_requests=True)
        engine.schedule()

        engine.finish_requests("r1", RequestStatus.FINISHED_ABORTED)
        output = engine.schedule()
        assert output.kv_connector_metadata.recv_only_finished_req_ids == {"r1"}
        engine._update_from_kv_xfer_finished(KVConnectorOutput(finished_recving={"r1"}))
        assert not engine.requests
        assert pool.get_num_free_blocks() == free

    @pytest.mark.parametrize("timing", [True, False])
    @pytest.mark.parametrize("preempted", [False, True], ids=["new", "resumed"])
    def test_scheduler_traces_an_async_load(self, tmp_path, capsys, timing, preempted):
        from vllm.sampling_params import SamplingParams
        from vllm.v1.outputs import KVConnectorOutput
        from vllm.v1.request import Request, RequestStatus

        config = {
            "maru_async_load": True,
            "maru_overlap_load_with_compute": True,
            "maru_log_timing": timing,
        }
        engine = make_vllm_scheduler(tmp_path, 4, 8, config)
        engine.use_v2_model_runner = False
        engine.connector._scheduler._count_matched_chunks = (
            lambda token_ids, keys=None: 1
        )
        request = Request("r1", list(range(8)), SamplingParams(max_tokens=1), None)
        if preempted:
            request.status = RequestStatus.PREEMPTED
            request.num_preemptions = 1
        engine.add_request(request)
        engine.schedule()
        assert request.status == RequestStatus.WAITING_FOR_REMOTE_KVS
        engine._update_from_kv_xfer_finished(KVConnectorOutput(finished_recving={"r1"}))
        output = engine.schedule()
        if preempted:
            assert output.scheduled_cached_reqs.resumed_req_ids == {"r1"}
            assert output.scheduled_new_reqs == []
        else:
            assert [r.req_id for r in output.scheduled_new_reqs] == ["r1"]

        lines = [
            x
            for x in capsys.readouterr().err.splitlines()
            if x.startswith(("REQ-TRACE", "STEP-TRACE"))
        ]
        if not timing:
            assert lines == []
            assert make_worker(4, 8, config)._trace_poller is None
            return
        events = [
            (x.split()[1] if x.startswith("REQ-TRACE") else "STEP", _trace_fields(x))
            for x in lines
        ]
        assert [name for name, _ in events] == [
            "lookup_hit",
            "STEP",
            "prefill_sched",
            "STEP",
        ]
        hit, step1, sched, step2 = (fields for _, fields in events)
        assert (hit["req"], hit["load"], hit["async_load"]) == ("r1", "4", "1")
        assert (step1["step"], step1["loading"]) == ("1", "1")
        assert (sched["req"], sched["step"]) == ("r1", "2")
        assert (step2["step"], step2["loading"]) == ("2", "0")
        monos = [float(fields["mono"]) for _, fields in events]
        assert monos == sorted(monos)
        offsets = [float(f["wall"]) * 1000 - float(f["mono"]) for _, f in events]
        assert max(offsets) - min(offsets) < 50  # one host clock, read together


# =============================================================================
# DSpark: loads of the draft layers are awaited before drafting
# =============================================================================


def _dspark_connector(store_after_forward: bool):
    from maru_vllm.connector import MaruKVConnector

    worker = make_worker(4, 8, {"maru_async_load": True})
    worker._store_after_forward = store_after_forward
    connector = MaruKVConnector.__new__(MaruKVConnector)
    connector._worker = worker
    return connector, worker


def test_dspark_finish_forward_waits_for_every_layer_load(monkeypatch):
    """vLLM drafts after finish_forward. A draft step replayed as a CUDA
    graph calls no wait_for_layer_load, so with DSpark the model stream waits
    there for every layer's load of the step, the draft layers' included."""
    connector, worker = _dspark_connector(store_after_forward=True)
    target, draft = MagicMock(), [MagicMock(), MagicMock()]
    worker._layer_load_events = {"model.layers.0": [target], "model.layers.1": draft}
    stream = MagicMock()
    monkeypatch.setattr(torch.cuda, "current_stream", lambda: stream)

    connector.finish_forward()

    waited = [c.args[0] for c in stream.wait_event.call_args_list]
    assert sorted(map(id, waited)) == sorted(map(id, [target, *draft]))


def test_without_dspark_finish_forward_adds_no_wait(monkeypatch):
    """Without DSpark every layer waits in its own wait_for_layer_load."""
    connector, worker = _dspark_connector(store_after_forward=False)
    worker._layer_load_events = {"model.layers.0": [MagicMock()]}
    stream = MagicMock()
    monkeypatch.setattr(torch.cuda, "current_stream", lambda: stream)

    connector.finish_forward()

    stream.wait_event.assert_not_called()


@pytest.mark.skipif(not torch.cuda.is_available(), reason="requires CUDA")
def test_dspark_draft_reads_a_delayed_layer_load_after_finish_forward():
    """A draft-layer copy still running when the target's forward ends: what
    the model stream runs after finish_forward reads the loaded value."""
    connector, worker = _dspark_connector(store_after_forward=True)
    cache = torch.zeros(1, device="cuda")
    loaded = torch.full((1,), 42.0, device="cuda")
    load_stream = torch.cuda.Stream()
    with torch.cuda.stream(load_stream):
        torch.cuda._sleep(200_000_000)  # a slow load
        cache.copy_(loaded)
        event = torch.cuda.Event()
        event.record(load_stream)
    worker._layer_load_events = {"model.layers.1": [event]}

    connector.finish_forward()
    seen = cache.clone()  # the draft's read, on the model stream

    torch.cuda.synchronize()
    assert seen.item() == 42.0
