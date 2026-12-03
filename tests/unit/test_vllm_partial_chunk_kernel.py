# SPDX-License-Identifier: Apache-2.0
"""Packed CXL loads place only the rows covered by the request's blocks."""

import logging
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

torch = pytest.importorskip("torch")
pytest.importorskip("vllm")

import maru_kv_ops  # noqa: E402
from tests.unit.vllm_connector_helpers import (  # noqa: E402
    load_req_meta,
    make_worker,
)

BLOCK, CHUNK, HEAD = 4, 8, 4
BLOCK_ORDER = [2, 0, 3, 1]

requires_device = pytest.mark.skipif(
    not torch.cuda.is_available() or not maru_kv_ops.is_available(),
    reason="needs a CUDA device and a built maru_kv_ops extension",
)


def _cpu_kernel(monkeypatch, worker, pages):
    def transfer(slab, ptrs, slots, *args, **kwargs):
        if slots.numel() != slab.size(2):
            raise RuntimeError("slot_mapping must hold one int64 slot per token")
        for i, page in enumerate(pages):
            page[slots // BLOCK, 0, slots % BLOCK] = torch.cat(
                (slab[0, i], slab[1, i]), dim=-1
            )

    kernel = Mock(wraps=transfer)
    ops = SimpleNamespace(
        multi_layer_kv_transfer=kernel, TransferDirection=SimpleNamespace(H2D=0)
    )
    ctx = (ops, None, None, BLOCK, HEAD, None)
    worker._packed_load_kernel_ctx = lambda layers, attn: ctx
    stream = Mock()
    worker._load_stream = worker._async_load_stream = stream
    worker._load_stream_device = worker._async_load_stream_device = torch.device("cpu")
    worker._pin_slot_mapping_for_async_h2d = lambda slots: slots
    monkeypatch.setattr(torch.cuda, "current_stream", lambda device: stream)
    monkeypatch.setattr(torch.cuda, "stream", lambda stream: nullcontext())
    monkeypatch.setattr(torch.cuda, "set_device", lambda device: None)
    monkeypatch.setattr(torch.cuda, "Event", Mock)
    return kernel


@pytest.mark.parametrize("path", ["async", "packed"])
@pytest.mark.parametrize(
    "device,partial",
    [
        pytest.param("cpu", True, id="cpu-partial"),
        pytest.param("cpu", False, id="cpu-full"),
        pytest.param("cuda", True, marks=requires_device, id="cuda-partial"),
    ],
)
def test_packed_load_uses_the_kernel_for_whole_chunks(
    monkeypatch, caplog, path, device, partial
):
    worker = make_worker(
        BLOCK, CHUNK, num_kv_heads=1, head_size=HEAD, kv_cache_layout="LBHNC"
    )
    pages = [
        torch.full((len(BLOCK_ORDER), 1, BLOCK, 2 * HEAD), -1.0, device=device)
        for _ in range(2)
    ]
    layers = [(f"model.layers.{i}.self_attn", page, i) for i, page in enumerate(pages)]
    worker._handler = Mock()
    worker.register_kv_caches({name: page for name, page, _ in layers})
    if device == "cpu":
        kernel = _cpu_kernel(monkeypatch, worker, pages)
    else:
        kernel = Mock(wraps=maru_kv_ops.multi_layer_kv_transfer)
        monkeypatch.setattr(maru_kv_ops, "multi_layer_kv_transfer", kernel)
        torch.cuda.synchronize()  # Pages are initialized before the async-load stream runs.
    inject = Mock(wraps=worker._inject_slab_layers)
    worker._inject_slab_layers = inject
    worker._copy_ahead_for = Mock(wraps=worker._copy_ahead_for)

    slabs = torch.arange(
        2 * 2 * len(layers) * CHUNK * HEAD,
        dtype=torch.float32,
        pin_memory=device == "cuda",
    ).reshape(2, 2, len(layers), CHUNK, HEAD)
    infos = [SimpleNamespace(view=memoryview(slab.numpy())) for slab in slabs]
    meta = load_req_meta(
        token_ids=list(range(2 * CHUNK)),
        block_ids=BLOCK_ORDER[:-1] if partial else BLOCK_ORDER,
        num_matched_chunks=2,
        async_load=path == "async",
    )
    caplog.set_level(logging.INFO, logger="maru_vllm.connector")
    tokens = len(meta.block_ids) * BLOCK
    if path == "async":
        worker._handler.batch_retrieve.return_value = infos
        worker._async_load_job(meta, layers, pages[0].device)
        assert not worker.take_failed_load_blocks()
        worker._async_load_events[meta.req_id].synchronize()
        assert worker.get_finished_loading() == {meta.req_id}
        assert (
            f"2 chunks ({tokens} tokens) for req r1 (packed, off-thread)" in caplog.text
        )
    else:
        slots = worker._build_slot_mapping(meta.block_ids, 2 * CHUNK)
        assert worker._load_packed(layers, [(meta, 2, slots, infos)], None) == set()
        mode = "kernel, 1 per layer" if partial else "kernel"
        if device == "cpu":  # The pageable kernel inputs are staged.
            mode += f", {kernel.call_count} chunks staged"
        assert f"2 chunks ({tokens} tokens) for req r1 ({mode})" in caplog.text

    worker._copy_ahead_for.assert_not_called()
    assert [call.args[2].numel() for call in kernel.call_args_list] == (
        [CHUNK] if partial else [CHUNK, CHUNK]
    )
    assert [call.args[4].numel() for call in inject.call_args_list] == (
        [CHUNK - BLOCK] if partial else []
    )
    for i, page in enumerate(pages):
        expected = torch.cat((slabs[:, 0, i], slabs[:, 1, i]), dim=-1).flatten(0, 1)
        expected[len(meta.block_ids) * BLOCK :] = -1
        got = page.cpu()[BLOCK_ORDER, 0].reshape(2 * CHUNK, 2 * HEAD)
        assert torch.equal(got, expected)
