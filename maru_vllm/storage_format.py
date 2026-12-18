# SPDX-License-Identifier: Apache-2.0
"""The byte formats of stored vLLM KV caches."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import asdict
from typing import Any

import torch

from maru_vllm.kv_groups import GROUP_MAMBA, GROUP_MLA, GROUP_SKIP, KVGroup
from maru_vllm.kv_layout import _is_logical_page_layout, _mla_pages


def format_digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, default=str).encode()
    ).hexdigest()


def canonical_kv_dtype(setting):
    return "fp8_e4m3" if setting == "fp8" else setting


def configured_fp8_encoding(setting) -> str | None:
    """The byte encoding specified for a per-tensor FP8 cache."""
    if setting == "fp8_e5m2":
        return str(torch.float8_e5m2)
    if setting in ("fp8", "fp8_e4m3"):
        from vllm.platforms import current_platform

        return str(current_platform.fp8_dtype())
    return None


def _spec_fields(spec):
    fields = asdict(spec)
    if "cache_dtype_str" in fields:
        fields["cache_dtype_str"] = canonical_kv_dtype(fields["cache_dtype_str"])
    return fields


def group_format(group: Any, *, multi_group: bool, slice_heads: int | None) -> list:
    """The layer formats shared by every rank of this model."""
    spec = group.kv_cache_spec
    members = getattr(spec, "kv_cache_specs", None)
    layers = []
    for name in group.layer_names:
        layer = members.get(name) if members else spec
        if layer is None:
            layers.append((name, None))  # a runner-only alias
            continue
        fields = _spec_fields(layer)
        if multi_group:
            # Group keys identify each object's local packing.
            for field in (
                "num_kv_heads",
                "num_head_slots",
                "state_content_bytes",
                "shapes",
                "num_heads",
                "page_size_padded",
                "block_stride_alignment",
                "alignment",
            ):
                fields.pop(field, None)
        elif hasattr(layer, "num_kv_heads"):
            # A slab keeps token rows without GPU page padding.
            fields.pop("page_size_padded", None)
            fields.pop("block_stride_alignment", None)
            if fields["num_kv_heads"] == slice_heads:
                del fields["num_kv_heads"]
            if fields.get("num_head_slots") in (None, slice_heads):
                fields.pop("num_head_slots", None)
        layers.append((name, type(layer).__name__, fields))
    return layers


def stage_formats(layers: list | None, skip: int) -> list | None:
    """The one format a pipeline stage's layers keep, without the layers.

    Each stage's workers list only their own layers, and the scheduler only
    the first stage's, so a digest of each layer's name differs from stage
    to stage. Leaving out the first ``skip`` fields of each entry, which name
    the layer, every stage whose layers keep the same format digests alike.
    A digest of the distinct formats alone would not say which layer keeps
    which, so layers of different formats are refused.

    Args:
        layers: Per-layer entries of ``group_format`` (skip 1) or
            ``registered_format`` (skip 2); None passes through.
        skip: Leading fields of an entry that name its layer.

    Raises:
        ValueError: If the layers keep more than one format.
    """
    if layers is None:
        return None
    distinct = {
        json.dumps(entry[skip:], sort_keys=True, default=str) for entry in layers
    }
    if len(distinct) > 1:
        raise ValueError(
            "Maru supports pipeline parallelism only for a model whose layers "
            f"all keep one KV cache format; these keep {len(distinct)}"
        )
    return [json.loads(entry) for entry in sorted(distinct)]


def group_suffix(group: KVGroup, spec, registered=None) -> str:
    """Identify the local packing of one multi-group object."""
    if group.kind == GROUP_SKIP:
        return ""
    if group.kind == GROUP_MAMBA:
        from vllm import envs

        members = getattr(spec, "kv_cache_specs", None)
        state = next(iter(members.values())) if members else spec
        packing = (
            state.shapes,
            state.dtypes,
            getattr(state, "num_heads", None),
            group.slot_bytes,
            getattr(envs, "VLLM_SSM_CONV_STATE_LAYOUT", None) or "SD",
        )
    elif group.kind == GROUP_MLA:
        members = getattr(spec, "kv_cache_specs", None)
        specs = members.items() if members else [(None, spec)]
        packing = (
            group.group_page_bytes,
            [
                (
                    name,
                    s.num_kv_heads,
                    getattr(s, "num_head_slots", None),
                    getattr(s, "state_content_bytes", None),
                    s.page_size_bytes,
                )
                for name, s in specs
            ],
        )
    else:
        # Slabs keep dense token rows even when vLLM pads its GPU pages.
        packing = (
            getattr(spec, "num_kv_heads", None),
            getattr(spec, "num_head_slots", None),
            getattr(spec, "state_content_bytes", None),
        )
    return "_f" + format_digest((group.kind, packing, registered))[:16]


def _backend_class(layer):
    backend = getattr(layer, "attn_backend", None)
    if backend is None:
        get_backend = getattr(layer, "get_attn_backend", None)
        if callable(get_backend):
            backend = get_backend()
    return backend


def attention_backend(layer) -> str | None:
    """The layer's advertised backend name, including model-specific caches."""
    get_name = getattr(_backend_class(layer), "get_name", None)
    return get_name() if callable(get_name) else None


def _is_standard_attention(layer) -> bool:
    try:
        from vllm.model_executor.layers.attention import Attention, MLAAttention
    except ImportError:  # vLLM 0.14–0.15
        from vllm.attention.layer import Attention, MLAAttention

    return isinstance(layer, (Attention, MLAAttention))


def _layer_kv_dtype(layer, default=None):
    return getattr(
        getattr(layer, "impl", None),
        "kv_cache_dtype",
        getattr(layer, "kv_cache_dtype", default),
    )


def _backend_fp8_encoding(layer, backend, setting) -> str | None:
    """The per-tensor FP8 encoding a known backend uses for uint8 KV."""
    if setting not in ("fp8", "fp8_e4m3", "fp8_e5m2") or not _is_standard_attention(
        layer
    ):
        return None
    if backend == "TRITON_ATTN":
        encoding = getattr(getattr(layer, "impl", None), "fp8_dtype", None)
    elif backend == "FLASHINFER":
        resolve = getattr(_backend_class(layer), "get_dtype_for_flashinfer", None)
        encoding = resolve(setting) if callable(resolve) else None
    elif setting in ("fp8", "fp8_e4m3") and backend in (
        "FLASH_ATTN",
        "FLASHMLA",
        "CUTLASS_MLA",
        "TRITON_MLA",
        "FLASHINFER_MLA",
    ):
        from vllm.platforms import current_platform

        encoding = current_platform.fp8_dtype()
    else:
        return None
    if (
        isinstance(encoding, torch.dtype)
        and encoding.is_floating_point
        and encoding.itemsize == 1
    ):
        return str(encoding)
    return None


def validate_cxl_fp8_encoding(caches, layers, setting) -> None:
    """Reject uint8 KV layers whose known FP8 encoding differs from the cxl key."""
    expected = configured_fp8_encoding(setting)
    if expected is None:
        return
    for name, tensor in caches.items():
        if getattr(tensor, "dtype", None) != torch.uint8:
            continue
        layer = (layers or {}).get(name)
        backend = attention_backend(layer)
        actual = _backend_fp8_encoding(layer, backend, _layer_kv_dtype(layer, setting))
        if actual is not None and actual != expected:
            raise ValueError(
                f"Maru on cxl: {backend} uses {actual} for {name}, but "
                f"{setting} specifies {expected}. Use fp8_e4m3 or another "
                "attention backend."
            )


def _stored_dtype(tensor, layer, instance):
    dtype = tensor.dtype
    if dtype.is_floating_point or dtype.is_complex:
        return str(dtype)
    from vllm.platforms import current_platform

    backend = attention_backend(layer)
    setting = _layer_kv_dtype(layer)
    if dtype == torch.uint8:
        encoding = _backend_fp8_encoding(layer, backend, setting)
        if encoding is not None:
            return (str(dtype), encoding)
    from vllm import __version__

    if not backend and not instance:
        raise ValueError(
            "Maru: integer KV with an unknown backend requires a vLLM instance_id"
        )
    return (
        str(dtype),
        "opaque",
        backend or ("instance", instance),
        str(canonical_kv_dtype(setting)),
        __version__,
        str(current_platform.fp8_dtype()),
    )


def layer_index_in_name(name: str) -> int | None:
    match = re.search(r"layers\.(\d+)", name)
    return int(match.group(1)) if match else None


def model_layer_index(name: str) -> int | None:
    """The model layer a KV cache's layer name numbers, or None.

    ``layers.<n>`` where the name has it, else the one number among the
    name's dotted parts (GPT-2's ``transformer.h.<n>.attn.attn``), as
    vLLM's ``extract_layer_index`` reads it.
    """
    index = layer_index_in_name(name)
    if index is not None:
        return index
    numbers = [int(part) for part in name.split(".") if part.isdigit()]
    return numbers[0] if len(numbers) == 1 else None


def _slab_planes(names):
    planes = []
    for position, name in enumerate(names):
        index = layer_index_in_name(name)
        planes.append((position if index is None else index, name))
    return sorted(planes)


def _block_layout(tensor, num_blocks, cache_layout):
    """Shape and strides with the block axis reduced to one block."""
    shape = list(tensor.shape)
    strides = list(tensor.stride())
    if not shape:
        return shape, strides
    # Legacy K/V-first pages have a leading pair of planes.
    axis = int(
        len(shape) in (4, 5)
        and not (len(shape) == 4 and _is_logical_page_layout(cache_layout))
        and shape[0] == 2
        and shape[1] != 2
        and num_blocks in (None, shape[1])
    )
    pitch = strides[axis]
    span = shape[axis] * pitch
    shape[axis] = 1
    for i, stride in enumerate(strides):
        if shape[i] == 1:
            strides[i] = 0
        elif span and stride >= span:
            # Count one block per outer plane and keep its padding.
            planes, offset = divmod(stride, span)
            strides[i] = planes * pitch + offset
    return shape, strides


def _slab_layer(
    tensor, dtype, use_mla, layout_for, backend, cache_layout, num_blocks, slice_heads
):
    if use_mla:
        kind, heads, width = "mla", 1, math.prod(_mla_pages(tensor).shape[2:])
    elif (
        backend
        and "TRITON" in backend
        and tensor.ndim == 4
        and not _is_logical_page_layout(cache_layout)
    ):
        kind, heads, width = "triton", tensor.shape[1], tensor.shape[3]
    else:
        layout = layout_for(tensor)
        if layout is None:
            return (dtype, backend, *_block_layout(tensor, num_blocks, cache_layout))
        kind = "kv" if layout.kv_axis is not None else ("fused", backend)
        heads, width = layout.num_heads, layout.head_size
    return dtype, kind, None if heads == slice_heads else heads, width


def registered_format(
    group: KVGroup | None,
    spec,
    caches,
    *,
    multi_group,
    use_mla,
    layout_for,
    layers,
    instance,
    cache_layout,
    fp8_encoding,
    num_blocks,
    slice_heads,
):
    """The stored layout where the registered tensors add to the spec."""
    layers = layers or {}
    if multi_group:
        if group.kind in (GROUP_MAMBA, GROUP_SKIP):
            return None
        if group.kind == GROUP_MLA:
            tensors = [caches[name] for name in group.layer_names]
            start = min(t.data_ptr() for t in tensors)
            return [
                (
                    t.data_ptr() - start,
                    _stored_dtype(t, layers.get(name), instance),
                    tuple(t.shape[1:]),
                    tuple(
                        s if n > 1 else 0
                        for n, s in zip(t.shape[1:], t.stride()[1:], strict=True)
                    ),
                )
                for name, t in zip(group.layer_names, tensors, strict=True)
            ]
        planes = list(enumerate(group.layer_names))
    else:
        planes = _slab_planes(caches)

    registered = []
    for plane, name in planes:
        layer = layers.get(name)
        tensor = caches[name]
        storage = _slab_layer(
            tensor,
            _stored_dtype(tensor, layer, instance),
            use_mla,
            layout_for,
            attention_backend(layer),
            cache_layout,
            num_blocks,
            slice_heads,
        )
        if spec is None:
            storage += (
                getattr(layer, "head_size", None),
                getattr(layer, "head_size_v", None),
                canonical_kv_dtype(getattr(layer, "kv_cache_dtype", None)),
            )
        registered.append((plane, name, storage))
    if spec is not None and hasattr(spec, "head_size"):
        dtype = str(spec.dtype)
        if spec.dtype == torch.uint8 and fp8_encoding is not None:
            dtype = (dtype, fp8_encoding)
        expected = (
            dtype,
            "mla" if use_mla else "kv",
            None if spec.num_kv_heads == slice_heads else spec.num_kv_heads,
            spec.head_size,
        )
        expected_planes = (
            enumerate(group.layer_names)
            if multi_group
            else _slab_planes(group.layer_names)
        )
        if registered == [(plane, name, expected) for plane, name in expected_planes]:
            return None
    return registered
