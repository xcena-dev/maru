# SPDX-License-Identifier: Apache-2.0
"""The byte formats used to identify vLLM objects on a node store."""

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


def group_format(group: Any) -> dict:
    """Describe the specs in layer order, including each raw block member."""
    spec = group.kv_cache_spec
    members = getattr(spec, "kv_cache_specs", None)
    specs = members.items() if members else [(None, spec)]
    return {
        "layers": group.layer_names,
        "spec": type(spec).__name__,
        "members": [
            (name, type(s).__name__, _spec_fields(s), s.page_size_bytes)
            for name, s in specs
        ],
    }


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


def _stored_dtype(tensor, layer, instance):
    dtype = tensor.dtype
    if dtype.is_floating_point or dtype.is_complex:
        return str(dtype)
    from vllm.platforms import current_platform

    backend = attention_backend(layer)
    impl = getattr(layer, "impl", None)
    setting = getattr(impl, "kv_cache_dtype", getattr(layer, "kv_cache_dtype", None))
    if (
        dtype == torch.uint8
        and setting in ("fp8", "fp8_e4m3", "fp8_e5m2")
        and _is_standard_attention(layer)
    ):
        if backend == "TRITON_ATTN":
            encoding = getattr(impl, "fp8_dtype", None)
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
            encoding = current_platform.fp8_dtype()
        else:
            encoding = None
        if (
            isinstance(encoding, torch.dtype)
            and encoding.is_floating_point
            and encoding.itemsize == 1
        ):
            return (str(dtype), str(encoding))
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


def _registered_layer(
    tensor, dtype, use_mla, layout_for, backend, cache_layout, num_blocks
):
    if use_mla:
        return (dtype, "mla", 1, math.prod(_mla_pages(tensor).shape[2:]))
    if (
        backend
        and "TRITON" in backend
        and tensor.ndim == 4
        and not _is_logical_page_layout(cache_layout)
    ):
        return (dtype, "triton", tensor.shape[1], tensor.shape[3])
    layout = layout_for(tensor)
    if layout is None:
        return (dtype, backend, *_block_layout(tensor, num_blocks, cache_layout))
    if layout.kv_axis is not None:
        return (dtype, "kv", layout.num_heads, layout.head_size)
    return (dtype, "fused", backend, layout.num_heads, layout.head_size)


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
        storage = _registered_layer(
            tensor,
            _stored_dtype(tensor, layer, instance),
            use_mla,
            layout_for,
            attention_backend(layer),
            cache_layout,
            num_blocks,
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
            spec.num_kv_heads,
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
