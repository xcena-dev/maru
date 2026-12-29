# SPDX-License-Identifier: Apache-2.0
"""vLLM KV cache groups, as the Maru connector sees them.

A hybrid model (Qwen3.5: Gated DeltaNet + full attention; gpt-oss: sliding
window + full attention) reaches the connector as several KV cache groups.
Each group has its own block table and spec. This module turns
``kv_cache_config.kv_cache_groups`` into plain :class:`KVGroup` records,
checks which group combinations the connector supports, decides how much
of a prompt the stored objects of every group can resume, and maps the
worker's registered tensors onto the groups. It holds no connector state and
imports no vLLM class, so it is testable without a GPU.

vLLM 0.35 replaced each group's ``kv_cache_spec`` with a spec per layer and
an allocation policy (``manager_config``). :func:`group_specs` is the one
place that reads either shape; everything else in the connector reads the
older one, a spec per group.

Storage unit: one Maru object per (chunk, group). vLLM gives every layer the
same bytes per block slot in every group (Mamba state is padded up to it), so
a group's object size is "layers in the group x slot bytes x blocks per
object". Attention-type groups keep one slot per token block of the chunk;
a Mamba group keeps only the state at the chunk's last block. An MLA group
(DeepSeek-V4.1's compressed KV and indexer keys, or Qwen3.8-Flash-Next's
full-attention KV with the indexer's compressed keys) keeps the chunk's
blocks, copied block by block in the layout vLLM gives them. A group vLLM
does not prefix-cache is not stored. With several groups, each object is
keyed ``<chunk key>_c<chunk tokens>_g<group id>``
(see :func:`group_object_key`).
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

import torch

from maru_vllm.kv_layout import KVLayout, _detect_block_kv_layout

GROUP_FULL = "full"
GROUP_SLIDING_WINDOW = "sliding_window"
GROUP_MAMBA = "mamba"
GROUP_MLA = "mla"
GROUP_SKIP = "skip"
GROUP_UNSUPPORTED = "unsupported"

# vLLM's name for DSpark speculative decoding, the one method the connector
# supports on a model with several KV cache groups and stores a single-group
# model's draft layers for.
DSPARK_METHOD = "dspark"


@dataclass(frozen=True)
class KVGroup:
    """One vLLM KV cache group.

    Attributes:
        group_id: Index in ``kv_cache_config.kv_cache_groups``; also the
            index of this group's list in vLLM's per-group block ids.
        kind: ``GROUP_FULL``, ``GROUP_SLIDING_WINDOW``, ``GROUP_MAMBA``,
            ``GROUP_MLA``, ``GROUP_SKIP`` or ``GROUP_UNSUPPORTED``. A model
            with one group does not depend on it.
        spec_name: Class name of the group's ``kv_cache_spec``, in the names
            of vLLM 0.34 and older (:func:`spec_class_name`).
        layer_names: Layers in the group, in vLLM's order. The count can
            differ between groups.
        block_size: Tokens per block for this group.
        slot_bytes: Bytes one layer uses for one block (``page_size_bytes``).
            For a ``UniformTypeKVCacheSpecs`` group, its first member's: the
            scheduler sees such a group as that member alone.
        group_page_bytes: Bytes one block holds for all the group's layers
            when vLLM lays them out one after another in the block: a
            ``UniformTypeKVCacheSpecs``'s page (the sum of its members'), or
            a one-layer group's page. 0 when that is not known: the scheduler
            sees a ``UniformTypeKVCacheSpecs`` group as its first member, and
            each layer of a plain group of several keeps a tensor of its own.
        sliding_window: Window in tokens for a sliding-window group, or for
            an MLA group of sliding-window layers (DeepSeek-V4.1's, when vLLM
            prefix-caches them).
        mamba_cache_mode: Mamba state caching mode (``"align"`` etc.).
        state_bytes: For a Mamba group, bytes of one layer's state in one
            block (its state shapes times dtypes), which vLLM pads up to
            ``slot_bytes``. 0 otherwise.
        kv_shape: For an attention group, its KV heads per rank and the head
            size of K and of V. None otherwise.
        replay_tokens: Tokens vLLM recomputes before a prefix hit to rebuild
            this group (DeepSeek-V4.1's bounded-replay sliding window); 0 for
            most groups.
        node_format_suffix: Stored format of this node group object.
        member_specs: For a ``UniformTypeKVCacheSpecs`` group, its members'
            class names, so messages can name what it wraps. Empty otherwise.
    """

    group_id: int
    kind: str
    spec_name: str
    layer_names: tuple[str, ...]
    block_size: int
    slot_bytes: int
    group_page_bytes: int = 0
    sliding_window: int | None = None
    mamba_cache_mode: str | None = None
    state_bytes: int = 0
    kv_shape: tuple[int, int, int] | None = None
    replay_tokens: int = 0
    member_specs: tuple[str, ...] = ()
    node_format_suffix: str = ""

    @property
    def windowed(self) -> bool:
        """Whether a hit needs only the chunks this group's sliding window
        covers at the hit's end: a sliding-window group, or an MLA group of
        sliding-window layers."""
        return self.kind == GROUP_SLIDING_WINDOW or (
            self.kind == GROUP_MLA and self.sliding_window is not None
        )

    def stored_blocks(self, chunk_tokens: int) -> int:
        """Blocks of a chunk that this MLA group's object holds.

        Every block of the chunk, or with a sliding window only the last ones
        it reaches back over from the chunk's end: a hit there needs the
        window's other ``sliding_window - 1`` tokens, and vLLM frees the
        blocks below them.

        Args:
            chunk_tokens: Tokens per Maru chunk; a multiple of ``block_size``.
        """
        blocks = chunk_tokens // self.block_size
        if self.sliding_window is None:
            return blocks
        reach = -(-(self.sliding_window - 1) // self.block_size)
        return min(blocks, max(1, reach))

    def object_key(self, chunk_key: str, chunk_tokens: int) -> str:
        """Key of this group's object for one chunk (:func:`group_object_key`).

        An MLA group's key also names its block size. Its objects keep the
        layout vLLM gives each block, which another block size lays out
        differently even when an object's bytes add up to the same total:
        DeepSeek-V4.1 uses 64-token blocks on SM90 and SM120 and 128-token
        ones on SM100. Other groups' objects are laid out token by token.

        Args:
            chunk_key: The chunk's key, with this rank's slice suffix.
            chunk_tokens: Tokens per Maru chunk.
        """
        key = group_object_key(chunk_key, self.group_id, chunk_tokens)
        if self.kind == GROUP_MLA:
            key += f"_b{self.block_size}"
        return key + self.node_format_suffix

    def object_bytes(self, chunk_tokens: int) -> int:
        """Bytes of this group's object for one chunk; 0 for a skipped group.

        Args:
            chunk_tokens: Tokens per Maru chunk; a multiple of ``block_size``.
        """
        if self.kind == GROUP_SKIP:
            return 0
        if self.kind == GROUP_MLA:
            return self.stored_blocks(chunk_tokens) * self.group_page_bytes
        blocks = 1 if self.kind == GROUP_MAMBA else chunk_tokens // self.block_size
        return len(self.layer_names) * self.slot_bytes * blocks


# How vLLM 0.35+ writes the spec classes it dropped: the manager that allocates
# a layer's blocks, and the class of the layer's own spec. Exact names, for the
# reason given at _SUPPORTED_SPECS: DFlashSlidingWindowManager, for one, is a
# SlidingWindowManager that leaves holes in the window. MambaManager is left
# out on purpose (_UNCHECKED_MAMBA).
_MANAGED_SPECS = {
    ("FullAttentionManager", "AttentionSpec"): "FullAttentionSpec",
    ("FullAttentionManager", "MLAAttentionSpec"): "MLAAttentionSpec",
    ("SlidingWindowManager", "AttentionSpec"): "SlidingWindowSpec",
    ("SlidingWindowManager", "MLAAttentionSpec"): "SlidingWindowMLASpec",
    ("CircularBufferManager", "AttentionSpec"): "CircularBufferSpec",
    ("CircularBufferManager", "MLAAttentionSpec"): "CircularBufferSpec",
}

# A Mamba-type layer on vLLM 0.35+. Its manager can keep a state that ends
# inside a block, and moves states between blocks when a request resumes. The
# connector stores a block's state as the state at the block's end, so these
# groups are refused until that is checked against the new manager.
_UNCHECKED_MAMBA = "MambaManager(MambaSpec)"


class ManagedLayerSpec:
    """One layer's spec on vLLM 0.35+, read as an older per-layer spec.

    Attributes this class does not define are the layer's vLLM spec's own.
    The allocation policy an older spec also carried (its class, sliding
    window, prefix caching and admission cap) comes from the group.
    """

    def __init__(self, group: Any, spec: Any) -> None:
        self.group = group
        self.spec = spec

    def __getattr__(self, name: str) -> Any:
        # Only for what is not found otherwise. An instance being unpickled
        # or copied has no ``spec`` yet.
        if name in ("group", "spec") or name.startswith("__"):
            raise AttributeError(name)
        return getattr(self.spec, name)

    @property
    def class_name(self) -> str:
        """The older vLLM's class name for this layer's spec, or
        ``Manager(Spec)`` for a pair the connector does not know."""
        manager = self.group.manager_config.manager_cls.__name__
        spec = type(self.spec).__name__
        return _MANAGED_SPECS.get((manager, spec), f"{manager}({spec})")

    @property
    def sliding_window(self) -> int | None:
        return getattr(self.group.manager_config.params, "sliding_window", None)

    @property
    def prefix_cacheable(self) -> bool:
        return self.group.prefix_cacheable

    @property
    def prefix_replay_tokens(self) -> int:
        return self.group.prefix_replay_tokens

    def max_admission_blocks_per_request(
        self, max_in_flight_tokens: int, max_model_len: int
    ) -> int | None:
        config = self.group.manager_config
        return config.manager_cls.max_admission_blocks(
            config, self.group.block_size, max_in_flight_tokens, max_model_len
        )


class ManagedGroupSpec:
    """A vLLM 0.35+ group whose layers keep different specs, or are packed
    side by side in each block, read as a ``UniformTypeKVCacheSpecs``."""

    class_name = "UniformTypeKVCacheSpecs"

    def __init__(self, group: Any) -> None:
        self.group = group
        self.kv_cache_specs = {
            name: ManagedLayerSpec(group, spec)
            for name, spec in group.kv_cache_specs.items()
        }

    @property
    def block_size(self) -> int:
        return self.group.block_size

    @property
    def page_size_bytes(self) -> int:
        return self.group.page_size_bytes

    @property
    def prefix_cacheable(self) -> bool:
        return self.group.prefix_cacheable

    @property
    def prefix_replay_tokens(self) -> int:
        return self.group.prefix_replay_tokens


def group_specs(kv_cache_config: Any) -> tuple[Any, ...]:
    """The spec of every KV cache group, in the shape vLLM 0.34 gives it.

    vLLM 0.34 and older: each group's ``kv_cache_spec`` itself. vLLM 0.35+:
    a view of the group that reads as one. The older vLLM gave a group a
    ``UniformTypeKVCacheSpecs`` in two cases, which the view keeps apart in
    the same way:

    - the group's layers keep different specs;
    - the model's layers use pages of different sizes. vLLM then packs the
      layers of every group side by side in each block.

    Args:
        kv_cache_config: vLLM ``KVCacheConfig``.
    """
    groups = kv_cache_config.kv_cache_groups
    if all(hasattr(group, "kv_cache_spec") for group in groups):
        return tuple(group.kv_cache_spec for group in groups)
    pages = {
        spec.page_size_bytes
        for group in groups
        for spec in group.kv_cache_specs.values()
    }
    specs: list[Any] = []
    for group in groups:
        layers = list(group.kv_cache_specs.values())
        if len(pages) > 1 or any(spec != layers[0] for spec in layers):
            specs.append(ManagedGroupSpec(group))
        else:
            specs.append(ManagedLayerSpec(group, layers[0]))
    return tuple(specs)


def spec_class_name(spec: Any) -> str:
    """Class name of a spec from :func:`group_specs`, as vLLM 0.34 names it."""
    if isinstance(spec, (ManagedLayerSpec, ManagedGroupSpec)):
        return spec.class_name
    return type(spec).__name__


def spec_fields(spec: Any) -> dict[str, Any]:
    """The fields of a per-layer spec from :func:`group_specs`."""
    if isinstance(spec, ManagedLayerSpec):
        fields = asdict(spec.spec)
        if spec.sliding_window is not None:
            fields["sliding_window"] = spec.sliding_window
        return fields
    return asdict(spec)


# The spec classes the connector is verified against, by exact class name.
# A subclass can change what a block holds: vLLM 0.30's KpoolTailSpec is a
# one-block scratch ring under SlidingWindowSpec, and RSWASpec evicts blocks
# under FullAttentionSpec. Each one is refused until it is checked. Names
# rather than imports keep this working across vLLM versions.
_SUPPORTED_SPECS = {
    "FullAttentionSpec": GROUP_FULL,
    "SlidingWindowSpec": GROUP_SLIDING_WINDOW,
    "MambaSpec": GROUP_MAMBA,
}


# Spec classes whose groups the connector copies block by block, keeping
# vLLM's block layout rather than laying out each token's KV in its own
# format: an MLA spec, alone or in a UniformTypeKVCacheSpecs with others of
# its class (DeepSeek-V4.1's compressed KV and indexer keys, and its sliding
# windows when vLLM prefix-caches them).
_MLA_SPECS = frozenset({"MLAAttentionSpec", "SlidingWindowMLASpec"})

# The members of a group of full-attention layers that each keep an MLA cache
# beside their KV: Qwen3.8-Flash-Next's indexed attention, whose indexer keeps
# one compressed key per four tokens. vLLM gives such a layer's KV and its
# compressed keys one block table, so they are one group.
_INDEXED_ATTENTION_SPECS = frozenset({"FullAttentionSpec", "MLAAttentionSpec"})


def _group_kind(spec: Any) -> str:
    """Group kind of a vLLM KV cache group's spec.

    A group vLLM does not prefix-cache (a sliding window under bounded
    replay, the KV compressor's circular buffer) is skipped: vLLM recomputes
    it after every hit, its own prefix cache's included. The worker sees a
    group whose layers keep different specs as a ``UniformTypeKVCacheSpecs``
    and the scheduler sees its first member; both are MLA groups when every
    member has one MLA spec class. A group mixing the window class with the
    plain one is refused: a hit needs the one only near its end, the other
    whole.

    When vLLM packs every group's layers side by side in each block (a
    block-outermost KV cache layout, which a model whose pages differ in size
    gets), the worker sees every group as a ``UniformTypeKVCacheSpecs``:

    - Mamba states of one shape are a Mamba group, as the scheduler sees
      them.
    - Full-attention layers with an MLA cache each (Qwen3.8-Flash-Next) are
      an MLA group, copied block by block, when the MLA cache is the first
      member: the scheduler sees only that member, and both sides must give
      the group one kind and one object key.
    """
    if not getattr(spec, "prefix_cacheable", True):
        return GROUP_SKIP
    members = getattr(spec, "kv_cache_specs", None)
    if isinstance(members, dict):
        specs = list(members.values())
        names = {spec_class_name(member) for member in specs}
        if len(names) == 1 and names <= _MLA_SPECS:
            return GROUP_MLA
        if (
            names == _INDEXED_ATTENTION_SPECS
            and spec_class_name(specs[0]) == "MLAAttentionSpec"
        ):
            return GROUP_MLA
        if names == {"MambaSpec"} and len({_state_layout(m) for m in specs}) == 1:
            return GROUP_MAMBA
        return GROUP_UNSUPPORTED
    name = spec_class_name(spec)
    if name in _MLA_SPECS:
        return GROUP_MLA
    return _SUPPORTED_SPECS.get(name, GROUP_UNSUPPORTED)


def _state_layout(spec: Any) -> tuple:
    """What tells one Mamba spec's state apart from another's in a block."""
    return (
        tuple(tuple(shape) for shape in spec.shapes),
        tuple(spec.dtypes),
        int(spec.page_size_bytes),
    )


def describe_kv_groups(
    kv_cache_config: Any, default_mamba_cache_mode: str | None = None
) -> list[KVGroup]:
    """Describe the KV cache groups of ``kv_cache_config``.

    Args:
        kv_cache_config: vLLM ``KVCacheConfig``.
        default_mamba_cache_mode: ``cache_config.mamba_cache_mode``, used for
            Mamba specs from vLLM versions that do not carry the mode.

    Returns:
        One :class:`KVGroup` per group, in vLLM's group order.
    """
    groups: list[KVGroup] = []
    specs = group_specs(kv_cache_config)
    for group_id, group in enumerate(kv_cache_config.kv_cache_groups):
        spec = specs[group_id]
        kind = _group_kind(spec)
        members = getattr(spec, "kv_cache_specs", None)
        uniform = isinstance(members, dict) and bool(members)
        layer_spec = next(iter(members.values())) if uniform else spec
        groups.append(
            KVGroup(
                group_id=group_id,
                kind=kind,
                spec_name=spec_class_name(spec),
                layer_names=tuple(group.layer_names),
                block_size=int(spec.block_size),
                slot_bytes=int(layer_spec.page_size_bytes),
                group_page_bytes=(
                    int(spec.page_size_bytes)
                    if uniform or len(group.layer_names) == 1
                    else 0
                ),
                sliding_window=getattr(layer_spec, "sliding_window", None),
                mamba_cache_mode=(
                    getattr(layer_spec, "mamba_cache_mode", None)
                    or default_mamba_cache_mode
                    if kind == GROUP_MAMBA
                    else None
                ),
                state_bytes=(
                    sum(
                        math.prod(shape) * dtype.itemsize
                        for shape, dtype in zip(
                            layer_spec.shapes, layer_spec.dtypes, strict=True
                        )
                    )
                    if kind == GROUP_MAMBA
                    else 0
                ),
                kv_shape=(
                    (
                        int(spec.num_kv_heads),
                        int(spec.head_size),
                        int(getattr(spec, "head_size_v", None) or spec.head_size),
                    )
                    if kind in (GROUP_FULL, GROUP_SLIDING_WINDOW)
                    else None
                ),
                replay_tokens=int(getattr(spec, "prefix_replay_tokens", 0) or 0),
                member_specs=_member_specs(spec),
            )
        )
    return groups


def _member_specs(spec: Any) -> tuple[str, ...]:
    """Class names of a ``UniformTypeKVCacheSpecs``'s members; () otherwise."""
    members = getattr(spec, "kv_cache_specs", None)
    if not isinstance(members, dict):
        return ()
    return tuple(sorted({spec_class_name(member) for member in members.values()}))


def _group_label(group: KVGroup) -> str:
    """The group's spec class, with what it wraps for a UniformType group."""
    if group.member_specs:
        return f"{group.spec_name} of {', '.join(group.member_specs)}"
    return group.spec_name


def single_group_object_key(
    chunk_key: str, shard_suffix: str, chunk_tokens: int, *, node_mode: bool
) -> str:
    """Name a KV slice and its chunk length. The node namespace carries the length."""
    if node_mode:
        return chunk_key + shard_suffix
    return f"{chunk_key}{shard_suffix}_c{chunk_tokens}"


def group_object_key(chunk_key: str, group_id: int, chunk_tokens: int) -> str:
    """Key of the (chunk, group) object for a model with several groups.

    A chunk key hashes the tokens from the prompt's start to the chunk's
    end, so it does not say where the chunk starts, and the chunk length
    does. It varies between engines: with a Mamba group a chunk is one vLLM
    block, sized from the per-rank Mamba state and attention page, so
    Qwen3.5-0.8B has 544-token chunks at TP=2 and 272-token ones at TP=4,
    where rank 0 holds the same KV head and names it alike.
    """
    return f"{chunk_key}_c{chunk_tokens}_g{group_id}"


def window_chunks(group: KVGroup, end: int, chunk_tokens: int) -> range:
    """Chunks a sliding-window group needs to resume at token ``end``.

    The token at ``end`` attends to the ``sliding_window`` tokens ending at
    itself, so the cache must hold tokens ``[end - window + 1, end)``.
    """
    assert group.sliding_window is not None
    first = max(0, end - group.sliding_window + 1) // chunk_tokens
    return range(first, -(-end // chunk_tokens))


def hit_chunks(
    groups: list[KVGroup],
    num_chunks: int,
    chunk_tokens: int,
    has_object: Callable[[int, KVGroup], bool],
) -> tuple[int, int]:
    """How many chunks a request can load when several groups must agree.

    A hit of ``k`` chunks resumes at token ``k * chunk_tokens`` and needs:

    - every full-attention or MLA group: chunks ``0 .. k-1``;
    - every sliding-window group, and every MLA group of sliding-window
      layers: the chunks its window covers there;
    - every Mamba group: chunk ``k-1``, whose object is the state there;
    - a skipped group: nothing, since vLLM rebuilds it.

    A Mamba state is stored only for a chunk that ended a scheduler step, so
    the hit is the longest full-attention prefix cut back to such a chunk.

    Args:
        groups: The model's KV cache groups.
        num_chunks: Chunks that may hit, already short of the prompt's last
            token.
        chunk_tokens: Tokens per chunk.
        has_object: Whether the object of (chunk index, group) is stored.

    Returns:
        ``(hit, prefix)``: the chunks to load, and the chunks the
        full-attention groups allow (all ``num_chunks`` without such a
        group). ``hit < prefix`` when a later chunk lacks a Mamba state or a
        sliding window.
    """
    full = [g for g in groups if g.kind in (GROUP_FULL, GROUP_MLA) and not g.windowed]
    prefix = next(
        (i for i in range(num_chunks) if not all(has_object(i, g) for g in full)),
        num_chunks,
    )

    def resumable(k: int, g: KVGroup) -> bool:
        if g.kind == GROUP_MAMBA:
            return has_object(k - 1, g)
        if g.windowed:
            window = window_chunks(g, k * chunk_tokens, chunk_tokens)
            return all(has_object(i, g) for i in window)
        return True

    for k in range(prefix, 0, -1):
        if all(resumable(k, g) for g in groups):
            return k, prefix
    return 0, prefix


@dataclass(frozen=True)
class GroupAdmission:
    """The blocks vLLM gives one request in one KV cache group.

    vLLM allocates every group's blocks from the same pool. Admission for an
    async load therefore counts even the groups Maru skips.

    Attributes:
        block_size: Tokens per block in the group.
        cap: vLLM's per-request admission cap for a sliding-window group
            (``max_admission_blocks_per_request``), None for no cap.
        fixed: Blocks a request holds whatever its length, as a circular
            buffer's one block; None otherwise.
    """

    block_size: int
    cap: int | None = None
    fixed: int | None = None

    def blocks(self, tokens: int) -> int:
        """Blocks a request of ``tokens`` tokens holds in this group."""
        if self.fixed is not None:
            return self.fixed
        blocks = -(-tokens // self.block_size)
        return blocks if self.cap is None else min(blocks, self.cap)


def chunk_unit(groups: list[KVGroup], block_size: int) -> int:
    """Tokens a chunk is a multiple of, so it holds whole blocks of each group.

    vLLM schedules a model with several groups in the least common multiple
    of their block sizes, while ``cache_config.block_size`` is only the
    smallest block size it prefix-caches: 32 for DeepSeek-V4.1's sliding
    windows when bounded replay is off, beside its MLA group's 64.

    Args:
        groups: The model's KV cache groups.
        block_size: ``cache_config.block_size``.
    """
    return math.lcm(block_size, *(g.block_size for g in groups))


def chunk_tokens_for_groups(
    groups: list[KVGroup], chunk_tokens: int, block_size: int
) -> int:
    """Chunk size the groups allow.

    A Mamba group keeps a state snapshot only at a block end, and in align
    mode only at the block where a scheduler step ends. A chunk can carry a
    state only if it ends on a block end, and any block end can be a step
    end, so chunk = block. Attention-only groups accept any multiple of the
    block size.

    Args:
        groups: The model's KV cache groups.
        chunk_tokens: Configured chunk size, already a multiple of
            ``chunk_unit``.
        block_size: vLLM block size in tokens.
    """
    if any(g.kind == GROUP_MAMBA for g in groups):
        return block_size
    return chunk_tokens


def one_group_hint(groups: list[KVGroup]) -> str:
    """How to run a model without a Mamba group as one KV cache group instead.

    vLLM can merge sliding-window layers into full attention when its hybrid
    KV cache manager is off; Mamba layers it cannot merge, nor DeepSeek-V4.1's
    skipped and MLA groups. The attention backend must then take layers with
    different windows in one group, which FlashInfer (vLLM 0.30's default on
    Blackwell) does not.
    """
    if any(g.kind in (GROUP_MAMBA, GROUP_SKIP, GROUP_MLA) for g in groups):
        return ""
    hint = (
        "; or start vLLM with --disable-hybrid-kv-cache-manager to run the "
        "model as one KV cache group"
    )
    if any(g.kind == GROUP_SLIDING_WINDOW for g in groups):
        hint += (
            " (FlashInfer refuses one group whose layers use different sliding "
            "windows; --attention-backend TRITON_ATTN accepts it)"
        )
    return hint


def _check_mamba_manager(groups: list[KVGroup]) -> None:
    """Refuse the Mamba-type groups of vLLM 0.35+ (see ``_UNCHECKED_MAMBA``)."""
    if any(_UNCHECKED_MAMBA in (g.spec_name, *g.member_specs) for g in groups):
        raise ValueError(
            "MaruKVConnector does not support Mamba-type KV cache groups on "
            "vLLM 0.35 and later yet: vLLM can now keep a state that ends "
            "inside a block, and Maru stores each block's state as the one at "
            "the block's end. Use vLLM 0.34 or older for this model"
        )


def check_multi_group_support(
    groups: list[KVGroup],
    *,
    block_size: int,
    use_layerwise: bool,
    speculative_method: str | None,
    sync_loads: bool,
    sees_members: bool = False,
) -> None:
    """Reject group combinations the connector cannot store correctly.

    A model with one group passes (``check_one_group_support`` checks it).
    Several groups are supported in chunkwise (packed) format with full
    attention, sliding window, Mamba (``align``) and MLA groups whose
    attention groups share one KV shape, with async loads; in layerwise
    format only when every stored group is an MLA group (DeepSeek-V4.1). A
    Mamba group beside an MLA group is supported only as Qwen3.8-Flash-Next
    has them (see ``_check_mamba_beside_mla``). The one speculative decoding
    method supported is DSpark (``DSPARK_METHOD``), without a Mamba group:
    vLLM puts its draft layers in groups like any other layer (DeepSeek-V4.1's
    draft windows in the target's window groups), and the drafter writes a
    token's draft KV in the step that computes the token, before the
    connector stores it.
    Every group uses vLLM's block size, but an MLA group may use another
    (DeepSeek-V4.1's 64-token MLA blocks beside its 32-token windows); the
    chunk then holds whole blocks of each (``chunk_unit``). Groups vLLM does
    not prefix-cache are skipped and take no part in the checks. Node and CXL paths check
    their supported group layouts in ``MaruKVConnector``.

    Args:
        groups: The model's KV cache groups.
        block_size: ``cache_config.block_size``, which the connector uses.
        use_layerwise: ``maru_use_layerwise``.
        speculative_method: The speculative decoding method configured, or
            None without speculative decoding.
        sync_loads: Whether loads run in the forward step
            (``maru_async_load=false``). With several groups, async loads are
            the default.
        sees_members: Whether ``groups`` describe every layer of each group,
            as the worker's do. The scheduler's describe a group whose layers
            keep different specs by its first member alone.

    Raises:
        ValueError: With the reason and the setting to change.
    """
    if len(groups) <= 1:
        return
    _check_mamba_manager(groups)
    stored = [g for g in groups if g.kind != GROUP_SKIP]
    if not stored:
        raise ValueError(
            "MaruKVConnector stores only the KV cache groups vLLM prefix-caches, "
            f"and this model has none{one_group_hint(groups)}"
        )
    unsupported = [g for g in stored if g.kind == GROUP_UNSUPPORTED]
    if unsupported:
        raise ValueError(
            "MaruKVConnector does not support KV cache groups of type "
            f"{', '.join(sorted({_group_label(g) for g in unsupported}))} "
            "alongside other groups; supported are "
            f"{', '.join([*_SUPPORTED_SPECS, *sorted(_MLA_SPECS)])}"
            f"{one_group_hint(groups)}"
        )
    shaped = [g for g in stored if g.kv_shape is not None]
    if len({g.kv_shape for g in shaped}) > 1:
        # MiMo-V2 and Inkling give their sliding-window layers their own KV
        # heads and head size. vLLM then also gives those groups different
        # block sizes, to keep one page size.
        raise ValueError(
            "MaruKVConnector does not support attention groups whose KV heads "
            "differ in count or size; it stores every group with one head shape "
            "and one block size ("
            + "; ".join(f"group {g.group_id}: {_kv_shape_text(g)}" for g in shaped)
            + ")"
        )
    if use_layerwise and any(g.kind != GROUP_MLA for g in stored):
        raise ValueError(
            "MaruKVConnector supports models with several KV cache groups in "
            "layerwise format only when every group it stores is an MLA group "
            "(DeepSeek-V4.1); otherwise only in chunkwise format. Set "
            f"maru_use_layerwise=false{one_group_hint(groups)}"
        )
    kinds = {g.kind for g in stored}
    if speculative_method is not None and GROUP_MAMBA in kinds:
        # In align mode vLLM keeps a block per draft token at the end of a
        # request's Mamba block list and moves one into place when a state
        # lands there, but a connector learns only the blocks appended. The
        # block list the scheduler tracks can then name, at a chunk's end, a
        # block no kernel wrote, and Maru would store it as the chunk's state.
        # Checked before the method: no method works here, DSpark included.
        raise ValueError(
            "MaruKVConnector does not support speculative decoding "
            f"({speculative_method!r}) with a Mamba-type KV cache group: vLLM "
            "moves a Mamba state block within the request's last blocks "
            "without telling the connector"
        )
    if speculative_method is not None and speculative_method != DSPARK_METHOD:
        raise ValueError(
            "MaruKVConnector supports speculative decoding on models with "
            f"several KV cache groups only with DSpark ({DSPARK_METHOD!r}), "
            f"not {speculative_method!r}{one_group_hint(groups)}"
        )
    if {GROUP_MAMBA, GROUP_MLA} <= kinds:
        _check_mamba_beside_mla(stored, block_size, sees_members)
    for g in stored:
        if g.kind == GROUP_MAMBA and g.mamba_cache_mode != "align":
            # vLLM 0.30 sets "none" whenever prefix caching is off, even over
            # --mamba-cache-mode align, and defaults to "align" when it is on.
            raise ValueError(
                "MaruKVConnector needs Mamba state snapshots at block ends: "
                "keep vLLM's prefix caching on and its Mamba cache mode "
                "'align', the default with prefix caching "
                f"(--mamba-cache-mode align; got {g.mamba_cache_mode!r})"
            )
    # An MLA group is copied block by block, and a chunk (a multiple of
    # chunk_unit) holds whole blocks of it whatever its block size.
    if any(g.kind != GROUP_MLA and g.block_size != block_size for g in stored):
        raise ValueError(
            "MaruKVConnector needs every KV cache group other than an MLA group "
            f"to use the block size {block_size} (got "
            f"{sorted({g.block_size for g in stored})}){one_group_hint(groups)}"
        )
    if sync_loads:
        # A failed sync load is reported by its blocks, which vLLM 0.31+
        # refuses with several groups: block ids are unique only within a
        # group. Only requests waiting for KV can report failure by request
        # ID. vLLM 0.30 accepts block IDs, but its V2 model runner does not
        # rewind device-side state under "recompute" (vllm-project/vllm#49250).
        raise ValueError(
            "MaruKVConnector loads a model with several KV cache groups only "
            "between steps (maru_async_load=true, its default for such a "
            "model): vLLM 0.31 and later stop the engine on a failed sync "
            "load of such a model (xcena-dev/maru#126), and vLLM 0.30 "
            "recomputes one into wrong output under kv_load_failure_policy="
            "'recompute' (vllm-project/vllm#49250). Remove "
            f"maru_async_load=false{one_group_hint(groups)}"
        )


def _check_mamba_beside_mla(
    stored: list[KVGroup], block_size: int, sees_members: bool
) -> None:
    """Refuse a Mamba group beside an MLA group, except Qwen3.8-Flash-Next's.

    A Mamba group pins the chunk to one block (``chunk_tokens_for_groups``).
    Qwen3.8-Flash-Next's MLA group, its full-attention layers with the
    indexer's compressed keys, uses that block size and keeps every block, so
    a chunk's object is its one block. Refused are:

    - an MLA group with another block size, of which the chunk holds no
      whole block, or with a sliding window;
    - an MLA group of MLA caches alone, as GLM-5.3-Flash's DSA caches beside
      its Kimi Delta Attention states, which has not been run. Only the
      worker can tell: it sees every member of the group, and the scheduler
      only the first, an MLA cache in both models. A worker that refuses
      stops the engine at startup like any other.

    Args:
        stored: The groups the connector stores.
        block_size: ``cache_config.block_size``, which the chunk is.
        sees_members: Whether ``stored`` describe every layer of each group
            (the worker's): an MLA group that names no full-attention member
            then has none.

    Raises:
        ValueError: For a pair that is not supported.
    """
    for g in stored:
        if g.kind != GROUP_MLA:
            continue
        if g.block_size != block_size or g.windowed:
            raise ValueError(
                "MaruKVConnector supports a Mamba-type KV cache group beside an "
                "MLA group only when the MLA group uses the block size "
                f"{block_size} and no sliding window: with a Mamba-type group a "
                f"chunk is one block (group {g.group_id} has {g.block_size}-token "
                f"blocks{', with a sliding window' if g.windowed else ''})"
            )
        if (g.member_specs or sees_members) and (
            "FullAttentionSpec" not in g.member_specs
        ):
            raise ValueError(
                "MaruKVConnector does not support a model with both a Mamba-type "
                "and an MLA KV cache group, such as GLM-5.3-Flash, unless the MLA "
                "group is of full-attention layers that each keep an MLA cache, "
                f"as in Qwen3.8-Flash-Next (group {g.group_id} is a "
                f"{_group_label(g)})"
            )


def _kv_shape_text(group: KVGroup) -> str:
    assert group.kv_shape is not None
    heads, k_size, v_size = group.kv_shape
    sizes = f"{k_size}" if v_size == k_size else f"{k_size} (V {v_size})"
    return f"{heads} KV heads per rank of size {sizes}"


def check_one_group_support(groups: list[KVGroup]) -> None:
    """Reject a single group the connector cannot store correctly.

    vLLM puts layers of one kind in one group even when their KV differs in
    shape, as ``UniformTypeKVCacheSpecs``: DeepSeek-V3.2's MLA latent and its
    indexer cache, or, with the hybrid KV cache manager off, sliding-window
    and full layers whose KV heads differ. The connector handles every layer
    of a one-group model in the first layer's shape. A Mamba-type group of
    vLLM 0.35+ is refused too.

    Raises:
        ValueError: For such a group.
    """
    if len(groups) == 1:
        _check_mamba_manager(groups)
    if len(groups) == 1 and groups[0].spec_name == "UniformTypeKVCacheSpecs":
        raise ValueError(
            "MaruKVConnector does not support a KV cache group whose layers "
            "keep different KV cache specs (vLLM's UniformTypeKVCacheSpecs), "
            "such as an MLA latent next to an indexer cache; it handles every "
            "layer of a one-group model in the first layer's shape"
        )


@dataclass(frozen=True, eq=False)
class GroupCache:
    """One group's registered GPU tensors, in the group's layer order.

    A layer's index in ``tensors`` is its position in the group's Maru
    object, and the same index in ``group.layer_names`` names it.

    Attributes:
        group: The group.
        tensors: For an attention group, each layer's paged KV tensor; all
            share one shape, dtype and strides. For a Mamba group, each
            layer's state as a ``uint8`` view of shape ``[num_blocks,
            state_bytes]``: row ``b`` is block ``b``'s state. For an MLA
            group, one ``uint8`` view of shape ``[num_blocks,
            group_page_bytes]`` over every layer at once: row ``b`` is block
            ``b``.
        layout: Paged KV layout of an attention group; None for Mamba and
            MLA groups.
        spans: For an MLA group, each layer's ``(offset, bytes)`` inside a
            row of ``tensors[0]``, in the group's layer order: the layerwise
            format stores one object per span. Empty otherwise.
    """

    group: KVGroup
    tensors: tuple[torch.Tensor, ...]
    layout: KVLayout | None = None
    spans: tuple[tuple[int, int], ...] = ()


def state_view(name: str, kv: Any, slot_bytes: int, state_bytes: int) -> torch.Tensor:
    """A Mamba layer's per-block state as ``uint8 [num_blocks, state_bytes]``.

    vLLM lays one layer's state for one block out contiguously at the start
    of that block's slot, and registers it either as a list of state tensors
    (``[conv_state, ssm_state]``, vLLM 0.23) or as one int8 tensor of the
    whole state (0.30). Both become the same byte view, which aliases vLLM's
    memory: writing a row writes that block's state.

    A layer's blocks are one slot apart when each layer keeps a region of
    its own, and further apart when vLLM packs every layer of a group side
    by side in each block (Qwen3.8-Flash-Next): a block then also holds the
    group's other layers, and the bytes a wider group needs. The view steps
    by the distance the tensors report.

    Args:
        name: Layer name, for errors.
        kv: The layer's registered value.
        slot_bytes: Bytes of the layer's slot in a block; consecutive blocks
            are at least that far apart.
        state_bytes: Bytes of one block's state, from the group's spec.

    Raises:
        ValueError: The tensors are not one contiguous state per block slot,
            or not the whole state the spec describes.
    """
    tensors = list(kv) if isinstance(kv, (list, tuple)) else [kv]
    first = tensors[0]
    base = first.data_ptr()
    block_bytes = first.stride(0) * first.element_size()
    registered = 0
    for t in tensors:
        if (
            t.stride(0) * t.element_size() != block_bytes
            or block_bytes < slot_bytes
            or t.data_ptr() != base + registered
            or not t[0].is_contiguous()
        ):
            raise ValueError(
                f"MaruKVConnector cannot read the Mamba state of {name}: "
                f"expected one contiguous state per block, blocks at least "
                f"the {slot_bytes}-byte slot apart (got shape "
                f"{tuple(t.shape)}, stride {t.stride()})"
            )
        registered += t[0].numel() * t.element_size()
    if registered != state_bytes:
        raise ValueError(
            f"MaruKVConnector: {name} registers {registered} B of Mamba state "
            f"per block, but its spec describes {state_bytes} B"
        )
    storage = first.untyped_storage()
    view = torch.empty(0, dtype=torch.uint8, device=first.device)
    view.set_(
        storage,
        base - storage.data_ptr(),
        (first.shape[0], state_bytes),
        (block_bytes, 1),
    )
    return view


def _fills_its_span(t: torch.Tensor) -> bool:
    """Whether ``t`` covers a range of memory with no gaps, in any axis order.

    A layer's bytes of one block are then the ``numel`` elements from its
    first one, whichever axis vLLM's layout puts outermost: Qwen3.8-Flash-
    Next's KV is registered as ``[heads, tokens, K|V]`` over memory laid out
    token by token. True when the axes, taken from the innermost outwards,
    each step by the elements the axes inside them hold.
    """
    inner = 1
    for stride, size in sorted(zip(t.stride(), t.shape, strict=True)):
        if size == 1:
            continue
        if stride != inner:
            return False
        inner *= size
    return True


def _heads_before_tokens(t: torch.Tensor) -> bool:
    """Whether a logical page ``[blocks, heads, states, width]`` keeps
    several heads one after another in a block, each with all its states."""
    return t.dim() == 4 and t.shape[1] > 1 and t.stride(1) > t.stride(2)


def group_block_view(
    group: KVGroup, kv_caches: dict[str, Any]
) -> tuple[torch.Tensor, tuple[tuple[int, int], ...]]:
    """An MLA group's blocks as ``uint8 [num_blocks, group_page_bytes]``.

    vLLM can keep every KV cache group in one buffer that gives each block id
    one range of bytes, each group laying its layers out one after another
    from the start of that range (DeepSeek-V4.1's block holds its compressed
    KV and indexer keys side by side this way, and Qwen3.8-Flash-Next's its
    compressed keys and full-attention KV). Row ``b`` of the view is
    block ``b``'s bytes for this group. It aliases vLLM's memory: writing a
    row writes that block of every layer in the group.

    Args:
        group: An MLA group; ``group_page_bytes`` is its bytes per block.
        kv_caches: ``register_kv_caches``' argument, holding every layer of
            the group.

    Returns:
        The view, and each layer's ``(offset, bytes)`` inside a row, in the
        group's layer order.

    A layer with several KV heads (Qwen3.8-Flash-Next's full-attention KV at
    TP=1) must keep them token by token, as vLLM's default layout for the
    model does (BLNHC). Head by head (BLHNC) the block holds the same bytes
    in another order under the same object key, so engines that differ in
    it would load each other's blocks scrambled; that order is refused.

    Raises:
        ValueError: The layers keep a tensor each (``group_page_bytes`` is
            0), do not share one buffer and block stride, do not fit in the
            first ``group_page_bytes`` bytes of each block, or keep several
            heads head by head.
    """
    page = group.group_page_bytes
    if not page:
        raise ValueError(
            f"MaruKVConnector: the layers of KV cache group {group.group_id} "
            "keep a tensor each; Maru copies an MLA group only when vLLM lays "
            "its layers out one after another in each block"
        )
    tensors = [kv_caches[n] for n in group.layer_names]
    first = tensors[0]
    storage = first.untyped_storage()
    base = storage.data_ptr()
    if any(t.untyped_storage().data_ptr() != base for t in tensors):
        raise ValueError(
            f"MaruKVConnector: the layers of KV cache group {group.group_id} "
            "are not in one buffer; Maru copies each block of an MLA group "
            "as one range of bytes"
        )
    stride = first.stride(0) * first.element_size()
    geometry = {(t.shape[0], t.stride(0) * t.element_size()) for t in tensors}
    if len(geometry) > 1:
        raise ValueError(
            f"MaruKVConnector: the layers of KV cache group {group.group_id} "
            f"differ in block count or block stride (got {sorted(geometry)})"
        )
    if any(_heads_before_tokens(t) for t in tensors):
        raise ValueError(
            f"MaruKVConnector: KV cache group {group.group_id} keeps the KV of "
            "several heads head by head in each block; Maru copies such a "
            "group only when vLLM lays it out token by token, its default for "
            "the model (unset VLLM_KV_CACHE_LAYOUT, or set it to BLNHC)"
        )
    offsets = [t.data_ptr() - base for t in tensors]
    ends = [
        offset + t[0].numel() * t.element_size()
        for offset, t in zip(offsets, tensors, strict=True)
    ]
    start = min(offsets)
    if (
        any(
            not 0 <= offset < stride or not _fills_its_span(t[0])
            for offset, t in zip(offsets, tensors, strict=True)
        )
        or max(ends) - start > page
        or start + page > stride
    ):
        raise ValueError(
            f"MaruKVConnector: the layers of KV cache group {group.group_id} "
            f"do not fit in the first {page} bytes of each {stride}-byte block"
        )
    view = torch.empty(0, dtype=torch.uint8, device=first.device)
    view.set_(storage, start, (first.shape[0], page), (stride, 1))
    spans = tuple(
        (offset - start, end - offset)
        for offset, end in zip(offsets, ends, strict=True)
    )
    return view, spans


def group_caches(
    groups: list[KVGroup],
    kv_caches: dict[str, Any],
    *,
    kv_layout: str | None,
    num_kv_heads: int | None,
    head_size: int | None,
    num_blocks: int | None = None,
) -> list[GroupCache]:
    """Map the worker's registered tensors onto the KV cache groups.

    Every layer a stored group lists must be registered. Layers that no group
    lists (none for the supported models) are left alone, and so are the
    groups vLLM does not prefix-cache: they get no cache, so callers find a
    group's cache by ``cache.group.group_id``, not by its position. An MLA
    group gets one view of its blocks (:func:`group_block_view`). An
    attention group's layout comes from its first layer, and every layer of
    the group must share its shape, dtype and strides. When the attention
    backend takes smaller blocks, the layout describes the kernel blocks vLLM
    splits each block into (see ``_detect_block_kv_layout``). A block of KV
    may not exceed the group's ``slot_bytes``, which the object sizes are
    computed from; it is smaller when vLLM pads the page.

    Args:
        groups: The model's KV cache groups.
        kv_caches: ``register_kv_caches``' argument.
        kv_layout: What ``_vllm_kv_cache_layout`` returned: "NHD"/"HND", a
            vLLM 0.29+ layout name, or None when unknown.
        num_kv_heads: KV heads per rank. Required for attention groups: a
            fused layout read without it can take the head axis for K/V.
        head_size: Width of one head, when known.
        num_blocks: vLLM's block count, when known; a tensor in kernel blocks
            must hold ``k`` of them for each block.

    Raises:
        ValueError: A layer is missing, or its tensor does not match the
            group's spec.
    """
    caches = []
    for g in groups:
        if g.kind == GROUP_SKIP:
            continue
        missing = [n for n in g.layer_names if n not in kv_caches]
        if missing:
            raise ValueError(
                f"MaruKVConnector: KV cache group {g.group_id} lists layers "
                f"with no registered tensor: {missing}"
            )
        if g.kind == GROUP_MAMBA:
            views = tuple(
                state_view(n, kv_caches[n], g.slot_bytes, g.state_bytes)
                for n in g.layer_names
            )
            caches.append(GroupCache(g, views))
            continue
        if g.kind == GROUP_MLA:
            view, spans = group_block_view(g, kv_caches)
            caches.append(GroupCache(g, (view,), spans=spans))
            continue
        if num_kv_heads is None:
            raise ValueError(
                "MaruKVConnector needs the model's KV head count to read the "
                f"KV layout of group {g.group_id}"
            )
        tensors = tuple(kv_caches[n] for n in g.layer_names)
        first = tensors[0]
        shape = tuple(first.shape)
        if any(
            t.shape != first.shape
            or t.dtype != first.dtype
            or t.stride() != first.stride()
            for t in tensors
        ):
            raise ValueError(
                f"MaruKVConnector: layers of KV cache group {g.group_id} differ "
                "in shape, dtype or strides"
            )
        layout = _detect_block_kv_layout(
            shape, g.block_size, kv_layout, num_kv_heads, head_size, num_blocks
        )
        if layout is None:
            raise ValueError(
                f"MaruKVConnector cannot read the KV layout {shape} of group "
                f"{g.group_id}"
            )
        # Per token, so that a block split into kernel blocks counts them all.
        block_bytes = (
            first.numel()
            * first.element_size()
            * g.block_size
            // layout.page_buffer_size
        )
        if block_bytes > g.slot_bytes:
            raise ValueError(
                f"MaruKVConnector: a block of group {g.group_id} holds "
                f"{block_bytes} B on the GPU, more than its spec's {g.slot_bytes} B"
            )
        caches.append(GroupCache(g, tensors, layout))
    return caches
