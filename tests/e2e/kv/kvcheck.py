# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""KV witness for MaruKVConnector (test helper; Maru itself is unchanged).

A subclass of MaruKVConnector that reads vLLM's own cache tensors and
records a digest of what the GPU holds at two moments:

  S  after the forward pass of a prefill step: the KV the model just
     computed, which Maru stores. For a Mamba-type group, the state in the
     block where the step ended, when it ended at a chunk end: the state
     Maru stores (``_gather_states``).
  L  after Maru loaded a request and before the forward pass that uses it:
     the KV blocks the load filled and, for a Mamba-type group, the state in
     the block where the hit ends (``_place_state``).

An entry names its block by the hash of the prompt tokens up to the block's
end, so S of one request and L of another line up without sharing block
ids, process or run. ``tests.e2e.kv.analyze`` compares them.

Negative control: ``MARU_E2E_CORRUPT`` (lsb, msb, zero, swap) corrupts what
Maru just loaded, on the GPU and before the witness and the forward read it;
``MARU_E2E_CORRUPT_TARGET`` (kv, state) picks the KV or the Mamba state.
The record of what was corrupted lets the analysis check that exactly those
entries differ.

Use: kv_connector=CheckedMaruKVConnector,
kv_connector_module_path=tests.e2e.kv.kvcheck, MARU_E2E_KVCHECK_DIR=<dir>.
The witness synchronizes the model stream and the connector's copy streams at
every record, so it does not show timing races between copies and the forward.
It leaves vLLM's other streams alone: under PP the first stage receives the
last stage's sampled tokens on a side stream while the connector's hooks run,
and a device-wide synchronize there waits for a peer that waits for it.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from typing import Any

import numpy as np
import torch

from maru_vllm.connector import MaruConnectorMetadata, MaruKVConnector, _chunk_keys
from tests.e2e.kv.probe import is_warmup

__all__ = ["CheckedMaruKVConnector"]

_DIR = os.environ.get("MARU_E2E_KVCHECK_DIR", "")
_CORRUPT = os.environ.get("MARU_E2E_CORRUPT", "")
_CORRUPT_TARGET = os.environ.get("MARU_E2E_CORRUPT_TARGET", "kv")
_CORRUPT_BLOCK = 2  # the KV block corrupted: the third one the load filled
_MAMBA = "mamba"


def _rank() -> int:
    """The worker's rank in its engine: ``pp_rank * TP + tp_rank``, as vLLM
    orders its workers, so the stages' ranks follow one another."""
    try:
        from vllm.distributed.parallel_state import (
            get_pp_group,
            get_tensor_model_parallel_rank,
            get_tensor_model_parallel_world_size,
        )

        return int(get_pp_group().rank_in_group) * int(
            get_tensor_model_parallel_world_size()
        ) + int(get_tensor_model_parallel_rank())
    except Exception:
        return 0


def _digest(raw: np.ndarray) -> str:
    return hashlib.blake2b(raw.tobytes(), digest_size=8).hexdigest()


class CheckedMaruKVConnector(MaruKVConnector):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # (layer name, group id or None, block size, KV tensor)
        self._kc_layers: list[tuple[str, int | None, int, torch.Tensor]] = []
        # (group id, block size, [(layer name, uint8 [blocks, state_bytes])])
        self._kc_states: list[tuple[int, int, list[tuple[str, torch.Tensor]]]] = []
        self._kc_async: dict[str, Any] = {}
        self._kc_seq = 0
        self._kc_out: Any = None

    def _kc_sync(self) -> None:
        """Wait for the model stream and every stream the connector copies on.

        A stream waits for the streams it was made to wait on, so a staging
        stream behind a copy stream is covered too.
        """
        streams = [torch.cuda.current_stream()]
        for value in vars(self._worker).values():
            for item in value if isinstance(value, (list, tuple)) else (value,):
                if isinstance(item, torch.cuda.Stream):
                    streams.append(item)
        for stream in streams:
            stream.synchronize()

    # -- setup -----------------------------------------------------------
    def register_kv_caches(self, kv_caches: dict[str, torch.Tensor]):
        super().register_kv_caches(kv_caches)
        worker = self._worker
        groups: list[dict] = []
        if getattr(worker, "_multi_group", False):
            for cache in worker._group_caches:  # the groups Maru keeps
                g = cache.group
                names = list(g.layer_names)
                if g.kind == _MAMBA:
                    self._kc_states.append(
                        (
                            g.group_id,
                            g.block_size,
                            list(zip(names, cache.tensors, strict=True)),
                        )
                    )
                    shapes = [list(t.shape) for t in cache.tensors]
                else:
                    for name in names:
                        self._kc_layers.append(
                            (name, g.group_id, g.block_size, kv_caches[name])
                        )
                    shapes = [list(getattr(kv_caches[n], "shape", [])) for n in names]
                groups.append(
                    {
                        "group": g.group_id,
                        "kind": g.kind,
                        "block_size": g.block_size,
                        "state_bytes": getattr(g, "state_bytes", 0),
                        "sliding_window": getattr(g, "sliding_window", None),
                        "layers": [
                            {"name": n, "shape": s}
                            for n, s in zip(names, shapes, strict=True)
                        ],
                    }
                )
        else:
            for name, t in kv_caches.items():
                self._kc_layers.append((name, None, worker._block_size, t))
            groups.append(
                {
                    "group": None,
                    "kind": "full",
                    "block_size": worker._block_size,
                    "layers": [
                        {"name": n, "shape": list(getattr(t, "shape", []))}
                        for n, t in kv_caches.items()
                    ],
                }
            )
        self._kc_layers = [x for x in self._kc_layers if isinstance(x[3], torch.Tensor)]
        if not _DIR:
            return
        out_dir = os.path.join(_DIR, f"rank{_rank()}")
        os.makedirs(out_dir, exist_ok=True)
        self._kc_out = open(os.path.join(out_dir, "witness.jsonl"), "a")  # noqa: SIM115
        self._kc_write(
            {
                "ev": "register",
                "pid": os.getpid(),
                "chunk_tokens": worker._kv_chunk_tokens,
                "layerwise": bool(getattr(worker, "_use_layerwise", False)),
                "groups": groups,
            }
        )

    def _kc_write(self, rec: dict) -> None:
        if self._kc_out is None:
            return
        rec["t"] = round(time.time(), 6)
        rec["rank"] = _rank()
        self._kc_seq += 1
        rec["seq"] = self._kc_seq
        self._kc_out.write(json.dumps(rec) + "\n")
        self._kc_out.flush()

    # -- the witness -----------------------------------------------------
    def _kc_state_entries(self, req: Any, end: int) -> dict[str, dict]:
        """Entries of the state each Mamba group holds at token ``end``."""
        entries: dict[str, dict] = {}
        for gid, bs, layers in self._kc_states:
            ids = req.group_block_ids[gid]
            pos = end // bs - 1
            if pos < 0 or pos >= len(ids) or ids[pos] == 0:
                continue
            prefix = _chunk_keys(req.token_ids, bs)[pos]
            for name, states in layers:
                raw = states[ids[pos]].contiguous().cpu().numpy()
                entries[name] = {
                    "kind": "state",
                    "group": gid,
                    "blocks": [pos],
                    "block_ids": [ids[pos]],
                    "prefix": [prefix],
                    "digest": [_digest(raw)],
                    "nonzero": [int(np.count_nonzero(raw))],
                    "bytes": int(raw.nbytes),
                }
        return entries

    def _kc_witness(
        self, ev: str, req: Any, lo: int, hi: int, state_end: int | None, **extra: Any
    ) -> None:
        """Record the KV blocks holding tokens [lo, hi) and, if given, the
        state at ``state_end``. The probe's warm-up is not recorded."""
        if self._kc_out is None or is_warmup(req.token_ids):
            return
        try:
            self._kc_sync()  # queued copies have landed
            rec: dict[str, Any] = {
                "ev": ev,
                "req": req.req_id,
                "prompt_tokens": len(req.token_ids),
                "lo": lo,
                "hi": hi,
                "computed": req.num_computed_tokens,
                "scheduled": req.num_scheduled_tokens,
                "layers": {},
                **extra,
            }
            prefix_keys: dict[int, list[str]] = {}
            for name, gid, bs, t in self._kc_layers if hi > lo else ():
                ids = req.block_ids if gid is None else req.group_block_ids[gid]
                first, last = lo // bs, min(hi // bs, len(ids))  # whole blocks
                picked = [(i, ids[i]) for i in range(first, last) if ids[i] != 0]
                if not picked:
                    continue
                if bs not in prefix_keys:
                    prefix_keys[bs] = _chunk_keys(req.token_ids, bs)
                keys = prefix_keys[bs]
                index = torch.tensor([b for _, b in picked], device=t.device)
                rows = t.index_select(0, index).contiguous()
                raw = rows.view(len(picked), -1).view(torch.uint8).cpu().numpy()
                rec["layers"][name] = {
                    "kind": "kv",
                    "group": gid,
                    "blocks": [i for i, _ in picked],
                    "block_ids": [b for _, b in picked],
                    "prefix": [keys[i] for i, _ in picked],
                    "digest": [_digest(raw[k]) for k in range(len(picked))],
                    "nonzero": [
                        int(np.count_nonzero(raw[k])) for k in range(len(picked))
                    ],
                    "bytes": int(raw.shape[1]),
                }
            if state_end is not None:
                rec["layers"].update(self._kc_state_entries(req, state_end))
            if rec["layers"]:
                self._kc_write(rec)
        except Exception as e:  # a witness must never fail the engine
            self._kc_write(
                {"ev": "error", "at": ev, "req": req.req_id, "error": repr(e)}
            )

    def _kc_hit_end(self, req: Any) -> int:
        ct = self._worker._kv_chunk_tokens
        end = min(req.num_matched_chunks, len(req.token_ids) // ct) * ct
        if req.load_end_token is not None:
            end = min(end, req.load_end_token)
        return end

    # -- hooks -----------------------------------------------------------
    def start_load_kv(self, forward_context: Any, **kwargs: Any) -> None:
        metadata = self._get_connector_metadata()
        loads = (
            [r for r in metadata.requests if not r.is_store]
            if isinstance(metadata, MaruConnectorMetadata)
            else []
        )
        super().start_load_kv(forward_context, **kwargs)
        for r in loads:
            if r.async_load:
                self._kc_async[r.req_id] = r  # witnessed when reported loaded
            else:
                self._kc_loaded(r, "sync")

    def get_finished(self, finished_req_ids: set[str]):
        out = super().get_finished(finished_req_ids)
        for req_id in out[1] or ():
            r = self._kc_async.pop(req_id, None)
            if r is not None:
                self._kc_loaded(r, "async")
        return out

    def _kc_loaded(self, r: Any, mode: str) -> None:
        lo, hi = r.load_start_token, self._kc_hit_end(r)
        if _CORRUPT and not is_warmup(r.token_ids):
            try:
                self._kc_corrupt(r, lo, hi)
            except Exception as e:
                self._kc_write(
                    {"ev": "error", "at": "corrupt", "req": r.req_id, "error": repr(e)}
                )
        self._kc_witness("L", r, lo, hi, hi if self._kc_states else None, mode=mode)

    def wait_for_save(self):
        super().wait_for_save()
        metadata = self._get_connector_metadata()
        if not isinstance(metadata, MaruConnectorMetadata):
            return
        ct = self._worker._kv_chunk_tokens
        for r in metadata.requests:
            # Prefill steps only: the step computed prompt tokens.
            if not (
                r.is_store
                and r.num_scheduled_tokens > 0
                and r.num_computed_tokens < len(r.token_ids)
            ):
                continue
            end = min(r.num_computed_tokens + r.num_scheduled_tokens, len(r.token_ids))
            # Maru stores a Mamba state only where a step ended at a chunk end.
            state_end = end if self._kc_states and end % ct == 0 else None
            self._kc_witness("S", r, 0, end, state_end)

    # -- negative control --------------------------------------------------
    def _kc_skip(self, r: Any, why: str) -> None:
        self._kc_write(
            {
                "ev": "corrupt_skipped",
                "req": r.req_id,
                "target": _CORRUPT_TARGET,
                "mode": _CORRUPT,
                "why": why,
            }
        )

    def _kc_corrupt(self, r: Any, lo: int, hi: int) -> None:
        if getattr(self._worker, "_use_layerwise", False):
            self._kc_write(
                {
                    "ev": "error",
                    "at": "corrupt",
                    "req": r.req_id,
                    "error": "corrupt not supported with layerwise",
                }
            )
            return
        if _CORRUPT not in ("lsb", "msb", "zero", "swap"):
            raise ValueError(f"MARU_E2E_CORRUPT={_CORRUPT!r}")
        self._kc_sync()
        with torch.no_grad():
            if _CORRUPT_TARGET == "state":
                targets = self._kc_corrupt_state(r, hi)
            else:
                targets = self._kc_corrupt_kv(r, lo, hi)
        self._kc_sync()
        if targets:
            self._kc_write(
                {
                    "ev": "corrupt",
                    "req": r.req_id,
                    "target": _CORRUPT_TARGET,
                    "mode": _CORRUPT,
                    "targets": targets,
                }
            )

    @staticmethod
    def _kc_flip(t: torch.Tensor, idx: tuple, mask: int) -> None:
        el = t[idx].clone().reshape(1)
        el.view(torch.uint8)[0] ^= mask  # little endian: byte 0 holds low bits
        t[idx] = el[0]

    def _kc_corrupt_kv(self, r: Any, lo: int, hi: int) -> list[list[str]]:
        if not self._kc_layers:
            self._kc_skip(r, "no KV layer")
            return []
        name, gid, bs, t = self._kc_layers[0]
        ids = r.block_ids if gid is None else r.group_block_ids[gid]
        blk = lo // bs + _CORRUPT_BLOCK
        if blk + 1 >= min(hi // bs, len(ids)) or ids[blk] == 0:
            self._kc_skip(r, f"the load holds no KV block {blk}")
            return []
        keys = _chunk_keys(r.token_ids, bs)
        if _CORRUPT in ("lsb", "msb"):
            self._kc_flip(
                t, (ids[blk],) + (0,) * (t.dim() - 1), 1 if _CORRUPT == "lsb" else 0x40
            )
            return [[name, keys[blk]]]
        if _CORRUPT == "zero":
            t[ids[blk]].zero_()
            return [[name, keys[blk]]]
        # swap: overwrite the block with its neighbour in every KV layer
        targets = []
        for n, g, b_s, tt in self._kc_layers:
            gi = r.block_ids if g is None else r.group_block_ids[g]
            a = lo // b_s + _CORRUPT_BLOCK
            if a + 1 < min(hi // b_s, len(gi)) and gi[a] and gi[a + 1]:
                tt[gi[a]].copy_(tt[gi[a + 1]])
                targets.append([n, _chunk_keys(r.token_ids, b_s)[a]])
        return targets

    def _kc_corrupt_state(self, r: Any, hi: int) -> list[list[str]]:
        if not self._kc_states:
            self._kc_skip(r, "the model has no Mamba-type state")
            return []
        gid, bs, layers = self._kc_states[0]
        ids = r.group_block_ids[gid]
        pos = hi // bs - 1
        if pos < 0 or pos >= len(ids) or ids[pos] == 0:
            self._kc_skip(r, f"no state block at position {pos}")
            return []
        block = ids[pos]
        name, states = layers[0]
        if _CORRUPT in ("lsb", "msb"):
            states[block][0] ^= 1 if _CORRUPT == "lsb" else 0x40
        elif _CORRUPT == "zero":
            states[block].zero_()
        else:  # swap: the next layer's state in the same block
            if len(layers) < 2:
                self._kc_skip(r, "one state layer: nothing to swap with")
                return []
            states[block].copy_(layers[1][1][block])
        return [[name, _chunk_keys(r.token_ids, bs)[pos]]]
