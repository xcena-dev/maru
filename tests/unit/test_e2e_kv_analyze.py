# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Witness analysis: the KV and state bytes Maru loaded against the computed."""

import itertools
import json
from pathlib import Path

from tests.e2e.kv.analyze import analyze

_clock = itertools.count(1)


def _register(rank: int, kinds=("full",)) -> dict:
    groups = [
        {"group": i, "kind": kind, "block_size": 16, "layers": [{"name": f"g{i}.l0"}]}
        for i, kind in enumerate(kinds)
    ]
    return {"ev": "register", "rank": rank, "chunk_tokens": 256, "groups": groups}


def _rec(ev: str, rank: int, req: str, layers: dict, zero=(), hi=0) -> dict:
    """layers: name -> (kind, prefixes, digests); hi: end of the tokens loaded."""
    out = {}
    for name, (kind, prefixes, digests) in layers.items():
        out[name] = {
            "kind": kind,
            "group": int(name[1 : name.index(".")]),
            "blocks": list(range(len(prefixes))),
            "prefix": list(prefixes),
            "digest": list(digests),
            "nonzero": [0 if p in zero else 1 for p in prefixes],
            "bytes": 100,  # of one entry, as the witness writes it
        }
    return {"ev": ev, "rank": rank, "req": req, "lo": 0, "hi": hi, "layers": out}


def _write(d: Path, records: list[dict]) -> Path:
    for r in records:
        r.setdefault("t", next(_clock))
        rank_dir = d / f"rank{r['rank']}"
        rank_dir.mkdir(parents=True, exist_ok=True)
        with open(rank_dir / "witness.jsonl", "a") as f:
            f.write(json.dumps(r) + "\n")
    return d


KV = {"g0.l0": ("kv", ["p1", "p2"], ["d1", "d2"])}


def _basic(rank=0, l_layers=None):
    return [
        _register(rank),
        _rec("S", rank, "r1", KV),
        _rec("L", rank, "r3", l_layers or KV),
    ]


def test_analyze_pass(tmp_path):
    res = analyze(_write(tmp_path, _basic()))
    assert res["ok"], res["reasons"]
    assert res["equal"] == 2
    assert res["chunk_tokens"] == 256
    assert res["differ"] == 0
    assert res["bytes_compared"] == 200


def test_analyze_differ_fails(tmp_path):
    bad = {"g0.l0": ("kv", ["p1", "p2"], ["d1", "XX"])}
    res = analyze(_write(tmp_path, _basic(l_layers=bad)))
    assert not res["ok"]
    assert res["differ"] == 1
    assert res["reasons"]


def test_analyze_zero_block_fails(tmp_path):
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV, zero={"p2"}),
        _rec("L", 0, "r3", KV, zero={"p2"}),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["zero"] == 1


def test_analyze_load_compared_in_part_fails(tmp_path):
    # The load filled tokens [0, 32), two 16-token blocks; a witness that
    # recorded one of them must not pass on that block alone.
    full = [_register(0), _rec("S", 0, "r1", KV), _rec("L", 0, "r3", KV, hi=32)]
    res = analyze(_write(tmp_path / "full", full))
    assert res["ok"], res["reasons"]
    assert res["loads"] == [{"rank": 0, "req": "r3", "lo": 0, "hi": 32}]
    one = {"g0.l0": ("kv", ["p1"], ["d1"])}
    part = [_register(0), _rec("S", 0, "r1", KV), _rec("L", 0, "r3", one, hi=32)]
    res = analyze(_write(tmp_path / "part", part))
    assert not res["ok"]
    assert any("1 of 2" in r for r in res["reasons"])


def test_analyze_noref_fails(tmp_path):
    extra = {"g0.l0": ("kv", ["p1", "p2", "p3"], ["d1", "d2", "d3"])}
    res = analyze(_write(tmp_path, _basic(l_layers=extra)))
    assert not res["ok"]
    assert res["noref"] == 1


def test_analyze_missing_rank_fails(tmp_path):
    recs = [*_basic(0), _register(1), _rec("S", 1, "r1", KV)]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["ranks"] == [0, 1]
    assert res["ranks_with_load"] == [0]


STATE = {"g1.l0": ("state", ["p2"], ["s2"])}


def _with_state(l_state=None):
    return [
        _register(0, kinds=("full", "mamba")),
        _rec("S", 0, "r1", {**KV, **STATE}),
        _rec("L", 0, "r3", {**KV, **(l_state or STATE)}),
    ]


def test_analyze_state_differ_fails(tmp_path):
    res = analyze(_write(tmp_path, _with_state({"g1.l0": ("state", ["p2"], ["XX"])})))
    assert not res["ok"]
    assert res["state_differ"] == 1


def _corrupt(rank, req, target, targets):
    return {
        "ev": "corrupt",
        "rank": rank,
        "req": req,
        "target": target,
        "mode": "lsb",
        "targets": targets,
    }


def test_analyze_corrupt_detected_exact(tmp_path):
    bad = {"g0.l0": ("kv", ["p1", "p2"], ["d1", "XX"])}
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV),
        _corrupt(0, "r3", "kv", [["g0.l0", "p2"]]),
        _rec("L", 0, "r3", bad),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["corrupt_detected"] is True
    assert res["ok"], res["reasons"]


def test_analyze_corrupt_missed_not_detected(tmp_path):
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV),
        _corrupt(0, "r3", "kv", [["g0.l0", "p2"]]),
        _rec("L", 0, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["corrupt_detected"] is False
    assert not res["ok"]


def test_analyze_error_event_fails(tmp_path):
    recs = [*_basic(), {"ev": "error", "rank": 0, "at": "L", "error": "boom"}]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["errors"]


def test_analyze_rank_mixup_fails(tmp_path):
    # TP=2 with split heads: rank 1 loading rank 0's heads must not pass
    recs = [
        _register(0),
        _register(1),
        _rec("S", 0, "r1", {"g0.l0": ("kv", ["p1"], ["heads0"])}),
        _rec("S", 1, "r1", {"g0.l0": ("kv", ["p1"], ["heads1"])}),
        _rec("L", 0, "r3", {"g0.l0": ("kv", ["p1"], ["heads0"])}),
        _rec("L", 1, "r3", {"g0.l0": ("kv", ["p1"], ["heads0"])}),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["differ"] == 1
    assert res["equal_other"] == 0


def test_analyze_cross_rank_fallback_only_for_mla(tmp_path):
    # a full-attention rank without its own reference has nothing to compare
    recs = [
        _register(0),
        _register(1),
        _rec("S", 0, "r1", KV),
        _rec("L", 0, "r3", KV),
        _rec("L", 1, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["equal_other"] == 0


def test_analyze_group_not_compared_fails(tmp_path):
    # two KV cache groups registered, only one compared
    recs = [
        _register(0, kinds=("full", "full")),
        _rec("S", 0, "r1", KV),
        _rec("L", 0, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert any("group 1" in r for r in res["reasons"])
