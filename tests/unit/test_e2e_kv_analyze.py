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


def _rec(ev: str, rank: int, req: str, layers: dict, zero=()) -> dict:
    """layers: name -> (kind, prefixes, digests)."""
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
    return {"ev": ev, "rank": rank, "req": req, "lo": 0, "hi": 0, "layers": out}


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


def test_analyze_empty_dir_fails(tmp_path):
    res = analyze(tmp_path)
    assert not res["ok"]
    assert res["reasons"]


def test_analyze_equal_other_across_ranks(tmp_path):
    # rank 1 holds the same latent, computed nothing for it, and loads rank
    # 0's object
    recs = [
        _register(0, kinds=("mla",)),
        _register(1, kinds=("mla",)),
        _rec("S", 0, "r1", KV),
        _rec("L", 0, "r3", KV),
        _rec("L", 1, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["ok"], res["reasons"]
    assert res["equal"] == 2
    assert res["equal_other"] == 2


def test_analyze_ranks_identical(tmp_path):
    recs = [
        _register(0),
        _register(1),
        _rec("S", 0, "r1", KV),
        _rec("S", 1, "r1", KV),
        _rec("L", 0, "r3", KV),
        _rec("L", 1, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["ranks_identical"] == [2, 2]


STATE = {"g1.l0": ("state", ["p2"], ["s2"])}


def _with_state(l_state=None):
    return [
        _register(0, kinds=("full", "mamba")),
        _rec("S", 0, "r1", {**KV, **STATE}),
        _rec("L", 0, "r3", {**KV, **(l_state or STATE)}),
    ]


def test_analyze_state_pass(tmp_path):
    res = analyze(_write(tmp_path, _with_state()))
    assert res["ok"], res["reasons"]
    assert res["state_groups"] == 1
    assert res["state_equal"] == 1
    assert res["equal"] == 2


def test_analyze_state_differ_fails(tmp_path):
    res = analyze(_write(tmp_path, _with_state({"g1.l0": ("state", ["p2"], ["XX"])})))
    assert not res["ok"]
    assert res["state_differ"] == 1


def test_analyze_zero_state_is_legal(tmp_path):
    recs = [
        _register(0, kinds=("full", "mamba")),
        _rec("S", 0, "r1", {**KV, **STATE}),
        _rec("L", 0, "r3", {**KV, **STATE}),
    ]
    # an all-zero conv state is a legal state
    recs[1]["layers"]["g1.l0"]["nonzero"] = [0]
    recs[2]["layers"]["g1.l0"]["nonzero"] = [0]
    res = analyze(_write(tmp_path, recs))
    assert res["ok"], res["reasons"]


def test_analyze_state_group_without_state_compare_fails(tmp_path):
    recs = [
        _register(0, kinds=("full", "mamba")),
        _rec("S", 0, "r1", KV),
        _rec("L", 0, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert any("no state" in r for r in res["reasons"])


def test_analyze_state_not_compared_across_ranks(tmp_path):
    recs = [
        _register(0, kinds=("full", "mamba")),
        _register(1, kinds=("full", "mamba")),
        _rec("S", 0, "r1", {**KV, **STATE}),
        _rec("S", 1, "r1", KV),
        _rec("L", 0, "r3", {**KV, **STATE}),
        _rec("L", 1, "r3", {**KV, **STATE}),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert res["noref"] == 1
    assert res["state_equal"] == 1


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


def test_analyze_corrupt_zero_block_is_the_target(tmp_path):
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV),
        _corrupt(0, "r3", "kv", [["g0.l0", "p2"]]),
        _rec("L", 0, "r3", {"g0.l0": ("kv", ["p1", "p2"], ["d1", "00"])}, zero={"p2"}),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["ok"], res["reasons"]


def test_analyze_corrupt_extra_differ_not_detected(tmp_path):
    bad = {"g0.l0": ("kv", ["p1", "p2"], ["XX", "YY"])}
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV),
        _corrupt(0, "r3", "kv", [["g0.l0", "p2"]]),
        _rec("L", 0, "r3", bad),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["corrupt_detected"] is False
    assert not res["ok"]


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


def test_analyze_corrupt_needs_every_rank(tmp_path):
    bad = {"g0.l0": ("kv", ["p1", "p2"], ["d1", "XX"])}
    recs = [
        _register(0),
        _register(1),
        _rec("S", 0, "r1", KV),
        _rec("S", 1, "r1", KV),
        _corrupt(0, "r3", "kv", [["g0.l0", "p2"]]),
        _rec("L", 0, "r3", bad),
        _rec("L", 1, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert res["corrupt_detected"] is True
    assert not res["ok"]


def test_analyze_corrupt_skipped_fails(tmp_path):
    recs = [
        _register(0),
        _rec("S", 0, "r1", KV),
        {
            "ev": "corrupt_skipped",
            "rank": 0,
            "req": "r3",
            "target": "kv",
            "mode": "lsb",
        },
        _rec("L", 0, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert any("skipped" in r for r in res["reasons"])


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


def test_analyze_one_of_several_state_groups_not_compared_fails(tmp_path):
    recs = [
        _register(0, kinds=("full", "mamba", "mamba")),
        _rec("S", 0, "r1", {**KV, **STATE}),
        _rec("L", 0, "r3", {**KV, **STATE}),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert any("group 2" in r for r in res["reasons"])


def test_analyze_rank_with_nothing_compared_fails(tmp_path):
    # rank 1 has a load, but none of its entries had a reference from
    # another request
    recs = [
        *_basic(0),
        _register(1),
        _rec("S", 1, "r3", KV),
        _rec("L", 1, "r3", KV),
    ]
    res = analyze(_write(tmp_path, recs))
    assert not res["ok"]
    assert any("rank 1" in r for r in res["reasons"])
