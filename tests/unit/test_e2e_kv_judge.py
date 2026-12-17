# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Judging of KV verification runs: load proof, KV bytes, exact output."""

import dataclasses

from tests.e2e.kv.cases import Case
from tests.e2e.kv.judge import (
    Hits,
    Output,
    PromptRun,
    compare,
    judge,
    load_proof,
)

CASE = Case(name="c", model="m", store="dram")
BI = dataclasses.replace(CASE, batch_invariant=True)
KV_OK = {
    "ok": True,
    "reasons": [],
    "chunk_tokens": 256,
    "loads": [{"rank": 0, "req": "r3", "lo": 0, "hi": 3840}],
}


def _out(tokens=("a", "b", "c"), lps=(-0.1, -0.2, -0.3), top=None) -> Output:
    if top is None:
        top = [{t: lp, "z": -5.0} for t, lp in zip(tokens, lps, strict=True)]
    return Output(tokens=list(tokens), lps=list(lps), top=list(top))


def _run(r1=None, r2=None, r3=None, hits=None) -> PromptRun:
    base = _out()
    if hits is None:
        hits = {
            "R1": Hits(local=0, maru=0, transferred=0),
            "R2": Hits(local=3824, maru=0, transferred=0),
            "R3": Hits(local=0, maru=3840, transferred=3840),
        }
    return PromptRun(
        prompt_tokens=3841,
        outputs={"R1": r1 or base, "R2": r2 or base, "R3": r3 or base},
        hits=hits,
    )


def _hits(**r3) -> dict:
    h = {
        "R1": Hits(0, 0, 0),
        "R2": Hits(3824, 0, 0),
        "R3": Hits(0, 3840, 3840),
    }
    h["R3"] = dataclasses.replace(h["R3"], **r3)
    return h


def test_compare_logprob_value_differs():
    d = compare(_out(), _out(lps=(-0.1, -0.2, -0.30001)))
    assert not d.exact
    assert d.first_token_diff is None
    assert d.max_lp_diff > 0


def test_judge_bi_pass():
    v = judge(BI, [_run()], KV_OK, None, None)
    assert v.status == "PASS"
    assert v.load_proof and v.kv_bytes and v.output is True


def test_judge_bi_output_mismatch_fails():
    r3 = _out(lps=(-0.1, -0.2, -0.3000001))
    v = judge(BI, [_run(r3=r3)], KV_OK, None, None)
    assert v.status == "FAIL"
    assert v.output is False
    assert any("R1" in r for r in v.reasons)


def test_judge_bytes_fail_fails():
    v = judge(BI, [_run()], {"ok": False, "reasons": ["differ=1"]}, None, None)
    assert v.status == "FAIL"
    assert v.kv_bytes is False
    assert "differ=1" in v.reasons


def test_judge_miss_with_equal_outputs_fails():
    v = judge(BI, [_run(hits=_hits(maru=0, transferred=0))], KV_OK, None, None)
    assert v.status == "FAIL"
    assert v.load_proof is False
    assert any("R3" in r for r in v.reasons)


def test_load_proof_r3_local_hit_fails():
    ok, reasons = load_proof(CASE, [_run(hits=_hits(local=16))], KV_OK["chunk_tokens"])
    assert not ok
    assert any("R3" in r and "local" in r for r in reasons)


def test_judge_partial_load_fails():
    # A load of the first chunk alone still has equal bytes and outputs;
    # R3 must take every whole chunk before the prompt's last token.
    partial = _run(hits=_hits(maru=256, transferred=256))
    v = judge(CASE, [partial], KV_OK, None, None)
    assert v.status == "FAIL"
    assert any("expected 3840" in r for r in v.reasons)
    assert judge(CASE, [_run()], KV_OK, None, None).status == "PASS"


def test_judge_witnessed_load_short_of_the_hit_fails():
    # R3 hit 3,840 tokens in Maru, but the witness recorded a load of the
    # first chunk: the blocks it left out were never compared.
    short = {**KV_OK, "loads": [{"rank": 0, "req": "r3", "lo": 0, "hi": 256}]}
    v = judge(CASE, [_run()], short, None, None)
    assert v.status == "FAIL"
    assert v.kv_bytes is False


def _corrupt_case(expect):
    return dataclasses.replace(BI, expect_corrupt_detected=expect)


def test_judge_corrupt_bytes_missed_fails():
    case = _corrupt_case({"kv:lsb": ("bytes",)})
    v = judge(case, [_run()], {"ok": False, "reasons": ["missed"]}, ("kv", "lsb"), None)
    assert v.status == "FAIL"
    assert v.corrupt["detected"] == []


def test_judge_corruption_not_made_fails():
    # A run whose corruption never happened compares equal; that must not
    # count as the comparison catching it, nor may another target's.
    case = _corrupt_case({"kv:lsb": ("bytes",), "state:lsb": ("bytes",)})
    made = {"rank": 0, "target": "kv", "mode": "lsb"}
    caught = {**KV_OK, "corrupt": [made], "corrupt_detected": True}
    assert judge(case, [_run()], caught, ("kv", "lsb"), None).status == "PASS"
    clean = {**KV_OK, "corrupt": [], "corrupt_detected": None}
    v = judge(case, [_run()], clean, ("kv", "lsb"), None)
    assert v.status == "FAIL"
    assert v.corrupt["detected"] == []
    assert judge(case, [_run()], caught, ("state", "lsb"), None).status == "FAIL"


def test_judge_missing_rank_fails():
    # a TP=2 case whose witness has rank 0 only
    case = dataclasses.replace(CASE, tp=2)
    v = judge(case, [_run()], {"ok": True, "reasons": [], "ranks": [0]}, None, None)
    assert v.status == "FAIL"
    assert any("rank" in r for r in v.reasons)


def test_judge_expects_every_stage_s_ranks():
    # a TP=2, PP=2 engine runs four workers, ranks 0..3 stage by stage
    case = dataclasses.replace(CASE, tp=2, pp=2)
    loads = [{"rank": r, "req": "r3", "lo": 0, "hi": 3840} for r in range(4)]
    full = {**KV_OK, "ranks": [0, 1, 2, 3], "loads": loads}
    assert judge(case, [_run()], full, None, None).status == "PASS"
    stage0 = {**full, "ranks": [0, 1], "loads": loads[:2]}
    v = judge(case, [_run()], stage0, None, None)
    assert v.status == "FAIL"
    assert any("expected 0..3" in r for r in v.reasons)


def test_judge_wants_every_rank_to_load_the_same_requests():
    # equal-length prompts: stage 1 loading another request still sums alike
    case = dataclasses.replace(CASE, tp=1, pp=2)
    loads = [
        {"rank": 0, "req": "a", "lo": 0, "hi": 3840},
        {"rank": 1, "req": "b", "lo": 0, "hi": 3840},
    ]
    kv = {**KV_OK, "ranks": [0, 1], "loads": loads}
    v = judge(case, [_run()], kv, None, None)
    assert v.status == "FAIL"
    assert any("rank 0 of" in r for r in v.reasons)
