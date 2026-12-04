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
    output_diffs,
)

CASE = Case(name="c", model="m", store="dram")
BI = dataclasses.replace(CASE, batch_invariant=True)
KV_OK = {"ok": True, "reasons": []}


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


def test_compare_exact():
    d = compare(_out(), _out())
    assert d.exact
    assert d.first_token_diff is None
    assert d.max_lp_diff == 0.0
    assert d.top5_set_equal


def test_compare_token_diff_index():
    d = compare(_out(), _out(tokens=("a", "x", "c")))
    assert not d.exact
    assert d.first_token_diff == 1


def test_compare_logprob_value_differs():
    d = compare(_out(), _out(lps=(-0.1, -0.2, -0.30001)))
    assert not d.exact
    assert d.first_token_diff is None
    assert d.max_lp_diff > 0


def test_compare_top5_keyed_by_token():
    ref = _out(top=[{"a": -0.1, "z": -5.0}, {"b": -0.2, "z": -5.0}, {"c": -0.3}])
    same = _out(top=[{"z": -5.0, "a": -0.1}, {"z": -5.0, "b": -0.2}, {"c": -0.3}])
    assert compare(ref, same).exact
    other = _out(top=[{"a": -0.1, "y": -5.0}, {"b": -0.2, "z": -5.0}, {"c": -0.3}])
    d = compare(ref, other)
    assert not d.top5_set_equal
    assert not d.exact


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


def test_judge_non_bi_ignores_outputs():
    r3 = _out(tokens=("a", "q", "r"))
    v = judge(CASE, [_run(r3=r3)], KV_OK, None, None)
    assert v.status == "PASS"
    assert v.output is None


def test_output_diffs_recorded_without_judging():
    r3 = _out(tokens=("a", "q", "r"))
    diffs = output_diffs([_run(r3=r3)])
    assert diffs[0]["R3_vs_R1"]["first_token_diff"] == 1
    assert diffs[0]["R3_vs_R2"]["exact"] is False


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
    ok, reasons = load_proof(CASE, [_run(hits=_hits(local=16))])
    assert not ok
    assert any("R3" in r and "local" in r for r in reasons)


def test_load_proof_r1_maru_hit_fails():
    hits = _hits()
    hits["R1"] = Hits(0, 256, 256)
    ok, reasons = load_proof(CASE, [_run(hits=hits)])
    assert not ok
    assert any("R1" in r for r in reasons)


def test_load_proof_r2_needs_local_hit():
    hits = _hits()
    hits["R2"] = Hits(0, 0, 0)
    ok, reasons = load_proof(CASE, [_run(hits=hits)])
    assert not ok
    assert any("R2" in r for r in reasons)


def test_judge_transfer_mismatch_fails():
    v = judge(CASE, [_run(hits=_hits(transferred=3584))], KV_OK, None, None)
    assert v.status == "FAIL"
    assert any("transferred" in r for r in v.reasons)


def test_judge_expect_hit():
    case = dataclasses.replace(CASE, expect_hit=3584)
    v = judge(case, [_run()], KV_OK, None, None)
    assert v.status == "FAIL"
    assert any("3584" in r for r in v.reasons)
    case = dataclasses.replace(CASE, expect_hit=3840)
    assert judge(case, [_run()], KV_OK, None, None).status == "PASS"


def test_judge_known_issue():
    case = dataclasses.replace(CASE, known_issue="https://example.invalid/issues/1")
    v = judge(case, [_run()], {"ok": False, "reasons": []}, None, None)
    assert v.status == "KNOWN"


def test_judge_known_issue_resolved_warns():
    case = dataclasses.replace(CASE, known_issue="https://example.invalid/issues/1")
    v = judge(case, [_run()], KV_OK, None, None)
    assert v.status == "PASS"
    assert any("known_issue resolved" in r for r in v.reasons)


def _corrupt_case(expect):
    return dataclasses.replace(BI, expect_corrupt_detected=expect)


def test_judge_corrupt_expectation_match():
    case = _corrupt_case({"kv:zero": ("bytes", "output")})
    r3 = _out(tokens=("a", "x", "y"))
    v = judge(case, [_run(r3=r3)], {"ok": True, "reasons": []}, ("kv", "zero"), None)
    assert v.status == "PASS"
    assert v.corrupt == {
        "target": "kv",
        "mode": "zero",
        "expected": ["bytes", "output"],
        "detected": ["bytes", "output"],
        "output_prompts": [1, 1],
    }


def test_judge_corrupt_expectation_mismatch():
    # output was expected to catch it but did not
    case = _corrupt_case({"kv:lsb": ("bytes", "output")})
    v = judge(case, [_run()], {"ok": True, "reasons": []}, ("kv", "lsb"), None)
    assert v.status == "FAIL"
    assert v.corrupt["detected"] == ["bytes"]


def test_judge_corrupt_bytes_missed_fails():
    case = _corrupt_case({"kv:lsb": ("bytes",)})
    v = judge(case, [_run()], {"ok": False, "reasons": ["missed"]}, ("kv", "lsb"), None)
    assert v.status == "FAIL"
    assert v.corrupt["detected"] == []


def test_judge_corrupt_needs_load_proof():
    case = _corrupt_case({"kv:lsb": ("bytes",)})
    runs = [_run(hits=_hits(maru=0, transferred=0))]
    v = judge(case, runs, {"ok": True, "reasons": []}, ("kv", "lsb"), None)
    assert v.status == "FAIL"


def test_judge_corrupt_missing_expectation_is_setup():
    v = judge(BI, [_run()], KV_OK, ("state", "msb"), None)
    assert v.status == "SETUP"
    assert any("state:msb" in r for r in v.reasons)


def test_judge_setup_error():
    v = judge(BI, None, None, None, "vllm exited before it was ready")
    assert v.status == "SETUP"
    assert v.reasons == ["vllm exited before it was ready"]


def test_judge_corrupt_extra_detection_passes():
    # the expectation lists the checks that must catch the corruption; the
    # output check catching a corruption it may miss is not a failure
    case = _corrupt_case({"kv:lsb": ("bytes",)})
    r3 = _out(lps=(-0.1, -0.2, -0.4))
    runs = [_run(r3=r3), _run(), _run()]
    v = judge(case, runs, {"ok": True, "reasons": []}, ("kv", "lsb"), None)
    assert v.status == "PASS"
    assert v.corrupt["detected"] == ["bytes", "output"]
    assert v.corrupt["output_prompts"] == [1, 3]


def test_judge_missing_rank_fails():
    # a TP=2 case whose witness has rank 0 only
    case = dataclasses.replace(CASE, tp=2)
    v = judge(case, [_run()], {"ok": True, "reasons": [], "ranks": [0]}, None, None)
    assert v.status == "FAIL"
    assert any("rank" in r for r in v.reasons)
