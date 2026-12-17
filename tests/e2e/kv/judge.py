# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Judge a KV verification run.

Every case needs the load proof (R3 really loaded from Maru) and an exact KV
byte comparison. A case run under vLLM's batch invariant mode must also
generate exactly the same tokens and logprobs in R3 as in R1 and R2. Other
cases record their outputs without judging them: without batch invariance a
full prefill and a cache hit may round differently even when Maru returns
every byte it stored.
"""

from __future__ import annotations

import collections
from dataclasses import asdict, dataclass, field
from typing import Literal

from tests.e2e.kv.cases import Case


@dataclass(frozen=True)
class Output:
    tokens: list[str]
    lps: list[float]
    top: list[dict[str, float]]


@dataclass(frozen=True)
class Hits:
    """Counter deltas of one request."""

    local: int  # vLLM prefix cache hit tokens
    maru: int  # external (Maru) prefix cache hit tokens
    transferred: int  # prompt tokens vLLM took from the KV transfer


@dataclass(frozen=True)
class PromptRun:
    prompt_tokens: int
    outputs: dict[str, Output]  # "R1", "R2", "R3"
    hits: dict[str, Hits]


@dataclass(frozen=True)
class Diff:
    exact: bool
    first_token_diff: int | None
    max_lp_diff: float
    top5_set_equal: bool


@dataclass
class Verdict:
    status: Literal["PASS", "FAIL", "SETUP"]
    load_proof: bool | None = None
    kv_bytes: bool | None = None
    output: bool | None = None
    corrupt: dict | None = None
    reasons: list[str] = field(default_factory=list)


def compare(ref: Output, got: Output) -> Diff:
    """Compare two greedy outputs up to the first differing token."""
    n = min(len(ref.tokens), len(got.tokens))
    first = next((i for i in range(n) if ref.tokens[i] != got.tokens[i]), None)
    if first is None and len(ref.tokens) != len(got.tokens):
        first = n
    end = n if first is None else first
    lp_diff = max(
        (abs(a - b) for a, b in zip(ref.lps[:end], got.lps[:end], strict=True)),
        default=0.0,
    )
    sets_equal = True
    for a, b in zip(ref.top[:end], got.top[:end], strict=True):
        if set(a) != set(b):
            sets_equal = False
            continue
        for token, value in a.items():
            lp_diff = max(lp_diff, abs(value - b[token]))
    exact = first is None and lp_diff == 0.0 and sets_equal
    return Diff(exact, first, lp_diff, sets_equal)


def load_proof(
    case: Case, runs: list[PromptRun], chunk_tokens: int | None
) -> tuple[bool, list[str]]:
    """R3 must load from Maru alone, and only R3 may load from Maru.

    R3 must also take every whole chunk before the prompt's last token: a load
    of the first chunk alone would still pass the byte and output checks.
    """
    reasons: list[str] = []
    for i, run in enumerate(runs):
        r1, r2, r3 = run.hits["R1"], run.hits["R2"], run.hits["R3"]
        p = f"prompt {i}"
        if r1.maru != 0:
            reasons.append(f"{p}: R1 hit {r1.maru} tokens in Maru, expected 0")
        if r2.local <= 0:
            reasons.append(f"{p}: R2 hit nothing in vLLM's prefix cache")
        if r2.maru != 0:
            reasons.append(f"{p}: R2 hit {r2.maru} tokens in Maru, expected 0")
        if r3.local != 0:
            reasons.append(
                f"{p}: R3 hit {r3.local} tokens in vLLM's local prefix cache, "
                "expected 0 after the reset"
            )
        if r3.maru <= 0:
            reasons.append(f"{p}: R3 hit nothing in Maru")
        if chunk_tokens:
            whole = (run.prompt_tokens - 1) // chunk_tokens * chunk_tokens
            if r3.maru != whole:
                reasons.append(
                    f"{p}: R3 hit {r3.maru} tokens in Maru, expected {whole}: every "
                    f"whole {chunk_tokens}-token chunk before the prompt's last token"
                )
        if r3.transferred != r3.maru:
            reasons.append(
                f"{p}: R3 transferred {r3.transferred} tokens but hit {r3.maru} in Maru"
            )
    if not runs:
        reasons.append("no prompt ran")
    return not reasons, reasons


def witnessed_loads(case: Case, runs: list[PromptRun], kv: dict) -> list[str]:
    """Every rank's witness must have recorded loads of exactly R3's Maru hits.

    The analysis compares every entry of the loads the witness recorded; this
    ties those loads to the hits vLLM counted, so a load the witness recorded
    in part, or not at all, fails.
    """
    hits = sorted(run.hits["R3"].maru for run in runs)
    reasons: list[str] = []
    first: collections.Counter | None = None
    for rank in range(case.workers):
        tokens: collections.Counter = collections.Counter()
        for load in kv.get("loads") or []:
            if load["rank"] == rank:
                tokens[load["req"]] += load["hi"] - load["lo"]
        if sorted(tokens.values()) != hits:
            reasons.append(
                f"rank {rank}: the witness recorded loads of "
                f"{sorted(tokens.values())} tokens, R3 hit {hits} tokens in Maru"
            )
        if first is None:
            first = tokens
        elif tokens != first:
            # Every rank, of every stage, loads its part of the same requests
            reasons.append(
                f"rank {rank}: the witness recorded loads of requests "
                f"{dict(tokens)}, rank 0 of {dict(first)}"
            )
    return reasons


def output_diffs(runs: list[PromptRun]) -> list[dict]:
    """R3 against R1 and R2 for every prompt, for the record."""
    return [
        {
            "R3_vs_R1": asdict(compare(run.outputs["R1"], run.outputs["R3"])),
            "R3_vs_R2": asdict(compare(run.outputs["R2"], run.outputs["R3"])),
        }
        for run in runs
    ]


def output_check(case: Case, runs: list[PromptRun]) -> tuple[bool | None, list[str]]:
    """Exact R3 == R1 == R2 under batch invariance; None otherwise."""
    if not case.batch_invariant:
        return None, []
    reasons: list[str] = []
    for i, run in enumerate(runs):
        for ref in ("R1", "R2"):
            d = compare(run.outputs[ref], run.outputs["R3"])
            if d.exact:
                continue
            where = (
                f"token {d.first_token_diff}"
                if d.first_token_diff is not None
                else "logprobs only"
            )
            reasons.append(
                f"prompt {i}: R3 differs from {ref} at {where} "
                f"(max logprob diff {d.max_lp_diff:g}, top-5 sets equal "
                f"{d.top5_set_equal})"
            )
    return not reasons, reasons


def judge(
    case: Case,
    runs: list[PromptRun] | None,
    kv: dict | None,
    corrupt: tuple[str, str] | None,
    setup_error: str | None,
) -> Verdict:
    """Judge one case run (or one negative-control run with ``corrupt``)."""
    if setup_error is not None:
        return Verdict("SETUP", reasons=[setup_error])
    if runs is None or kv is None:
        missing = "probe results" if runs is None else "witness analysis"
        return Verdict("SETUP", reasons=[f"no {missing}"])

    proof, proof_reasons = load_proof(case, runs, kv.get("chunk_tokens"))
    output, output_reasons = output_check(case, runs)
    kv_reasons = (
        [] if kv.get("ok") else list(kv.get("reasons") or ["KV byte comparison failed"])
    )
    if "ranks" in kv and kv["ranks"] != list(range(case.workers)):
        # every rank of the case must have witnessed its KV
        kv_reasons.append(
            f"witness ranks {kv['ranks']}, expected 0..{case.workers - 1}"
        )
    kv_reasons += witnessed_loads(case, runs, kv)
    kv_ok = not kv_reasons
    reasons = proof_reasons + output_reasons + kv_reasons

    if corrupt is not None:
        target, mode = corrupt
        key = f"{target}:{mode}"
        if key not in case.expect_corrupt_detected:
            return Verdict(
                "SETUP",
                proof,
                kv_ok,
                output,
                reasons=[f"no expectation for {key} in expect_corrupt_detected"],
            )
        expected = sorted(case.expect_corrupt_detected[key])
        # Without the corruption the bytes compare equal and the analysis is
        # ok, so the run counts only when every rank recorded corrupting
        # what was asked.
        made = sorted(
            {
                c["rank"]
                for c in kv.get("corrupt") or []
                if (c.get("target"), c.get("mode")) == (target, mode)
            }
        )
        corrupted = made == list(range(case.workers))
        # In a corrupt run the analysis is ok only when it reports exactly
        # the corrupted blocks on every rank.
        found = set()
        if kv_ok and corrupted and kv.get("corrupt_detected") is True:
            found.add("bytes")
        if output is False:
            found.add("output")
        detected = sorted(found)
        info = {
            "target": target,
            "mode": mode,
            "expected": expected,
            "detected": detected,
        }
        if output is not None:
            changed = sum(
                1
                for run in runs
                if not all(
                    compare(run.outputs[ref], run.outputs["R3"]).exact
                    for ref in ("R1", "R2")
                )
            )
            info["output_prompts"] = [changed, len(runs)]
        # The expectation names the checks that must catch the corruption;
        # catching it with more checks is not a failure.
        missed = sorted(set(expected) - set(detected))
        ok = proof and corrupted and not missed
        reasons = list(proof_reasons)
        if not corrupted:
            reasons.append(
                f"{key}: ranks {made} recorded the corruption, "
                f"expected 0..{case.workers - 1}"
            )
        if missed:
            reasons.append(f"{key}: detected {detected}, expected {expected}")
            if not kv_ok:
                reasons += kv_reasons
        return Verdict("PASS" if ok else "FAIL", proof, kv_ok, output, info, reasons)

    passed = proof and kv_ok and output is not False
    return Verdict("PASS" if passed else "FAIL", proof, kv_ok, output, None, reasons)
