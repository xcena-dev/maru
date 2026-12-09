# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Compare the KV and state bytes Maru loaded (L) with what the model computed (S).

Reads ``rank*/witness.jsonl`` written by ``tests.e2e.kv.kvcheck``. An entry
is identified by (rank, layer, hash of the prompt tokens up to the block's
end), so S of one request and L of another line up without sharing block
ids. The reference for an entry is the first S of that identity from
another request.

Ranks that hold the same KV (an MLA latent every rank holds in full) share
one object that only the lowest rank stores; a block loaded on another rank
is then compared with what the storing rank computed ("equal_other"). A
Mamba-type state is every rank's own part, so it is compared on its own rank
only.

Every entry a recorded load filled must have been compared: each block of
the tokens [lo, hi) it loaded (for a sliding window, only the blocks of the
window before hi, the ones vLLM keeps) and a Mamba-type state at hi.
``tests.e2e.kv.judge`` ties these loads to R3's hits.

A negative-control run records the entries it corrupted after the load; it
passes when the comparison reports exactly those entries.

Usage: python -m tests.e2e.kv.analyze DIR
"""

from __future__ import annotations

import collections
import glob
import json
import os
import sys
from pathlib import Path


def _spans(idx) -> str:
    """[3, 4, 5, 9] -> '3-5,9'."""
    out: list[str] = []
    start = prev = None
    for i in sorted(idx):
        if start is None:
            start = prev = i
        elif i == prev + 1:
            prev = i
        else:
            out.append(f"{start}-{prev}" if prev != start else f"{start}")
            start = prev = i
    if start is not None:
        out.append(f"{start}-{prev}" if prev != start else f"{start}")
    return ",".join(out) or "-"


def _filled(group: dict, lo: int, hi: int) -> set[int] | None:
    """Positions of the entries a load of tokens [lo, hi) fills in a group.

    Every block of those tokens; for a sliding window (or an MLA group of
    sliding-window layers) only the blocks of the window's other
    ``sliding_window - 1`` tokens before ``hi``, the ones vLLM keeps; for a
    Mamba-type group the state at ``hi``. None for a sliding-window group
    whose window the witness did not record.
    """
    bs = group["block_size"]
    if group["kind"] == "mamba":
        return {hi // bs - 1} if hi >= bs else set()
    window = group.get("sliding_window")
    if window is None:
        if group["kind"] == "sliding_window":
            return None
        return set(range(lo // bs, hi // bs))
    return set(range(max(lo, hi - window + 1) // bs, hi // bs))


def _records(witness_dir: Path) -> list[dict]:
    recs: list[dict] = []
    for path in sorted(glob.glob(os.path.join(witness_dir, "rank*", "witness.jsonl"))):
        with open(path) as f:
            recs += [json.loads(line) for line in f if line.strip()]
    recs.sort(key=lambda r: (r.get("t", 0), r.get("seq", 0)))
    return recs


def analyze(witness_dir: Path) -> dict:
    """Analyze one run's witness directory; see the module docstring."""
    recs = _records(Path(witness_dir))
    lines: list[str] = []
    reasons: list[str] = []
    ranks = sorted({r["rank"] for r in recs if r["ev"] == "register"})
    groups: list[dict] = []
    layers = 0
    chunk_tokens = None
    for r in recs:
        if r["ev"] == "register" and r["rank"] == ranks[0]:
            groups = [{"group": g["group"], "kind": g["kind"]} for g in r["groups"]]
            layers = sum(len(g["layers"]) for g in r["groups"])
            chunk_tokens = r.get("chunk_tokens")
            kinds = ",".join(f"{g['group']}:{g['kind']}" for g in groups)
            lines.append(
                f"registered: ranks={ranks} groups={kinds} layers={layers} "
                f"chunk_tokens={r.get('chunk_tokens')}"
            )
            break
    state_groups = sum(1 for g in groups if g["kind"] == "mamba")
    # (rank, group) -> kind, from every rank's register
    kinds = {
        (r["rank"], g["group"]): g["kind"]
        for r in recs
        if r["ev"] == "register"
        for g in r["groups"]
    }
    compared: collections.Counter = collections.Counter()  # (rank, group) -> L
    # (rank, req, layer) -> positions compared in that request's loads
    covered: dict[tuple, set[int]] = {}
    loads: list[dict] = []

    errors = [r for r in recs if r["ev"] == "error"]
    for e in errors:
        lines.append(f"WITNESS ERROR {e}")
    corrupts = [r for r in recs if r["ev"] == "corrupt"]
    skipped = [r for r in recs if r["ev"] == "corrupt_skipped"]
    targets = {
        (c["rank"], layer, prefix) for c in corrupts for layer, prefix in c["targets"]
    }
    for c in corrupts:
        lines.append(
            f"rank {c['rank']} NEGATIVE CONTROL: {c['target']} {c['mode']} on "
            f"{len(c['targets'])} entries after the load of {c['req']}"
        )

    ref: dict[tuple, tuple[str, str]] = {}  # (rank, layer, prefix) -> (req, digest)
    ref_any: dict[tuple, dict[int, str]] = {}  # (layer, prefix) -> {rank: digest}
    total: collections.Counter = collections.Counter()
    differing: set[tuple] = set()
    zero_keys: set[tuple] = set()
    seen_load: set[int] = set()
    names: dict[str, str] = {}

    for r in recs:
        if r["ev"] not in ("S", "L"):
            continue
        c: collections.Counter = collections.Counter()
        differ_blocks: set[int] = set()
        nbytes = 0
        for layer, w in r["layers"].items():
            state = w.get("kind") == "state"
            per_block = w["bytes"]  # bytes of one entry
            for i, block in enumerate(w["blocks"]):
                key = (r["rank"], layer, w["prefix"][i])
                digest = w["digest"][i]
                if r["ev"] == "S" and key not in ref:
                    ref[key] = (r["req"], digest)
                    if not state:
                        ref_any.setdefault(key[1:], {})[r["rank"]] = digest
                    c["first"] += 1
                    continue
                others = {
                    k: v for k, v in ref_any.get(key[1:], {}).items() if k != r["rank"]
                }
                mla = kinds.get((r["rank"], w.get("group"))) == "mla"
                if key not in ref or ref[key][0] == r["req"]:
                    if r["ev"] == "L" and mla and key not in ref and others:
                        # An MLA latent is the same on every rank and only
                        # the lowest rank stores it: a rank that computed
                        # nothing for the block is judged against the others.
                        verdict = (
                            "equal_other" if digest in others.values() else "differ"
                        )
                    else:
                        c["noref" if key not in ref else "own"] += 1
                        continue
                elif digest == ref[key][1]:
                    verdict = "equal"
                else:
                    # never another rank's bytes: a rank must get its own KV
                    verdict = "differ"
                if r["ev"] == "L":
                    compared[(r["rank"], w.get("group"))] += 1
                    covered.setdefault((r["rank"], r["req"], layer), set()).add(block)
                nbytes += per_block
                if not state and w["nonzero"][i] == 0:
                    c["zero"] += 1
                    if r["ev"] == "L":
                        zero_keys.add(key)
                if state:
                    c["state_" + ("equal" if verdict == "equal" else "differ")] += 1
                else:
                    c[verdict] += 1
                if verdict == "differ":
                    differ_blocks.add(block)
                    if r["ev"] == "L":
                        differing.add(key)
        req = names.setdefault(r["req"], f"req{len(names) + 1}")
        tag = "loaded by Maru" if r["ev"] == "L" else "after forward"
        lines.append(
            f"rank {r['rank']} {req} {r['ev']} ({tag}) layers={len(r['layers'])}: "
            + " ".join(f"{k}={v}" for k, v in sorted(c.items()))
            + f" compared_MiB={nbytes / 2**20:.1f}"
            + (f" differ_blocks={_spans(differ_blocks)}" if differ_blocks else "")
        )
        if r["ev"] == "L":
            seen_load.add(r["rank"])
            loads.append(
                {"rank": r["rank"], "req": r["req"], "lo": r["lo"], "hi": r["hi"]}
            )
            for k in (
                "equal",
                "equal_other",
                "differ",
                "noref",
                "state_equal",
                "state_differ",
            ):
                total[k] += c[k]
            total["bytes"] += nbytes

    ranks_identical = None
    if len(ranks) > 1:
        multi = [v for v in ref_any.values() if len(v) > 1]
        same = sum(1 for v in multi if len(set(v.values())) == 1)
        ranks_identical = [same, len(multi)]
        lines.append(
            f"COMPUTED KV ACROSS RANKS: {same} of {len(multi)} block-layers "
            "identical on every rank that computed them"
        )

    zero = len(zero_keys - targets)
    if not ranks:
        reasons.append("no witness: no rank registered")
    if seen_load != set(ranks):
        reasons.append(
            f"ranks with a load {sorted(seen_load)} of {ranks}: some rank loaded nothing"
        )
    for rank, group in sorted(
        kinds, key=lambda k: (k[0], -1 if k[1] is None else k[1])
    ):
        if not compared[(rank, group)]:
            reasons.append(
                f"rank {rank} group {group} ({kinds[(rank, group)]}): nothing "
                "loaded was compared with a computed reference"
            )
    # The counts above cover what the witness recorded; every entry each
    # recorded load filled must be among them, on every registered layer.
    groups_of = {r["rank"]: r["groups"] for r in recs if r["ev"] == "register"}
    partial: list[str] = []
    unsized: set[tuple] = set()
    for r in recs:
        if r["ev"] != "L":
            continue
        for g in groups_of.get(r["rank"], []):
            want = _filled(g, r["lo"], r["hi"])
            if want is None:
                unsized.add((r["rank"], g["group"]))
                continue
            for layer in g["layers"]:
                got = covered.get((r["rank"], r["req"], layer["name"]), set())
                if not want <= got:
                    partial.append(
                        f"rank {r['rank']} {names[r['req']]} {layer['name']}, "
                        f"{len(want & got)} of {len(want)} entries"
                    )
    for rank, group in sorted(unsized):
        reasons.append(
            f"rank {rank} group {group}: a sliding window whose size the witness "
            "did not record"
        )
    if partial:
        reasons.append(
            f"loaded layers not compared in full: {len(partial)}, first {partial[0]}"
        )
    if total["equal"] + total["equal_other"] == 0:
        reasons.append("no loaded KV block had a computed reference to compare with")
    if total["noref"]:
        reasons.append(f"{total['noref']} loaded entries had no computed reference")
    if zero:
        reasons.append(f"{zero} loaded KV blocks are all zero")
    if errors:
        reasons.append(f"{len(errors)} witness errors")
    if state_groups:
        if total["state_equal"] + total["state_differ"] == 0:
            reasons.append("the model has Mamba-type state but no state was compared")
        elif total["state_equal"] == 0:
            reasons.append("no loaded state matched a computed state")

    corrupt_detected = None
    if corrupts or skipped:
        corrupt_detected = bool(targets) and differing == targets
        if skipped:
            reasons.append(f"corruption skipped on {len(skipped)} loads")
        if {c["rank"] for c in corrupts} != set(ranks):
            reasons.append("not every rank corrupted its load")
        if not corrupt_detected:
            reasons.append(
                f"the comparison reports {len(differing)} differing entries, "
                f"{len(differing & targets)} of the {len(targets)} corrupted ones"
            )
        lines.append(
            f"NEGATIVE CONTROL: corrupted {len(targets)} entries; differing "
            f"{len(differing)}, of them corrupted {len(differing & targets)} -> "
            f"{'DETECTED' if corrupt_detected else 'NOT AS EXPECTED'}"
        )
    else:
        if total["differ"]:
            reasons.append(
                f"{total['differ']} loaded KV blocks differ from the computed"
            )
        if total["state_differ"]:
            reasons.append(
                f"{total['state_differ']} loaded states differ from the computed"
            )

    ok = not reasons
    lines.append(
        f"KV ROUND TRIP: ranks with a load {sorted(seen_load)} of {ranks}; "
        f"equal={total['equal']} equal_other={total['equal_other']} "
        f"differ={total['differ']} noref={total['noref']} zero={zero} "
        f"state_equal={total['state_equal']} state_differ={total['state_differ']} "
        f"({total['bytes'] / 2**20:.1f} MiB compared) -> {'PASS' if ok else 'FAIL'}"
    )
    return {
        "ok": ok,
        "reasons": reasons,
        "ranks": ranks,
        "ranks_with_load": sorted(seen_load),
        "groups": groups,
        "layers": layers,
        "chunk_tokens": chunk_tokens,
        "loads": loads,
        "equal": total["equal"],
        "equal_other": total["equal_other"],
        "differ": total["differ"],
        "noref": total["noref"],
        "zero": zero,
        "bytes_compared": total["bytes"],
        "state_groups": state_groups,
        "state_equal": total["state_equal"],
        "state_differ": total["state_differ"],
        "ranks_identical": ranks_identical,
        "errors": errors,
        "corrupt": corrupts,
        "corrupt_detected": corrupt_detected,
        "lines": lines,
    }


def main() -> int:
    res = analyze(Path(sys.argv[1]))
    print("\n".join(res["lines"]))
    for reason in res["reasons"]:
        print(f"FAIL: {reason}")
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
