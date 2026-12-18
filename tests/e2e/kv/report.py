# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Result file of one case and the summary table of a run."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

from tests.e2e.kv.cases import Case
from tests.e2e.kv.judge import PromptRun, Verdict, output_diffs
from tests.e2e.kv.stack import StackPlan

_COLUMNS = (
    ("case", "Case"),
    ("model", "Model"),
    ("tp", "TP"),
    ("pp", "PP"),
    ("store", "Store"),
    ("batch_invariant", "Batch invariant"),
    ("load_proof", "Load proof"),
    ("kv_bytes", "KV bytes"),
    ("output", "Output"),
    ("corrupt", "Corrupt"),
    ("status", "Status"),
    ("hit", "R3 Maru hit / prompt"),
)


def _case_dict(case: Case) -> dict:
    return json.loads(json.dumps(dataclasses.asdict(case)))


def write_result(
    path: Path,
    case: Case,
    verdict: Verdict,
    runs: list[PromptRun] | None,
    kv: dict | None,
    plan: StackPlan,
    meta: dict,
) -> None:
    """Write everything needed to read and rerun one case run."""
    prompts = []
    if runs:
        for run, diffs in zip(runs, output_diffs(runs), strict=True):
            prompts.append(
                {
                    "prompt_tokens": run.prompt_tokens,
                    "hits": {k: dataclasses.asdict(h) for k, h in run.hits.items()},
                    **diffs,
                    "tokens": {k: o.tokens for k, o in run.outputs.items()},
                }
            )
    result = {
        "case": _case_dict(case),
        "verdict": dataclasses.asdict(verdict),
        "prompts": prompts,
        "kv": {k: v for k, v in (kv or {}).items() if k != "lines"},
        "launches": [
            {"name": x.name, "argv": x.argv, "env": x.env, "log": str(x.log)}
            for x in plan.launches
        ],
        "kv_transfer_config": plan.kv_transfer_config,
        "meta": meta,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=1) + "\n")


def _mark(value: bool | None) -> str:
    return "-" if value is None else ("ok" if value else "FAIL")


def summary_row(
    case: Case, verdict: Verdict, runs: list[PromptRun] | None, kv: dict | None
) -> dict:
    kv_cell = "-"
    if kv:
        kv_cell = (
            f"{_mark(kv.get('ok'))} {kv.get('equal', 0)}+{kv.get('equal_other', 0)}"
        )
        if kv.get("state_groups"):
            kv_cell += f", state {kv.get('state_equal', 0)}"
    if verdict.output is None:
        output = "recorded" if runs else "-"
    else:
        output = "exact" if verdict.output else "differs"
    corrupt = ""
    if verdict.corrupt:
        c = verdict.corrupt
        corrupt = (
            f"{c['target']}:{c['mode']} detected {'+'.join(c['detected']) or 'nothing'} "
            f"(expected {'+'.join(c['expected']) or 'nothing'})"
        )
        if "output_prompts" in c:
            corrupt += (
                f", output changed in {c['output_prompts'][0]}/{c['output_prompts'][1]}"
            )
    hit = "-"
    if runs:
        hits = sorted({r.hits["R3"].maru for r in runs})
        hit = "/".join(str(h) for h in hits) + f"/{runs[0].prompt_tokens}"
        if len(hits) > 1:
            hit = f"{hits[0]}..{hits[-1]}/{runs[0].prompt_tokens}"
    return {
        "case": case.name,
        "model": case.model,
        "tp": case.tp,
        "pp": case.pp,
        "store": case.store,
        "batch_invariant": "yes" if case.batch_invariant else "no",
        "load_proof": _mark(verdict.load_proof),
        "kv_bytes": kv_cell,
        "output": output,
        "corrupt": corrupt,
        "status": verdict.status,
        "hit": hit,
        "reasons": verdict.reasons,
    }


def summary_table(rows: list[dict]) -> str:
    """A markdown table, one row per case run."""
    lines = [
        "| " + " | ".join(title for _, title in _COLUMNS) + " |",
        "|" + "---|" * len(_COLUMNS),
    ]
    for row in rows:
        lines.append("| " + " | ".join(str(row[key]) for key, _ in _COLUMNS) + " |")
    return "\n".join(lines) + "\n"
