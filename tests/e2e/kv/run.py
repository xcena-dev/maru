# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Run model KV verification cases.

    python -m tests.e2e.kv.run --cases tests/e2e/kv/cases/qwen3.yaml \\
        --case 'qwen3-0.6b/dram/tp1' --gpus 0 --out /tmp/kv-verify

Each case starts its own MaruServer, StorageService(s) and vLLM server,
sends the probe, compares the KV bytes, judges the run and stops every
process. Results go to <out>/<case>/result.json and <out>/summary.md. The
exit status is 0 when every case passes or fails only with a known issue.
See tests/e2e/kv/README.md.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import signal
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from tests.e2e.kv.analyze import analyze
from tests.e2e.kv.cases import (
    CORRUPT_MODES,
    CORRUPT_TARGETS,
    Case,
    CaseError,
    Overrides,
    apply_overrides,
    load_cases,
    select,
)
from tests.e2e.kv.judge import Verdict, judge
from tests.e2e.kv.probe import run_probe
from tests.e2e.kv.report import summary_row, summary_table, write_result
from tests.e2e.kv.stack import Stack, StackError, free_port, plan_stack

REPO_ROOT = Path(__file__).resolve().parents[3]


def _pairs(items: list[str], flag: str) -> dict[str, str]:
    out = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise CaseError(f"{flag} {item!r}: expected KEY=VALUE")
        out[key] = value
    return out


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m tests.e2e.kv.run",
        description="Check that Maru returns exactly the KV it stored, on real models.",
    )
    p.add_argument(
        "--cases", action="extend", nargs="+", required=True, help="case files"
    )
    p.add_argument(
        "--case", action="extend", nargs="+", default=[], help="name patterns"
    )
    p.add_argument("--gpus", help="CUDA_VISIBLE_DEVICES for the GPU node and vLLM")
    p.add_argument("--out", type=Path, help="result directory")
    p.add_argument("--corrupt", choices=CORRUPT_MODES, help="negative control mode")
    p.add_argument("--corrupt-target", choices=CORRUPT_TARGETS, default="kv")
    p.add_argument("--set", action="append", default=[], metavar="FIELD=VALUE")
    p.add_argument("--vllm-arg", action="append", default=[], metavar="ARG")
    p.add_argument("--kv-extra", action="append", default=[], metavar="KEY=VALUE")
    p.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    p.add_argument("--server-arg", action="append", default=[], metavar="ARG")
    p.add_argument("--site", action="append", default=[], metavar="KEY=VALUE")
    p.add_argument("--list", action="store_true", help="print the case names and exit")
    p.add_argument("--python", default=sys.executable, help="Python for Maru processes")
    p.add_argument("--vllm", help="vllm executable (default: next to --python)")
    return p.parse_args(argv)


def prepare(args: argparse.Namespace) -> tuple[list[Case], dict[str, str]]:
    """Selected cases with the command-line overrides applied, and the site."""
    overrides = Overrides(
        set=_pairs(args.set, "--set"),
        vllm_args=list(args.vllm_arg),
        kv_extra=_pairs(args.kv_extra, "--kv-extra"),
        env=_pairs(args.env, "--env"),
        server_args=list(args.server_arg),
        site=_pairs(args.site, "--site"),
    )
    cases, site = load_cases([Path(p) for p in args.cases])
    selected = [apply_overrides(c, overrides) for c in select(cases, args.case)]
    return selected, {**site, **overrides.site}


def _refusal(case: Case, corrupt: tuple[str, str] | None) -> str | None:
    if corrupt is None:
        return None
    key = f"{corrupt[0]}:{corrupt[1]}"
    if case.kv_extra.get("maru_use_layerwise"):
        return (
            f"case {case.name!r}: --corrupt is not supported with layerwise "
            "objects (no single point after the load and before the forward)"
        )
    if key not in case.expect_corrupt_detected:
        return f"case {case.name!r}: expect_corrupt_detected has no {key}"
    return None


def _meta(python: str) -> dict:
    def out(cmd: list[str]) -> str:
        try:
            return subprocess.run(
                cmd, capture_output=True, text=True, check=False, cwd=REPO_ROOT
            ).stdout.strip()
        except OSError:
            return ""

    commit = out(["git", "rev-parse", "HEAD"])
    if out(["git", "status", "--porcelain", "--untracked-files=no"]):
        commit += "-dirty"
    version = out([python, "-c", "import vllm; print(vllm.__version__)"]).splitlines()
    return {
        "maru_commit": commit,
        "vllm_version": version[-1] if version else "",
        "started_utc": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def _run_case(
    case: Case,
    site: dict[str, str],
    args: argparse.Namespace,
    corrupt: tuple[str, str] | None,
    meta: dict,
) -> dict:
    name = re.sub(r"[^A-Za-z0-9_.-]", "__", case.name.replace("/", "__"))
    if corrupt is not None:
        name += f"__corrupt-{corrupt[0]}-{corrupt[1]}"
    run_dir = (args.out / name).resolve()
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)
    vllm_bin = args.vllm or str(Path(args.python).parent / "vllm")
    vllm_port, server_port = free_port(), free_port()
    print(f"=== {case.name} (store {case.store}, tp {case.tp})", flush=True)

    runs = kv = setup_error = None
    probe_error = None
    try:
        plan = plan_stack(
            case, site, args.gpus, run_dir, vllm_port, server_port,
            args.python, vllm_bin, REPO_ROOT, corrupt,
        )  # fmt: skip
    except StackError as e:
        verdict = Verdict("SETUP", reasons=[str(e)])
        print(f"SETUP {case.name}: {e}", flush=True)
        return summary_row(case, verdict, None, None)
    try:
        with Stack(plan, extra_env={}) as stack:
            try:
                runs = run_probe(f"http://127.0.0.1:{vllm_port}", case, case.name)
            except Exception as e:  # a request failed or a process died
                dead = [
                    (launch.name, launch.log)
                    for launch, proc in zip(
                        plan.launches, stack.processes, strict=False
                    )
                    if proc.poll() is not None
                ]
                probe_error = f"probe failed: {e!r}" + "".join(
                    f"; {n} exited (see {log})" for n, log in dead
                )
    except StackError as e:
        setup_error = str(e)

    if runs is not None:
        kv = analyze(run_dir / "kvcheck")
        (run_dir / "analysis.txt").write_text(
            "\n".join(kv["lines"] + [f"FAIL: {r}" for r in kv["reasons"]]) + "\n"
        )
    if probe_error is not None:
        verdict = Verdict("FAIL", reasons=[probe_error])
        if case.known_issue:
            verdict.status = "KNOWN"
    else:
        verdict = judge(case, runs, kv, corrupt, setup_error)
    write_result(run_dir / "result.json", case, verdict, runs, kv, plan, meta)
    print(f"{verdict.status} {case.name}", flush=True)
    for reason in verdict.reasons:
        print(f"    {reason}", flush=True)
    return summary_row(case, verdict, runs, kv)


def _exit_on_sigterm() -> None:
    """Turn SIGTERM into SystemExit, so a stopped run still stops its stack."""

    def handler(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, handler)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        cases, site = prepare(args)
    except CaseError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    if args.list:
        for case in cases:
            print(case.name)
        return 0
    if not args.gpus or args.out is None:
        print("error: --gpus and --out are required to run cases", file=sys.stderr)
        return 2
    corrupt = (args.corrupt_target, args.corrupt) if args.corrupt else None
    refusals = [r for r in (_refusal(c, corrupt) for c in cases) if r]
    if refusals:
        for refusal in refusals:
            print(f"error: {refusal}", file=sys.stderr)
        return 2

    args.out.mkdir(parents=True, exist_ok=True)
    meta = {**_meta(args.python), "gpus": args.gpus, "argv": sys.argv}
    rows = []
    for case in cases:
        rows.append(_run_case(case, site, args, corrupt, meta))
        (args.out / "summary.md").write_text(summary_table(rows))
        (args.out / "summary.json").write_text(json.dumps(rows, indent=1) + "\n")
    print(summary_table(rows))
    return 0 if all(r["status"] in ("PASS", "KNOWN") for r in rows) else 1


if __name__ == "__main__":
    _exit_on_sigterm()
    sys.exit(main())
