# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Result files and summary table of the KV verification harness."""

import dataclasses
import json
from pathlib import Path

from tests.e2e.kv.cases import Case
from tests.e2e.kv.judge import Hits, Output, PromptRun, Verdict
from tests.e2e.kv.report import summary_row, summary_table, write_result
from tests.e2e.kv.stack import Launch, Ready, StackPlan

CASE = Case(name="q/dram/tp1", model="org/q", store="dram", batch_invariant=True)
OUT = Output(tokens=["a"], lps=[-0.1], top=[{"a": -0.1}])
RUN = PromptRun(
    prompt_tokens=3841,
    outputs={"R1": OUT, "R2": OUT, "R3": OUT},
    hits={
        "R1": Hits(0, 0, 0),
        "R2": Hits(3824, 0, 0),
        "R3": Hits(0, 3840, 3840),
    },
)
KV = {
    "ok": True,
    "reasons": [],
    "equal": 1792,
    "equal_other": 0,
    "state_groups": 0,
    "state_equal": 0,
    "lines": ["KV ROUND TRIP: ... -> PASS"],
}
PLAN = StackPlan(
    [
        Launch(
            "vllm",
            ["vllm", "serve", "org/q", "--port", "8100"],
            {"VLLM_BATCH_INVARIANT": "1"},
            Path("/run/vllm.log"),
            Ready("http", "http://127.0.0.1:8100/health", 1.0),
        )
    ],
    {},
    {"kv_connector": "CheckedMaruKVConnector"},
)


def test_result_json_has_commands(tmp_path):
    verdict = Verdict("PASS", True, True, True)
    meta = {"maru_commit": "abc1234", "vllm_version": "0.33.0"}
    path = tmp_path / "result.json"
    write_result(path, CASE, verdict, [RUN], KV, PLAN, meta)
    res = json.loads(path.read_text())
    assert res["verdict"]["status"] == "PASS"
    assert res["case"]["name"] == "q/dram/tp1"
    assert res["launches"][0]["argv"] == ["vllm", "serve", "org/q", "--port", "8100"]
    assert res["launches"][0]["env"] == {"VLLM_BATCH_INVARIANT": "1"}
    assert res["kv_transfer_config"] == {"kv_connector": "CheckedMaruKVConnector"}
    assert res["meta"]["maru_commit"] == "abc1234"
    assert res["prompts"][0]["hits"]["R3"] == {
        "local": 0,
        "maru": 3840,
        "transferred": 3840,
    }
    assert res["prompts"][0]["R3_vs_R1"]["exact"] is True
    assert "lines" not in res["kv"]


def test_result_json_without_runs(tmp_path):
    path = tmp_path / "result.json"
    write_result(path, CASE, Verdict("SETUP", reasons=["boom"]), None, None, PLAN, {})
    res = json.loads(path.read_text())
    assert res["verdict"]["reasons"] == ["boom"]
    assert res["prompts"] == []


def test_summary_table():
    rows = [
        summary_row(CASE, Verdict("PASS", True, True, True), [RUN], KV),
        summary_row(
            dataclasses.replace(CASE, name="g/dram/tp1", batch_invariant=False),
            Verdict("FAIL", True, False, None, reasons=["x"]),
            [RUN],
            {**KV, "ok": False, "state_groups": 3, "state_equal": 24},
        ),
        summary_row(CASE, Verdict("SETUP", reasons=["boom"]), None, None),
    ]
    table = summary_table(rows).splitlines()
    assert table[0].startswith("| Case | Model | TP | Store |")
    assert table[2].startswith("| q/dram/tp1 |")
    assert "exact" in table[2] and "PASS" in table[2] and "3840/3841" in table[2]
    assert "recorded" in table[3] and "state 24" in table[3] and "FAIL" in table[3]
    assert "SETUP" in table[4]


def test_summary_row_corrupt():
    verdict = Verdict(
        "PASS",
        True,
        True,
        False,
        corrupt={
            "target": "kv",
            "mode": "zero",
            "expected": ["bytes"],
            "detected": ["bytes"],
        },
    )
    row = summary_row(CASE, verdict, [RUN], KV)
    assert row["corrupt"] == "kv:zero detected bytes (expected bytes)"
