# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""The case files shipped with the KV verification harness."""

import re
from pathlib import Path

from tests.e2e.kv.cases import load_cases

CASE_DIR = Path(__file__).resolve().parents[1] / "e2e" / "kv" / "cases"
FILES = sorted(CASE_DIR.glob("*.yaml"))
BATCH_INVARIANT = {
    "llama-3.1-8b",
    "qwen3-0.6b",
    "qwen3-30b-a3b",
    "gpt-oss-20b",
}


def test_shipped_cases_load():
    cases, site = load_cases(FILES)
    assert site == {}
    # eight models x five stores x TP 1 and 2, DeepSeek-V4.1-Flash on five
    # stores at TP 4, and its six one-setting variants
    assert len(cases) == 8 * 5 * 2 + 5 + 6
    models = {name.split("/")[0] for name in cases}
    assert len(models) == 9
    assert {
        name.split("/")[0] for name, c in cases.items() if c.batch_invariant
    } == BATCH_INVARIANT


def test_shipped_negative_controls():
    cases, _ = load_cases(FILES)
    with_expectation = sorted(n for n, c in cases.items() if c.expect_corrupt_detected)
    assert with_expectation == [
        "deepseek-v4.1-flash/dram/tp4",
        "qwen3-0.6b/dram/tp1",
        "qwen3.5-0.8b/dram/tp1",
    ]
    assert any(
        k.startswith("state:")
        for k in cases["qwen3.5-0.8b/dram/tp1"].expect_corrupt_detected
    )


def test_shipped_cases_name_no_machine():
    ip = re.compile(r"\b\d{1,3}(\.\d{1,3}){3}\b")
    for path in FILES:
        text = path.read_text()
        assert not ip.search(text), path
        for word in ("/data/", "/shared/", "/home/", "/dev/dax", "NCCL_"):
            assert word not in text, (path, word)
