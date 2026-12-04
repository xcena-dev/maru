# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Probe and command line of the KV verification harness."""

import dataclasses
from pathlib import Path

import pytest

from tests.e2e.kv import run
from tests.e2e.kv.cases import Case
from tests.e2e.kv.probe import parse_metrics, prompt_length

METRICS = """\
# HELP vllm:prefix_cache_hits_total Prefix cache hits, in terms of number of cached tokens.
# TYPE vllm:prefix_cache_hits_total counter
vllm:prefix_cache_hits_total{engine="0",model_name="m"} 3824.0
vllm:prefix_cache_hits_total{engine="1",model_name="m"} 16.0
vllm:external_prefix_cache_hits_total{engine="0",model_name="m"} 3840.0
vllm:prompt_tokens_by_source_total{engine="0",model_name="m",source="local_compute"} 7.0
vllm:prompt_tokens_by_source_total{engine="0",model_name="m",source="external_kv_transfer"} 3840.0
vllm:prompt_tokens_by_source_total{engine="0",model_name="m",source="local_cache_hit"} 3824.0
"""


def test_parse_metrics():
    assert parse_metrics(METRICS) == {
        "prefix_cache_hits": 3840.0,
        "external_prefix_cache_hits": 3840.0,
        "transferred": 3840.0,
    }


def test_parse_metrics_missing_series_is_zero():
    assert parse_metrics("") == {
        "prefix_cache_hits": 0.0,
        "external_prefix_cache_hits": 0.0,
        "transferred": 0.0,
    }


def test_prompt_length():
    case = Case(name="c", model="m", store="dram")
    assert prompt_length(case) == 3841
    probe = dataclasses.replace(case.probe, chunks=4)
    assert prompt_length(dataclasses.replace(case, probe=probe)) == 1025


CASES = """\
site: {dax_path: /dev/daxA.0}
cases:
  - name: q
    model: m
    store: dram
    matrix: {store: [dram, cxl], tp: [1]}
    expect_corrupt_detected: {'kv:lsb': [bytes]}
  - name: lw
    model: m
    store: dram
    kv_extra: {maru_use_layerwise: true}
    expect_corrupt_detected: {'kv:lsb': [bytes]}
"""


@pytest.fixture
def case_file(tmp_path) -> Path:
    path = tmp_path / "cases.yaml"
    path.write_text(CASES)
    return path


@pytest.fixture
def no_launch(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("nothing may be launched")

    monkeypatch.setattr(run, "Stack", refuse)
    monkeypatch.setattr(run, "plan_stack", refuse)


def test_cli_list(case_file, capsys, no_launch):
    assert run.main(["--cases", str(case_file), "--list"]) == 0
    assert capsys.readouterr().out.split() == ["q/dram/tp1", "q/cxl/tp1", "lw"]


def test_cli_list_with_pattern_and_override(case_file, capsys, no_launch):
    argv = ["--cases", str(case_file), "--case", "q/*", "--set", "tp=2", "--list"]
    assert run.main(argv) == 0
    assert capsys.readouterr().out.split() == ["q/dram/tp1", "q/cxl/tp1"]


def test_prepare_applies_overrides_and_site(case_file):
    args = run.parse_args(
        [
            "--cases",
            str(case_file),
            "--case",
            "lw",
            "--vllm-arg=--enforce-eager",
            "--kv-extra",
            "maru_read_hints=true",
            "--env",
            "A=1",
            "--site",
            "dax_path=/dev/daxB.0",
            "--list",
        ]
    )
    cases, site = run.prepare(args)
    assert [c.name for c in cases] == ["lw"]
    assert cases[0].vllm_args == ("--enforce-eager",)
    assert cases[0].kv_extra == {"maru_use_layerwise": True, "maru_read_hints": True}
    assert cases[0].env == {"A": "1"}
    assert site == {"dax_path": "/dev/daxB.0"}


def test_cli_refuses_corrupt_layerwise(case_file, tmp_path, no_launch, capsys):
    argv = ["--cases", str(case_file), "--case", "lw", "--gpus", "0"]
    argv += ["--out", str(tmp_path / "out"), "--corrupt", "lsb"]
    assert run.main(argv) == 2
    assert "layerwise" in capsys.readouterr().err


def test_cli_refuses_corrupt_without_expectation(
    case_file, tmp_path, no_launch, capsys
):
    argv = ["--cases", str(case_file), "--case", "q/dram/tp1", "--gpus", "0"]
    argv += ["--out", str(tmp_path / "out"), "--corrupt", "zero"]
    assert run.main(argv) == 2
    assert "kv:zero" in capsys.readouterr().err


def test_cli_bad_case_file_exits_2(tmp_path, capsys, no_launch):
    bad = tmp_path / "bad.yaml"
    bad.write_text("cases:\n  - {name: a, model: m, store: ssd}\n")
    assert run.main(["--cases", str(bad), "--list"]) == 2
    assert "ssd" in capsys.readouterr().err
