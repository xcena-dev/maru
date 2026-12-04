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


def test_sigterm_stops_the_stack(tmp_path):
    # a harness stopped with SIGTERM must still stop the processes it started
    import os
    import signal
    import subprocess
    import sys
    import time

    pid_file = tmp_path / "pid"
    script = f"""
import os, sys, time
from pathlib import Path
from tests.e2e.kv import run
from tests.e2e.kv.stack import Launch, Ready, Stack, StackPlan, free_port
run._exit_on_sigterm()
port = free_port()
child = (
    "import socket, time; s = socket.socket(); "
    f"s.bind(('127.0.0.1', {{port}})); s.listen(); time.sleep(300)"
)
launch = Launch("sleeper", [sys.executable, "-c", child], {{}},
                Path({str(tmp_path)!r}) / "s.log", Ready("tcp", f"127.0.0.1:{{port}}", 30))
with Stack(StackPlan([launch], {{}}, {{}}), extra_env={{}}) as stack:
    Path({str(pid_file)!r}).write_text(str(stack.processes[0].pid))
    time.sleep(300)
"""
    repo = Path(__file__).resolve().parents[2]
    harness = subprocess.Popen([sys.executable, "-c", script], cwd=repo)
    deadline = time.monotonic() + 30
    while not pid_file.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    child = int(pid_file.read_text())
    harness.send_signal(signal.SIGTERM)
    assert harness.wait(timeout=60) != 0
    for _ in range(100):
        try:
            os.killpg(child, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        os.killpg(child, signal.SIGKILL)
        raise AssertionError("the stack's process outlived the harness")


def test_second_sigterm_during_teardown_still_stops_everything(tmp_path):
    # a second signal while the stack is stopping must not leave the
    # processes it has not reached yet running
    import os
    import signal
    import subprocess
    import sys
    import time

    pids = tmp_path / "pids"
    term = tmp_path / "term"
    script = f"""
import sys, time
from pathlib import Path
from tests.e2e.kv import run
from tests.e2e.kv.stack import Launch, Ready, Stack, StackPlan, free_port
run._exit_on_sigterm()
def listener(port, extra=""):
    return (
        "import signal, socket, sys, time\\n" + extra +
        f"s = socket.socket(); s.bind(('127.0.0.1', {{port}})); s.listen()\\n"
        "time.sleep(300)\\n"
    )
slow = (
    "def h(*a):\\n"
    "    open({str(term)!r}, 'w').write('x'); time.sleep(3); sys.exit(0)\\n"
    "signal.signal(signal.SIGTERM, h)\\n"
)
p1, p2 = free_port(), free_port()
log = Path({str(tmp_path)!r})
first = Launch("first", [sys.executable, "-c", listener(p1)], {{}}, log / "1.log",
               Ready("tcp", f"127.0.0.1:{{p1}}", 30))
last = Launch("last", [sys.executable, "-c", listener(p2, slow)], {{}}, log / "2.log",
              Ready("tcp", f"127.0.0.1:{{p2}}", 30))
with Stack(StackPlan([first, last], {{}}, {{}}), extra_env={{}}) as stack:
    Path({str(pids)!r}).write_text(" ".join(str(p.pid) for p in stack.processes))
    time.sleep(300)
"""
    repo = Path(__file__).resolve().parents[2]
    harness = subprocess.Popen([sys.executable, "-c", script], cwd=repo)
    deadline = time.monotonic() + 30
    while not pids.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    first = int(pids.read_text().split()[0])
    harness.send_signal(signal.SIGTERM)
    while not term.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    harness.send_signal(signal.SIGTERM)  # while "last" is still stopping
    harness.wait(timeout=60)
    for _ in range(100):
        try:
            os.killpg(first, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        os.killpg(first, signal.SIGKILL)
        raise AssertionError("a second SIGTERM left the first process running")
