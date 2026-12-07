# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Process plan and lifecycle of a KV verification case."""

import dataclasses
import glob
import json
import os
import socket
import sys
import time
from pathlib import Path

import pytest

from tests.e2e.kv.cases import Case
from tests.e2e.kv.stack import (
    Launch,
    Ready,
    Stack,
    StackError,
    StackPlan,
    free_port,
    plan_stack,
)

CASE = Case(name="m/dram/tp1", model="org/model", store="dram")
SITE = {
    "dax_path": "/dev/daxX.0",
    "rdma_addr": "192.0.2.10",
    "key_file": "/keys/k",
}


def _plan(tmp_path, case=CASE, site=SITE, corrupt=None) -> StackPlan:
    return plan_stack(
        case,
        site,
        gpus="0",
        run_dir=tmp_path / "run",
        vllm_port=8100,
        server_port=15000,
        python="/venv/bin/python",
        vllm_bin="/venv/bin/vllm",
        repo_root=Path("/repo"),
        corrupt=corrupt,
    )


def _launch(plan: StackPlan, name: str) -> Launch:
    return next(x for x in plan.launches if x.name == name)


def _config(plan: StackPlan, launch: Launch) -> dict:
    path = launch.argv[launch.argv.index("--config") + 1]
    return json.loads(plan.files[Path(path)])


def test_plan_dram_tp1(tmp_path):
    plan = _plan(tmp_path)
    assert [x.name for x in plan.launches] == ["server", "gpu-storage", "vllm"]
    server = _launch(plan, "server")
    assert "--backend" in server.argv and "node" in server.argv
    assert server.argv[-2:] == ["--port", "15000"]
    assert server.ready.kind == "tcp"
    gpu = _launch(plan, "gpu-storage")
    assert gpu.precheck is not None and "--check" in gpu.precheck
    config = _config(plan, gpu)
    assert config["server"] == "tcp://127.0.0.1:15000"
    assert config["tiers"] == [{"store": "dram", "size": "32GiB", "hugepage": False}]
    assert gpu.ready.kind == "socket" and gpu.ready.target == config["socket"]
    vllm = _launch(plan, "vllm")
    assert vllm.argv[:3] == ["/venv/bin/vllm", "serve", "org/model"]
    assert vllm.argv[vllm.argv.index("--tensor-parallel-size") + 1] == "1"
    assert vllm.argv[vllm.argv.index("--port") + 1] == "8100"
    assert vllm.ready.kind == "http"
    assert "VLLM_BATCH_INVARIANT" not in vllm.env
    assert vllm.env["VLLM_SERVER_DEV_MODE"] == "1"
    assert vllm.env["CUDA_VISIBLE_DEVICES"] == "0"
    assert vllm.env["PYTHONPATH"].split(os.pathsep)[0] == "/repo"
    assert vllm.env["MARU_E2E_KVCHECK_DIR"] == str(tmp_path / "run" / "kvcheck")
    kv = plan.kv_transfer_config
    assert kv["kv_connector"] == "CheckedMaruKVConnector"
    assert kv["kv_connector_module_path"] == "tests.e2e.kv.kvcheck"
    assert kv["kv_connector_extra_config"]["maru_node"] == config["socket"]
    # the node backend refuses any other policy; a failed load still shows
    # in the byte comparison, since the blocks it left do not match
    assert kv["kv_load_failure_policy"] == "recompute"
    assert json.loads(vllm.argv[vllm.argv.index("--kv-transfer-config") + 1]) == kv


def test_plan_socket_path_is_short(tmp_path):
    deep = tmp_path / ("x" * 120)
    plan = plan_stack(
        CASE, SITE, "0", deep, 8100, 15000, "py", "vllm", Path("/r"), None
    )
    sock = plan.kv_transfer_config["kv_connector_extra_config"]["maru_node"]
    assert len(sock) < 100


def test_plan_batch_invariant_sets_env(tmp_path):
    plan = _plan(tmp_path, dataclasses.replace(CASE, batch_invariant=True))
    assert _launch(plan, "vllm").env["VLLM_BATCH_INVARIANT"] == "1"


def test_plan_case_args_and_env(tmp_path):
    case = dataclasses.replace(
        CASE, vllm_args=("--max-model-len", "8192"), env={"A": "1"}, tp=2
    )
    vllm = _launch(_plan(tmp_path, case), "vllm")
    assert vllm.argv[-2:] == ["--max-model-len", "8192"]
    assert vllm.argv[vllm.argv.index("--tensor-parallel-size") + 1] == "2"
    assert vllm.env["A"] == "1"


def test_plan_remote_has_memory_node(tmp_path):
    case = dataclasses.replace(CASE, store="remote_local_cxl", tp=2)
    plan = _plan(tmp_path, case)
    assert [x.name for x in plan.launches] == [
        "server",
        "memory-storage",
        "gpu-storage",
        "vllm",
    ]
    mem = _launch(plan, "memory-storage")
    assert mem.env["CUDA_VISIBLE_DEVICES"] == ""
    assert mem.ready.kind == "log" and mem.ready.target == "serving memory node"
    mconf = _config(plan, mem)
    assert mconf["remote_server"]["listen"] == "192.0.2.10:16000"
    assert mconf["tiers"][0]["store"] == "local_cxl"
    assert mconf["tiers"][0]["dax_path"] == "/dev/daxX.0"
    gconf = _config(plan, _launch(plan, "gpu-storage"))
    assert gconf["tiers"][0]["store"] == "remote"
    assert gconf["tiers"][0]["url"] == "192.0.2.10:16000"
    assert gconf["tiers"][0]["staging_max_bytes"] == "4GiB"


def test_plan_cxl_no_storage(tmp_path):
    plan = _plan(tmp_path, dataclasses.replace(CASE, store="cxl"))
    assert [x.name for x in plan.launches] == ["server", "vllm"]
    server = _launch(plan, "server")
    assert server.argv[server.argv.index("--dax-path") + 1] == "/dev/daxX.0"
    extra = plan.kv_transfer_config["kv_connector_extra_config"]
    assert extra["maru_server_url"] == "tcp://127.0.0.1:15000"
    assert "maru_node" not in extra


def test_plan_merges_gpu_storage(tmp_path):
    case = dataclasses.replace(
        CASE,
        gpu_storage={
            "budgets": {"credit_total_max_bytes": "1GiB"},
            "page_size": "4MiB",
        },
    )
    plan = _plan(tmp_path, case)
    config = _config(plan, _launch(plan, "gpu-storage"))
    assert config["budgets"] == {"credit_total_max_bytes": "1GiB"}
    assert config["page_size"] == "4MiB"


def test_plan_kv_extra_merged(tmp_path):
    case = dataclasses.replace(CASE, kv_extra={"maru_use_layerwise": True})
    extra = _plan(tmp_path, case).kv_transfer_config["kv_connector_extra_config"]
    assert extra["maru_use_layerwise"] is True
    assert "maru_engine_id" in extra and "maru_cache_namespace" in extra


def test_plan_server_args(tmp_path):
    case = dataclasses.replace(CASE, server_args=("--log-level", "DEBUG"))
    assert _launch(_plan(tmp_path, case), "server").argv[-2:] == [
        "--log-level",
        "DEBUG",
    ]


@pytest.mark.parametrize(
    ("store", "missing"),
    [("local_cxl", "dax_path"), ("cxl", "dax_path"), ("remote_dram", "rdma_addr")],
)
def test_plan_missing_site_key(tmp_path, store, missing):
    site = {k: v for k, v in SITE.items() if k != missing}
    with pytest.raises(StackError, match=missing):
        _plan(tmp_path, dataclasses.replace(CASE, store=store), site=site)


def test_plan_corrupt_env(tmp_path):
    vllm = _launch(_plan(tmp_path, corrupt=("state", "zero")), "vllm")
    assert vllm.env["MARU_E2E_CORRUPT"] == "zero"
    assert vllm.env["MARU_E2E_CORRUPT_TARGET"] == "state"


def test_free_port():
    port = free_port()
    with socket.socket() as s:
        s.bind(("127.0.0.1", port))


def _listener_launch(tmp_path, port: int) -> Launch:
    # a parent with a child in its own process group, ready once it listens
    script = (
        "import socket, subprocess, sys, time; "
        "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)']); "
        f"s = socket.socket(); s.bind(('127.0.0.1', {port})); s.listen(); "
        "time.sleep(300)"
    )
    return Launch(
        name="sleeper",
        argv=[sys.executable, "-c", script],
        env={},
        log=tmp_path / "sleeper.log",
        ready=Ready("tcp", f"127.0.0.1:{port}", 30.0),
    )


def test_stack_teardown_kills_process_group(tmp_path):
    port = free_port()
    plan = StackPlan([_listener_launch(tmp_path, port)], {}, {})
    with Stack(plan, extra_env={}) as stack:
        pgid = os.getpgid(stack.processes[0].pid)
        os.killpg(pgid, 0)  # alive while the stack is up
    assert _group_gone(pgid)


def test_stack_writes_files(tmp_path):
    port = free_port()
    target = tmp_path / "cfg" / "a.json"
    plan = StackPlan([_listener_launch(tmp_path, port)], {target: "{}"}, {})
    with Stack(plan, extra_env={}):
        assert target.read_text() == "{}"


def test_stack_ready_timeout_raises_with_log_tail(tmp_path):
    first = _listener_launch(tmp_path, free_port())
    dead = Launch(
        name="dead",
        argv=[sys.executable, "-c", "print('boom', flush=True); raise SystemExit(3)"],
        env={},
        log=tmp_path / "dead.log",
        ready=Ready("tcp", f"127.0.0.1:{free_port()}", 30.0),
    )
    stack = Stack(StackPlan([first, dead], {}, {}), extra_env={})
    with pytest.raises(StackError, match="boom") as err:
        stack.__enter__()
    assert err.value.launch == "dead"
    # the launch that had started is gone too
    assert stack.processes
    assert all(_group_gone(p.pid) for p in stack.processes)


def _group_gone(pgid: int) -> bool:
    # A killed child whose parent died stays a zombie until its new parent
    # reaps it, which the PID 1 of a CI container never does: only live
    # members of the group count.
    for _ in range(100):
        if not _live_members(pgid):
            return True
        time.sleep(0.05)
    return False


def _live_members(pgid: int) -> list[int]:
    """PIDs in process group ``pgid`` that are not zombies, read from /proc."""
    live = []
    for path in glob.glob("/proc/[0-9]*/stat"):
        try:
            with open(path) as f:
                stat = f.read()
        except OSError:  # the process exited meanwhile
            continue
        # "pid (comm) state ppid pgrp ...", where comm may hold spaces
        state, _ppid, pgrp = stat[stat.rindex(")") + 2 :].split()[:3]
        if int(pgrp) == pgid and state != "Z":
            live.append(int(path.split("/")[2]))
    return live


def test_stack_precheck_failure_raises(tmp_path):
    launch = dataclasses.replace(
        _listener_launch(tmp_path, free_port()),
        precheck=[sys.executable, "-c", "print('bad config'); raise SystemExit(1)"],
    )
    with pytest.raises(StackError, match="bad config"):
        with Stack(StackPlan([launch], {}, {}), extra_env={}):
            pass


def test_plan_every_launch_imports_this_repo(tmp_path):
    # the Maru processes must run this checkout's code, not whatever the
    # venv has installed
    plan = _plan(tmp_path, dataclasses.replace(CASE, store="remote_dram"))
    for launch in plan.launches:
        assert launch.env["PYTHONPATH"].split(os.pathsep)[0] == "/repo", launch.name
        if launch.precheck:
            assert "--check" in launch.precheck


def test_stack_removes_stale_socket(tmp_path):
    # a socket file left by a killed run must not count as ready
    stale = tmp_path / "s.sock"
    with socket.socket(socket.AF_UNIX) as s:
        s.bind(str(stale))
    launch = Launch(
        name="no-socket",
        argv=[sys.executable, "-c", "import time; time.sleep(30)"],
        env={},
        log=tmp_path / "n.log",
        ready=Ready("socket", str(stale), 1.0),
    )
    with pytest.raises(StackError, match="not ready"):
        with Stack(StackPlan([launch], {}, {}), extra_env={}):
            pass


def test_stack_env_drops_owned_variables_from_the_shell(monkeypatch, tmp_path):
    # a variable the harness owns, exported in the shell, must not reach a
    # case that did not ask for it (and that result.json would not show)
    monkeypatch.setenv("VLLM_BATCH_INVARIANT", "1")
    monkeypatch.setenv("MARU_E2E_CORRUPT", "zero")
    monkeypatch.setenv("HF_HOME", "/somewhere")
    plan = _plan(tmp_path)  # batch_invariant false, no corruption
    stack = Stack(plan, extra_env={})
    env = stack._env(_launch(plan, "vllm"))
    assert "VLLM_BATCH_INVARIANT" not in env
    assert "MARU_E2E_CORRUPT" not in env
    assert env["HF_HOME"] == "/somewhere"
    assert env["VLLM_SERVER_DEV_MODE"] == "1"
