# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Start and stop the processes of one KV verification case.

``plan_stack`` decides every command line, environment and config file
without starting anything, so the plan can be tested and recorded.
``Stack`` starts the plan in order, waits until each process is ready, and
stops every process group on exit, in reverse order.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import socket
import stat
import subprocess
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Literal

from tests.e2e.kv.cases import HARNESS_ENV, Case, deep_merge

_SERVER_MAIN = "import sys; from maru_server.cli import main; sys.exit(main())"
_STORAGE_MAIN = (
    "import sys; from maru_storage_service.cli import main; sys.exit(main())"
)
_DEFAULT_RM = "127.0.0.1:9850"  # MaruResourceManager's default address
_STORE_SIZE = "32GiB"
# A node adds a pool of this size when stores first need room, and skips the
# stores that arrive before it is ready: one pool holds every prompt of a
# probe, so pools are not added while the probe runs.
_REGION_SIZE = "8GiB"
_PAGE_SIZE = "64MiB"
_STAGING = 2  # GiB of remote staging per rank


class StackError(RuntimeError):
    """A process of the stack could not start; carries its log tail."""

    def __init__(self, launch: str, message: str, tail: str = "") -> None:
        super().__init__(f"{launch}: {message}" + (f"\n{tail}" if tail else ""))
        self.launch = launch
        self.tail = tail


@dataclass(frozen=True)
class Ready:
    kind: Literal["tcp", "log", "socket", "http"]
    target: str
    timeout_s: float


@dataclass(frozen=True)
class Launch:
    name: str
    argv: list[str]
    env: dict[str, str]
    log: Path
    ready: Ready
    precheck: list[str] | None = None  # run to completion first; must exit 0


@dataclass(frozen=True)
class StackPlan:
    launches: list[Launch]
    files: dict[Path, str]
    kv_transfer_config: dict


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _site(site: dict[str, str], key: str, store: str) -> str:
    value = site.get(key)
    if not value:
        raise StackError("plan", f"site {key} is required for store {store}")
    return value


def _local_tier(kind: str, site: dict[str, str], store: str) -> dict:
    if kind == "dram":
        return {
            "store": "dram",
            "size": _STORE_SIZE,
            "region_size": _REGION_SIZE,
            "hugepage": False,
        }
    return {
        "store": "local_cxl",
        "size": _STORE_SIZE,
        "region_size": _REGION_SIZE,
        "rm": site.get("rm_address", _DEFAULT_RM),
        "dax_path": _site(site, "dax_path", store),
    }


def plan_stack(
    case: Case,
    site: dict[str, str],
    gpus: str,
    run_dir: Path,
    vllm_port: int,
    server_port: int,
    python: str,
    vllm_bin: str,
    repo_root: Path,
    corrupt: tuple[str, str] | None,
) -> StackPlan:
    """Command lines, environments and config files of one case run."""
    run_dir = Path(run_dir)
    safe = re.sub(r"[^A-Za-z0-9_.-]", "-", case.name)
    run_id = hashlib.sha1(str(run_dir).encode()).hexdigest()[:12]
    pythonpath = os.pathsep.join(
        p for p in (str(repo_root), os.environ.get("PYTHONPATH", "")) if p
    )
    # every process runs this checkout's code, not a venv's installed copy
    repo_env = {"PYTHONPATH": pythonpath}
    server_url = f"tcp://127.0.0.1:{server_port}"
    launches: list[Launch] = []
    files: dict[Path, str] = {}
    store = case.store

    server_argv = [python, "-c", _SERVER_MAIN]
    if store == "cxl":
        server_argv += [
            "--backend",
            "cxl",
            "--dax-path",
            _site(site, "dax_path", store),
            "--rm-address",
            site.get("rm_address", _DEFAULT_RM),
        ]
    else:
        server_argv += ["--backend", "node"]
    server_argv += ["--host", "127.0.0.1", "--port", str(server_port)]
    server_argv += list(case.server_args)
    launches.append(
        Launch(
            "server",
            server_argv,
            dict(repo_env),
            run_dir / "server.log",
            Ready("tcp", f"127.0.0.1:{server_port}", 60.0),
        )
    )

    if store == "cxl":
        extra = {
            "maru_server_url": server_url,
            "maru_pool_size": "8G",
            # A case may load a local checkpoint directory, which cxl refuses
            # without a namespace; each case has its own MaruServer anyway.
            "maru_cache_namespace": f"{safe}-{run_id}",
        }
    else:
        runtime = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
        sock = f"{runtime}/maru-e2e-{run_id}.sock"
        if store.startswith("remote_"):
            rdma = _site(site, "rdma_addr", store)
            key_file = _site(site, "key_file", store)
            listen = f"{rdma}:{server_port + 1000}"
            memory = {
                "node_id": f"e2e-{safe}-mem",
                "server": server_url,
                "page_size": _PAGE_SIZE,
                "state_dir": str(run_dir / "mstate"),
                "tiers": [_local_tier(store.removeprefix("remote_"), site, store)],
                "remote_server": {"listen": listen, "key_file": key_file},
            }
            memory = deep_merge(memory, case.memory_storage)
            path = run_dir / "memory-storage.json"
            files[path] = json.dumps(memory, indent=1)
            argv = [
                python,
                "-c",
                _STORAGE_MAIN,
                "--role",
                "memory",
                "--config",
                str(path),
            ]
            launches.append(
                Launch(
                    "memory-storage",
                    argv,
                    {**repo_env, "CUDA_VISIBLE_DEVICES": ""},
                    run_dir / "memory-storage.log",
                    Ready("log", "serving memory node", 300.0),
                    precheck=[*argv, "--check"],
                )
            )
            tier = {
                "store": "remote",
                "url": listen,
                "key_file": key_file,
                "staging_size": f"{_STAGING}GiB",
                "staging_max_bytes": f"{_STAGING * case.workers}GiB",
            }
        else:
            tier = _local_tier(store, site, store)
        gpu = {
            "node_id": f"e2e-{safe}",
            "server": server_url,
            "page_size": _PAGE_SIZE,
            "state_dir": str(run_dir / "state"),
            "socket": sock,
            "tiers": [tier],
        }
        gpu = deep_merge(gpu, case.gpu_storage)
        path = run_dir / "gpu-storage.json"
        files[path] = json.dumps(gpu, indent=1)
        argv = [python, "-c", _STORAGE_MAIN, "--role", "gpu", "--config", str(path)]
        launches.append(
            Launch(
                "gpu-storage",
                argv,
                {**repo_env, "CUDA_VISIBLE_DEVICES": gpus},
                run_dir / "gpu-storage.log",
                Ready("socket", gpu["socket"], 120.0),
                precheck=[*argv, "--check"],
            )
        )
        extra = {
            "maru_node": gpu["socket"],
            "maru_engine_id": f"engine-{safe}",
            "maru_cache_namespace": f"{safe}-{run_id}",
            # A node grants store credit when a step asks for it, and a
            # sync store does not wait: a prompt prefilled in one step would
            # store nothing. Async stores wait for the grant off the step.
            "maru_async_store": True,
        }

    kv = {
        "kv_connector": "CheckedMaruKVConnector",
        "kv_connector_module_path": "tests.e2e.kv.kvcheck",
        "kv_role": "kv_both",
        # required by the node backend; a load that fails is recomputed, and
        # its blocks then differ from the computed ones in the byte check
        "kv_load_failure_policy": "recompute",
        "kv_connector_extra_config": deep_merge(extra, case.kv_extra),
    }
    env = {
        **case.env,
        "PYTHONPATH": pythonpath,
        "VLLM_SERVER_DEV_MODE": "1",
        "MARU_E2E_KVCHECK_DIR": str(run_dir / "kvcheck"),
        "CUDA_VISIBLE_DEVICES": gpus,
    }
    if case.batch_invariant:
        env["VLLM_BATCH_INVARIANT"] = "1"
    if corrupt is not None:
        env["MARU_E2E_CORRUPT_TARGET"], env["MARU_E2E_CORRUPT"] = corrupt
    vllm_argv = [
        vllm_bin,
        "serve",
        case.model,
        "--host",
        "127.0.0.1",
        "--port",
        str(vllm_port),
        "--tensor-parallel-size",
        str(case.tp),
        "--pipeline-parallel-size",
        str(case.pp),
        "--served-model-name",
        "m",
        "--kv-transfer-config",
        json.dumps(kv),
        *case.vllm_args,
    ]
    launches.append(
        Launch(
            "vllm",
            vllm_argv,
            env,
            run_dir / "vllm.log",
            Ready("http", f"http://127.0.0.1:{vllm_port}/health", 1200.0),
        )
    )
    return StackPlan(launches, files, kv)


def _tail(path: Path, lines: int = 20) -> str:
    try:
        with open(path, errors="replace") as f:
            return "".join(f.readlines()[-lines:])
    except OSError:
        return ""


def _ready(ready: Ready, log: Path) -> bool:
    if ready.kind == "tcp":
        host, port = ready.target.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=1):
                return True
        except OSError:
            return False
    if ready.kind == "socket":
        try:
            return stat.S_ISSOCK(os.stat(ready.target).st_mode)
        except OSError:
            return False
    if ready.kind == "log":
        try:
            with open(log, errors="replace") as f:
                return ready.target in f.read()
        except OSError:
            return False
    try:
        with urllib.request.urlopen(ready.target, timeout=2) as r:
            return r.status == 200
    except OSError:
        return False


class Stack:
    """Run a StackPlan for the duration of a ``with`` block."""

    def __init__(self, plan: StackPlan, extra_env: dict[str, str]) -> None:
        self.plan = plan
        self.extra_env = extra_env
        self.processes: list[subprocess.Popen] = []
        self._logs: list[IO] = []

    def _env(self, launch: Launch) -> dict[str, str]:
        # The harness's own variables come only from the plan, never from the
        # shell, so a run uses exactly the settings its result records.
        inherited = {k: v for k, v in os.environ.items() if k not in HARNESS_ENV}
        return {**inherited, **self.extra_env, **launch.env}

    def __enter__(self) -> Stack:
        try:
            for path, text in self.plan.files.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
            for launch in self.plan.launches:
                self._start(launch)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def _start(self, launch: Launch) -> None:
        launch.log.parent.mkdir(parents=True, exist_ok=True)
        if launch.ready.kind == "socket":
            # a socket left by a killed run must not count as ready
            Path(launch.ready.target).unlink(missing_ok=True)
        env = self._env(launch)
        if launch.precheck:
            check_log = launch.log.with_suffix(".check.log")
            with open(check_log, "w") as f:
                rc = subprocess.run(
                    launch.precheck,
                    env=env,
                    stdout=f,
                    stderr=subprocess.STDOUT,
                    timeout=300,
                    check=False,
                ).returncode
            if rc != 0:
                raise StackError(
                    launch.name, f"config check exited {rc}", _tail(check_log)
                )
        log = open(launch.log, "a")  # noqa: SIM115 - closed in __exit__
        self._logs.append(log)
        proc = subprocess.Popen(
            launch.argv,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.processes.append(proc)
        deadline = time.monotonic() + launch.ready.timeout_s
        while True:
            rc = proc.poll()
            if rc is not None:
                raise StackError(
                    launch.name, f"exited {rc} before it was ready", _tail(launch.log)
                )
            if _ready(launch.ready, launch.log):
                return
            if time.monotonic() > deadline:
                raise StackError(
                    launch.name,
                    f"not ready after {launch.ready.timeout_s:.0f} s",
                    _tail(launch.log),
                )
            time.sleep(0.5 if launch.ready.kind != "http" else 2.0)

    def __exit__(self, *exc) -> None:
        # A second Ctrl-C or SIGTERM while the stack stops must not leave the
        # processes not yet reached running; it is delivered afterwards.
        stopping = {signal.SIGINT, signal.SIGTERM}
        old = signal.pthread_sigmask(signal.SIG_BLOCK, stopping)
        try:
            for proc in reversed(self.processes):
                _stop_group(proc)
            for log in self._logs:
                log.close()
            self._logs = []
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, old)


def _stop_group(proc: subprocess.Popen, grace_s: float = 20.0) -> None:
    pgid = proc.pid  # start_new_session: the process leads its own group
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=grace_s)
    except subprocess.TimeoutExpired:
        pass
    try:
        # whatever is left of the group, the leader included
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()
