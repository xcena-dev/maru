# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Case files of the KV verification harness.

A case file is YAML: an optional ``site:`` mapping (machine settings kept
out of the repository) and a ``cases:`` list. The harness reads a few fields
itself and passes the rest to the processes it starts without interpreting
them, so a model's flags live in its case file, not in the harness.

``extends: <name>`` starts a case from another one: mappings are merged,
lists are appended to, and the child's scalars win. A case with
``matrix: {store: [...], tp: [...]}`` is not run itself; it expands into one
case per (store, tp) named ``<name>/<store>/tp<tp>``, and ``cells:`` maps
patterns of ``<store>/tp<tp>`` to settings merged into the matching cells,
in order, the way ``extends`` merges them.
"""

from __future__ import annotations

import copy
import dataclasses
import fnmatch
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, get_args

import yaml

Store = Literal["cxl", "dram", "local_cxl", "remote_dram", "remote_local_cxl"]
STORES: tuple[str, ...] = get_args(Store)
CORRUPT_MODES = ("lsb", "msb", "zero", "swap")
CORRUPT_TARGETS = ("kv", "state")
DETECTORS = ("bytes", "output")

# Owned by the harness: a case that sets them is refused instead of being
# silently overridden.
HARNESS_VLLM_FLAGS = (
    "--host",
    "--port",
    "--kv-transfer-config",
    "--tensor-parallel-size",
    "-tp",
    "--served-model-name",
    "--no-enable-prefix-caching",
)
HARNESS_ENV = (
    "VLLM_SERVER_DEV_MODE",
    "VLLM_BATCH_INVARIANT",
    "CUDA_VISIBLE_DEVICES",
    "MARU_E2E_KVCHECK_DIR",
    "MARU_E2E_CORRUPT",
    "MARU_E2E_CORRUPT_TARGET",
    "PYTHONPATH",
)

_LIST_FIELDS = ("vllm_args", "server_args")
_DICT_FIELDS = (
    "kv_extra",
    "env",
    "gpu_storage",
    "memory_storage",
    "probe",
    "expect_corrupt_detected",
)
_SCALAR_FIELDS = (
    "name",
    "model",
    "store",
    "tp",
    "batch_invariant",
    "expect_hit",
    "known_issue",
)
_META_FIELDS = ("extends", "matrix", "cells")
# what a matrix cell override may change
_CELL_FIELDS = (
    "batch_invariant",
    "expect_hit",
    "known_issue",
    *_LIST_FIELDS,
    *_DICT_FIELDS,
)
_FIELDS = _SCALAR_FIELDS + _LIST_FIELDS + _DICT_FIELDS + _META_FIELDS


class CaseError(ValueError):
    """A case file or an override that the harness cannot run."""


@dataclass(frozen=True)
class Probe:
    prompts: int = 3
    max_tokens: int = 32
    chunks: int = 15  # prompt tokens = 256 * chunks + 1


@dataclass(frozen=True)
class Case:
    name: str
    model: str
    store: str
    tp: int = 1
    batch_invariant: bool = False
    expect_hit: int | None = None
    known_issue: str | None = None
    expect_corrupt_detected: dict[str, tuple[str, ...]] = field(default_factory=dict)
    probe: Probe = field(default_factory=Probe)
    vllm_args: tuple[str, ...] = ()
    kv_extra: dict[str, Any] = field(default_factory=dict)
    env: dict[str, str] = field(default_factory=dict)
    server_args: tuple[str, ...] = ()
    gpu_storage: dict[str, Any] = field(default_factory=dict)
    memory_storage: dict[str, Any] = field(default_factory=dict)
    source: str = ""


@dataclass
class Overrides:
    """Command-line additions applied on top of a case file."""

    set: dict[str, str] = field(default_factory=dict)
    vllm_args: list[str] = field(default_factory=list)
    kv_extra: dict[str, Any] = field(default_factory=dict)
    env: dict[str, str] = field(default_factory=dict)
    server_args: list[str] = field(default_factory=list)
    site: dict[str, str] = field(default_factory=dict)


def deep_merge(base: dict, over: dict) -> dict:
    """Return ``base`` with ``over`` merged in; nested mappings merge too."""
    out = copy.deepcopy(base)
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


def _inherit(parent: dict, child: dict) -> dict:
    out = {
        k: copy.deepcopy(v) for k, v in parent.items() if k not in ("matrix", "cells")
    }
    for key, value in child.items():
        if key == "extends":
            continue
        if key in _LIST_FIELDS and isinstance(out.get(key), list):
            out[key] = out[key] + list(value or [])
        elif key in _DICT_FIELDS and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value or {})
        else:
            out[key] = copy.deepcopy(value)
    return out


def _read(path: Path) -> tuple[dict, list]:
    with open(path) as f:
        doc = yaml.safe_load(f)
    if doc is None:
        doc = {}
    if not isinstance(doc, dict):
        raise CaseError(f"{path}: the top level must be a mapping")
    unknown = set(doc) - {"site", "cases"}
    if unknown:
        raise CaseError(f"{path}: unknown top-level keys {sorted(unknown)}")
    site = doc.get("site") or {}
    cases = doc.get("cases") or []
    if not isinstance(site, dict):
        raise CaseError(f"{path}: site must be a mapping")
    if not isinstance(cases, list):
        raise CaseError(f"{path}: cases must be a list")
    return site, cases


def load_cases(paths: list[Path]) -> tuple[dict[str, Case], dict[str, str]]:
    """Read case files in order; return (cases by name, merged site)."""
    raw: dict[str, tuple[dict, str]] = {}
    site: dict[str, str] = {}
    for path in paths:
        file_site, entries = _read(Path(path))
        for key, value in file_site.items():
            if not isinstance(value, str):
                raise CaseError(f"{path}: site {key} must be a string; quote it")
            site[key] = value
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
                raise CaseError(f"{path}: every case needs a string name: {entry!r}")
            name = entry["name"]
            if name in raw:
                raise CaseError(
                    f"case {name!r} is defined in both {raw[name][1]} and {path}"
                )
            raw[name] = (entry, str(path))

    resolved: dict[str, dict] = {}

    def resolve(name: str, chain: list[str]) -> dict:
        if name in resolved:
            return resolved[name]
        entry, _ = raw[name]
        parent = entry.get("extends")
        if parent is None:
            out = copy.deepcopy(entry)
        else:
            if parent in chain or parent == name:
                cycle = " -> ".join([*chain, name, parent])
                raise CaseError(
                    f"case {chain[0] if chain else name!r}: extends cycle {cycle}"
                )
            if parent not in raw:
                raise CaseError(f"case {name!r}: extends unknown case {parent!r}")
            out = _inherit(resolve(parent, [*chain, name]), entry)
            out["name"] = name
        resolved[name] = out
        return out

    cases: dict[str, Case] = {}
    for name, (_, source) in raw.items():
        entry = resolve(name, [])
        for cell in _expand(entry):
            case = _build(cell, source)
            if case.name in cases:
                raise CaseError(f"case {case.name!r} is defined twice")
            cases[case.name] = case
    return cases, site


def _expand(entry: dict) -> list[dict]:
    matrix = entry.get("matrix")
    name = entry.get("name")
    overrides = entry.get("cells")
    if matrix is None:
        if overrides is not None:
            raise CaseError(f"case {name!r}: cells needs a matrix")
        return [entry]
    if overrides is None:
        overrides = {}
    if not isinstance(overrides, dict):
        raise CaseError(f"case {name!r}: cells must map patterns to overrides")
    for pattern, override in overrides.items():
        if not isinstance(override, dict) or set(override) - set(_CELL_FIELDS):
            raise CaseError(
                f"case {name!r}: cells {pattern!r} may set only {_CELL_FIELDS}"
            )
    if not isinstance(matrix, dict) or set(matrix) - {"store", "tp"}:
        raise CaseError(f"case {name!r}: matrix takes store and tp lists only")
    stores = matrix.get("store", [entry.get("store")])
    tps = matrix.get("tp", [entry.get("tp", 1)])
    if not isinstance(stores, list) or not isinstance(tps, list):
        raise CaseError(f"case {name!r}: matrix values must be lists")
    cells = []
    for store in stores:
        for tp in tps:
            cell = {
                k: copy.deepcopy(v)
                for k, v in entry.items()
                if k not in ("matrix", "cells")
            }
            cell.update(name=f"{name}/{store}/tp{tp}", store=store, tp=tp)
            for pattern, override in overrides.items():
                if fnmatch.fnmatchcase(f"{store}/tp{tp}", pattern):
                    cell = _inherit(cell, override)
            cells.append(cell)
    return cells


def _owned_flag(arg: str) -> str | None:
    if not arg.startswith("-"):
        return None
    flag = arg.split("=", 1)[0]
    if flag.startswith("--"):
        flag = "--" + flag[2:].replace("_", "-")
    return flag if flag in HARNESS_VLLM_FLAGS else None


def _strings(name: str, key: str, items: Any) -> tuple[str, ...]:
    if not isinstance(items, list):
        raise CaseError(f"case {name!r}: {key} must be a list")
    for item in items:
        if not isinstance(item, str):
            raise CaseError(
                f"case {name!r}: {key} item {item!r} must be a string; quote it"
            )
    return tuple(items)


def _mapping(name: str, key: str, value: Any) -> dict:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise CaseError(f"case {name!r}: {key} must be a mapping")
    return value


def _build(entry: dict, source: str) -> Case:
    name = entry.get("name")
    unknown = sorted(set(entry) - set(_FIELDS))
    if unknown:
        raise CaseError(f"case {name!r}: unknown fields {unknown}")
    for key in ("model", "store"):
        if not isinstance(entry.get(key), str):
            raise CaseError(f"case {name!r}: {key} is required and must be a string")
    store = entry["store"]
    if store not in STORES:
        raise CaseError(f"case {name!r}: store {store!r} is not one of {STORES}")
    tp = entry.get("tp", 1)
    if not isinstance(tp, int) or isinstance(tp, bool) or tp < 1:
        raise CaseError(f"case {name!r}: tp must be a positive integer")
    bi = entry.get("batch_invariant", False)
    if not isinstance(bi, bool):
        raise CaseError(f"case {name!r}: batch_invariant must be true or false")
    expect_hit = entry.get("expect_hit")
    if expect_hit is not None and (
        not isinstance(expect_hit, int) or isinstance(expect_hit, bool)
    ):
        raise CaseError(f"case {name!r}: expect_hit must be an integer")
    known_issue = entry.get("known_issue")
    if known_issue is not None and not isinstance(known_issue, str):
        raise CaseError(f"case {name!r}: known_issue must be a string")

    vllm_args = _strings(name, "vllm_args", entry.get("vllm_args") or [])
    for arg in vllm_args:
        owned = _owned_flag(arg)
        if owned:
            raise CaseError(f"case {name!r}: {owned} is set by the harness")
    server_args = _strings(name, "server_args", entry.get("server_args") or [])

    env = _mapping(name, "env", entry.get("env"))
    for key, value in env.items():
        if key in HARNESS_ENV:
            raise CaseError(f"case {name!r}: env {key} is set by the harness")
        if not isinstance(value, str):
            raise CaseError(
                f"case {name!r}: env {key} must be a string; quote it (got {value!r})"
            )

    probe_raw = _mapping(name, "probe", entry.get("probe"))
    probe_fields = {f.name for f in dataclasses.fields(Probe)}
    if set(probe_raw) - probe_fields:
        raise CaseError(
            f"case {name!r}: unknown probe fields {sorted(set(probe_raw) - probe_fields)}"
        )
    for key, value in probe_raw.items():
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise CaseError(f"case {name!r}: probe {key} must be a positive integer")

    expect = {}
    for key, value in _mapping(
        name, "expect_corrupt_detected", entry.get("expect_corrupt_detected")
    ).items():
        target, _, mode = str(key).partition(":")
        if target not in CORRUPT_TARGETS or mode not in CORRUPT_MODES:
            raise CaseError(
                f"case {name!r}: expect_corrupt_detected key {key!r} is not "
                f"<{'|'.join(CORRUPT_TARGETS)}>:<{'|'.join(CORRUPT_MODES)}>"
            )
        if not isinstance(value, list) or set(value) - set(DETECTORS):
            raise CaseError(
                f"case {name!r}: expect_corrupt_detected {key} must list some of "
                f"{DETECTORS}"
            )
        expect[key] = tuple(value)

    return Case(
        name=name,
        model=entry["model"],
        store=store,
        tp=tp,
        batch_invariant=bi,
        expect_hit=expect_hit,
        known_issue=known_issue,
        expect_corrupt_detected=expect,
        probe=Probe(**probe_raw),
        vllm_args=vllm_args,
        kv_extra=_mapping(name, "kv_extra", entry.get("kv_extra")),
        env=env,
        server_args=server_args,
        gpu_storage=_mapping(name, "gpu_storage", entry.get("gpu_storage")),
        memory_storage=_mapping(name, "memory_storage", entry.get("memory_storage")),
        source=source,
    )


def _to_entry(case: Case) -> dict:
    entry = {f.name: getattr(case, f.name) for f in dataclasses.fields(case)}
    entry.pop("source")
    entry["probe"] = dataclasses.asdict(case.probe)
    entry["vllm_args"] = list(case.vllm_args)
    entry["server_args"] = list(case.server_args)
    entry["expect_corrupt_detected"] = {
        k: list(v) for k, v in case.expect_corrupt_detected.items()
    }
    return copy.deepcopy(entry)


def _value(text: Any) -> Any:
    if not isinstance(text, str):
        return text
    try:
        return json.loads(text)
    except ValueError:
        return text


def apply_overrides(case: Case, ov: Overrides) -> Case:
    """Apply command-line overrides to a case and validate the result."""
    entry = _to_entry(case)
    for key, text in ov.set.items():
        top, _, sub = key.partition(".")
        if sub:
            if top not in _DICT_FIELDS:
                raise CaseError(f"--set {key}: {top} is not a mapping field")
            entry[top] = deep_merge(entry.get(top) or {}, {sub: _value(text)})
        elif top in _SCALAR_FIELDS and top != "name":
            entry[top] = _value(text) if top not in ("model", "known_issue") else text
        else:
            raise CaseError(f"--set {key}: not a field --set can change")
    entry["vllm_args"] += list(ov.vllm_args)
    entry["server_args"] += list(ov.server_args)
    entry["kv_extra"] = deep_merge(
        entry["kv_extra"], {k: _value(v) for k, v in ov.kv_extra.items()}
    )
    entry["env"] = {**entry["env"], **ov.env}
    return _build(entry, case.source)


def select(cases: dict[str, Case], patterns: list[str]) -> list[Case]:
    """Cases whose names match any pattern (fnmatch), in file order."""
    if not patterns:
        return list(cases.values())
    for pattern in patterns:
        if not any(fnmatch.fnmatchcase(name, pattern) for name in cases):
            raise CaseError(f"--case {pattern!r} matches nothing")
    return [
        case
        for name, case in cases.items()
        if any(fnmatch.fnmatchcase(name, p) for p in patterns)
    ]
