# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Case files of the KV verification harness: extends, matrix, overrides."""

from pathlib import Path

import pytest

from tests.e2e.kv.cases import (
    CaseError,
    Overrides,
    apply_overrides,
    load_cases,
    select,
)


def _write(path: Path, text: str) -> Path:
    path.write_text(text)
    return path


def _overrides(**kw) -> Overrides:
    base = {
        "set": {},
        "vllm_args": [],
        "kv_extra": {},
        "env": {},
        "server_args": [],
        "site": {},
    }
    base.update(kw)
    return Overrides(**base)


BASE = """\
cases:
  - name: parent
    model: m
    store: dram
    vllm_args: ["--a"]
    kv_extra: {x: 1, y: {p: 1}}
"""


def test_extends_merges_dicts_and_appends_lists(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        BASE
        + """\
  - name: child
    extends: parent
    vllm_args: ["--b"]
    kv_extra: {y: {q: 2}}
""",
    )
    cases, _ = load_cases([f])
    child = cases["child"]
    assert child.vllm_args == ("--a", "--b")
    assert child.kv_extra == {"x": 1, "y": {"p": 1, "q": 2}}
    assert child.model == "m"
    # the parent is left as it was
    assert cases["parent"].vllm_args == ("--a",)


def test_matrix_expands_names(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        """\
cases:
  - name: m
    model: m
    store: dram
    matrix: {store: [dram, cxl], tp: [1, 2]}
""",
    )
    cases, _ = load_cases([f])
    assert sorted(cases) == ["m/cxl/tp1", "m/cxl/tp2", "m/dram/tp1", "m/dram/tp2"]
    assert cases["m/cxl/tp2"].store == "cxl"
    assert cases["m/cxl/tp2"].tp == 2


def test_extends_matrix_base(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        """\
cases:
  - name: m
    model: m
    store: dram
    tp: 4
    matrix: {store: [dram, cxl], tp: [4]}
  - name: m-opt
    extends: m
    vllm_args: ["--x"]
""",
    )
    cases, _ = load_cases([f])
    # the option case inherits the base's settings, not its matrix
    assert cases["m-opt"].store == "dram"
    assert cases["m-opt"].vllm_args == ("--x",)
    assert "m" not in cases


def test_extends_across_files(tmp_path):
    a = _write(tmp_path / "a.yaml", BASE)
    b = _write(
        tmp_path / "b.yaml",
        """\
cases:
  - name: other
    extends: parent
    store: cxl
""",
    )
    cases, _ = load_cases([a, b])
    assert cases["other"].store == "cxl"
    assert cases["other"].vllm_args == ("--a",)
    assert cases["other"].source == str(b)


def test_extends_cycle(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        """\
cases:
  - {name: a, extends: b, model: m, store: dram}
  - {name: b, extends: a, model: m, store: dram}
""",
    )
    with pytest.raises(CaseError, match="cycle"):
        load_cases([f])


def test_extends_unknown_parent(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, extends: nope, model: m, store: dram}\n",
    )
    with pytest.raises(CaseError, match="'a'.*nope"):
        load_cases([f])


def test_duplicate_name_across_files(tmp_path):
    a = _write(tmp_path / "a.yaml", BASE)
    b = _write(tmp_path / "b.yaml", BASE)
    with pytest.raises(CaseError, match="parent"):
        load_cases([a, b])


def test_unknown_field(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, kv_extras: {}}\n",
    )
    with pytest.raises(CaseError, match="kv_extras"):
        load_cases([f])


def test_retired_method_field_is_unknown(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, method: bi}\n",
    )
    with pytest.raises(CaseError, match="method"):
        load_cases([f])


@pytest.mark.parametrize(
    "args",
    [["--port", "9"], ["--kv-transfer-config", "{}"], ["--no-enable-prefix-caching"]],
)
def test_reject_owned_flag(tmp_path, args):
    f = _write(
        tmp_path / "c.yaml",
        f"cases:\n  - {{name: a, model: m, store: dram, vllm_args: {args}}}\n",
    )
    with pytest.raises(CaseError, match="'a'"):
        load_cases([f])


@pytest.mark.parametrize("arg", ["--port=9", "-tp=2", "--tensor-parallel-size=2"])
def test_reject_owned_flag_equals_form(tmp_path, arg):
    f = _write(
        tmp_path / "c.yaml",
        f'cases:\n  - {{name: a, model: m, store: dram, vllm_args: ["{arg}"]}}\n',
    )
    with pytest.raises(CaseError, match="'a'"):
        load_cases([f])


def test_unowned_flag_with_owned_prefix_is_allowed(tmp_path):
    # --port-range is not --port
    f = _write(
        tmp_path / "c.yaml",
        'cases:\n  - {name: a, model: m, store: dram, vllm_args: ["--port-range=1"]}\n',
    )
    cases, _ = load_cases([f])
    assert cases["a"].vllm_args == ("--port-range=1",)


def test_reject_owned_env(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        'cases:\n  - {name: a, model: m, store: dram, env: {VLLM_BATCH_INVARIANT: "0"}}\n',
    )
    with pytest.raises(CaseError, match="VLLM_BATCH_INVARIANT"):
        load_cases([f])


def test_env_values_must_be_strings(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, env: {VLLM_USE_V2_MODEL_RUNNER: 0}}\n",
    )
    with pytest.raises(CaseError, match="quote"):
        load_cases([f])


def test_vllm_args_must_be_strings(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        'cases:\n  - {name: a, model: m, store: dram, vllm_args: ["--max-model-len", 8192]}\n',
    )
    with pytest.raises(CaseError, match="quote"):
        load_cases([f])


def test_bad_store(tmp_path):
    f = _write(tmp_path / "c.yaml", "cases:\n  - {name: a, model: m, store: ssd}\n")
    with pytest.raises(CaseError, match="store"):
        load_cases([f])


@pytest.mark.parametrize(
    "expect",
    ["{lsb: [bytes]}", "{'kv:flip': [bytes]}", "{'kv:lsb': [checksum]}"],
)
def test_bad_corrupt_key(tmp_path, expect):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, "
        f"expect_corrupt_detected: {expect}}}\n",
    )
    with pytest.raises(CaseError, match="expect_corrupt_detected"):
        load_cases([f])


def test_corrupt_expectation_parsed(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, "
        "expect_corrupt_detected: {'kv:zero': [bytes, output], 'state:lsb': [bytes]}}\n",
    )
    cases, _ = load_cases([f])
    assert cases["a"].expect_corrupt_detected == {
        "kv:zero": ("bytes", "output"),
        "state:lsb": ("bytes",),
    }


def test_top_level_must_be_mapping_with_case_list(tmp_path):
    f = _write(tmp_path / "c.yaml", "- name: a\n")
    with pytest.raises(CaseError):
        load_cases([f])
    g = _write(tmp_path / "d.yaml", "cases: {name: a}\n")
    with pytest.raises(CaseError):
        load_cases([g])


def test_defaults(tmp_path):
    f = _write(tmp_path / "c.yaml", "cases:\n  - {name: a, model: m, store: dram}\n")
    case = load_cases([f])[0]["a"]
    assert case.tp == 1
    assert case.batch_invariant is False
    assert case.probe.prompts == 3
    assert case.probe.max_tokens == 32
    assert case.probe.chunks == 15


def test_overrides(tmp_path):
    f = _write(tmp_path / "c.yaml", BASE)
    case = load_cases([f])[0]["parent"]
    out = apply_overrides(
        case,
        _overrides(
            set={"store": "cxl", "tp": "2", "batch_invariant": "true"},
            vllm_args=["--enforce-eager"],
            kv_extra={"maru_read_hints": "true", "y": '{"r": 3}'},
            env={"A": "1"},
            server_args=["--x"],
        ),
    )
    assert out.store == "cxl"
    assert out.tp == 2
    assert out.batch_invariant is True
    assert out.vllm_args == ("--a", "--enforce-eager")
    assert out.kv_extra == {"x": 1, "y": {"p": 1, "r": 3}, "maru_read_hints": True}
    assert out.env == {"A": "1"}
    assert out.server_args == ("--x",)


def test_overrides_are_validated(tmp_path):
    f = _write(tmp_path / "c.yaml", BASE)
    case = load_cases([f])[0]["parent"]
    with pytest.raises(CaseError, match="--port"):
        apply_overrides(case, _overrides(vllm_args=["--port=1"]))
    with pytest.raises(CaseError, match="nope"):
        apply_overrides(case, _overrides(set={"nope": "1"}))


def test_select_fnmatch(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        """\
cases:
  - name: qwen3-0.6b
    model: m
    store: dram
    matrix: {store: [dram, cxl], tp: [1, 2]}
""",
    )
    cases, _ = load_cases([f])
    assert [c.name for c in select(cases, ["qwen3-0.6b/*/tp1"])] == [
        "qwen3-0.6b/dram/tp1",
        "qwen3-0.6b/cxl/tp1",
    ]
    assert len(select(cases, [])) == 4
    with pytest.raises(CaseError, match="nothing"):
        select(cases, ["nope*"])


def test_site_merge(tmp_path):
    a = _write(tmp_path / "a.yaml", "site: {dax_path: /dev/dax0.0, rm_address: x}\n")
    b = _write(tmp_path / "b.yaml", "site: {rm_address: y}\ncases: []\n")
    _, site = load_cases([a, b])
    assert site == {"dax_path": "/dev/dax0.0", "rm_address": "y"}


CELLS = """\
cases:
  - name: m
    model: m
    store: dram
    vllm_args: ["--a"]
    matrix: {store: [dram, remote_dram], tp: [1, 2]}
    cells:
      "*/tp1": {gpu_storage: {page_size: 32MiB}}
      "*/tp2": {gpu_storage: {page_size: 16MiB}, vllm_args: ["--b"]}
      "remote_*/tp2": {gpu_storage: {budgets: {credit_total_max_bytes: 1GiB}}}
"""


def test_matrix_cells_override(tmp_path):
    cases, _ = load_cases([_write(tmp_path / "c.yaml", CELLS)])
    assert cases["m/dram/tp1"].gpu_storage == {"page_size": "32MiB"}
    assert cases["m/dram/tp1"].vllm_args == ("--a",)
    assert cases["m/dram/tp2"].gpu_storage == {"page_size": "16MiB"}
    assert cases["m/dram/tp2"].vllm_args == ("--a", "--b")
    assert cases["m/remote_dram/tp2"].gpu_storage == {
        "page_size": "16MiB",
        "budgets": {"credit_total_max_bytes": "1GiB"},
    }


def test_cells_not_inherited_by_extends(tmp_path):
    text = CELLS + "  - {name: opt, extends: m}\n"
    cases, _ = load_cases([_write(tmp_path / "c.yaml", text)])
    assert cases["opt"].gpu_storage == {}


def test_cells_without_matrix_rejected(tmp_path):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, cells: {'*': {tp: 2}}}\n",
    )
    with pytest.raises(CaseError, match="cells"):
        load_cases([f])


@pytest.mark.parametrize("key", ["name", "matrix", "extends", "store", "tp", "nope"])
def test_cells_bad_override_key_rejected(tmp_path, key):
    f = _write(
        tmp_path / "c.yaml",
        "cases:\n  - {name: a, model: m, store: dram, matrix: {tp: [1]}, "
        f"cells: {{'*': {{{key}: x}}}}}}\n",
    )
    with pytest.raises(CaseError, match="cells"):
        load_cases([f])
