# SPDX-License-Identifier: Apache-2.0
"""Check that docs and vLLM connector logs use the current load-mode names."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

# Deprecated knob names users may still pass; they keep their spelling.
ALLOWED_TOKENS = ("maru_enable_deferred_loading", "maru_enable_write_behind")

# The retired names of the two load modes, as docs and logs used them: "parked
# load", "deferred-load", "inline remote loads", "deferred retrieve" and "loads
# are parked". Words for a state or a timing ("a parked request", "deferred
# free") are not mode names and pass.
MODE_NAMES = (
    r"(?<![a-z])(?:parked|deferred|inline)[ _-](?:[a-z]+[ _-])?"
    r"(?:load(?:s|ed|ing|er)?|retriev(?:e|es|al))(?![a-z])"
    r"|(?<![a-z])loads? (?:are|is|were|was|get|gets) (?:parked|deferred)(?![a-z])"
)


@dataclass(frozen=True)
class Rule:
    name: str
    pattern: str
    paths: tuple[str, ...]


RULES: list[Rule] = [
    Rule(
        "async-load",
        MODE_NAMES,
        (
            "maru_vllm/**/*.py",
            "docs/source/api_reference/config.md",
            "docs/source/design_doc/node_storage_service.md",
            "docs/source/design_doc/read_hints.md",
            "docs/source/integration/*.md",
            "docs/source/getting_started/**/*.md",
            "examples/vllm/**/README.md",
        ),
    ),
]


def _strings(source: str) -> list[tuple[int, str]]:
    """The string literals of Python ``source``, with their line numbers.

    Logs, errors and thread names are strings. Names, comments and docstrings
    are for developers and are not checked.
    """
    tree = ast.parse(source)
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(
            node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
        )
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
        and isinstance(node.body[0].value.value, str)
    }
    return [
        (node.lineno, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in docstrings
    ]


def _checked_text(path: Path) -> list[tuple[int, str]]:
    """What readers see: every line of a doc, the strings of a Python file."""
    text = path.read_text()
    if path.suffix == ".py":
        return _strings(text)
    return list(enumerate(text.splitlines(), start=1))


def _find_retired_terms(rule: Rule) -> list[str]:
    pattern = re.compile(rule.pattern, re.IGNORECASE)
    files = sorted({p for glob in rule.paths for p in ROOT.glob(glob) if p.is_file()})
    found = []
    for path in files:
        if path.suffix != ".py" and pattern.search(path.name):
            found.append(str(path.relative_to(ROOT)))
        for number, text in _checked_text(path):
            for token in ALLOWED_TOKENS:
                text = text.replace(token, "")
            if pattern.search(text):
                found.append(f"{path.relative_to(ROOT)}:{number}: {text.strip()}")
    return found


def _rule(name: str) -> re.Pattern[str]:
    return re.compile(next(r for r in RULES if r.name == name).pattern, re.IGNORECASE)


@pytest.mark.parametrize(
    "text",
    [
        "Maru: TP=%d, so loads are parked (maru_async_load=true)",
        "Maru deferred load failed for req %s: %s",
        "Maru: %d inline load(s) without attention metadata; skipping",
        "maru-deferred-load",
        "Maru: deferred-loaded %d objects (%d chunks) for req %s",
        "Maru deferred retrieve returned %d infos for %d keys",
        "a failed inline load is reported after vLLM has scheduled",
        "A parked load waits for its KV",
        "Inline CXL retrieval failures",
        "Inline connector loads use the worker's reader",
    ],
)
def test_async_load_rule_catches_retired_mode_names(text: str) -> None:
    assert _rule("async-load").search(text)


@pytest.mark.parametrize(
    "text",
    [
        "sparkline",
        "DSpark drafter",
        "an inline scale",
        "inline quantization scales",
        "pins released inline by a request",
        "A parked request",
        "the scheduler parked the request in WAITING_FOR_REMOTE_KVS",
        "deferred free",
        "deferred freeing",
        "Maru: async load of %d chunks in %d batch(es)",
    ],
)
def test_async_load_rule_leaves_other_words_alone(text: str) -> None:
    assert not _rule("async-load").search(text)


def test_python_files_are_checked_only_in_their_strings() -> None:
    source = (
        '"""A deferred load."""\n'
        "# a parked load\n"
        "parked_load = 1\n"
        'logger.info("Maru: " "deferred load of %d chunks", 3)\n'
    )
    assert _strings(source) == [(4, "Maru: deferred load of %d chunks")]


@pytest.mark.parametrize("rule", RULES, ids=lambda r: r.name)
def test_no_retired_term(rule: Rule) -> None:
    assert rule.paths and any(any(ROOT.glob(g)) for g in rule.paths)
    assert _find_retired_terms(rule) == []
