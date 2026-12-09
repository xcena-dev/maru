# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Send the probe requests of one case to a running vLLM server.

For each prompt (sent as token ids, so its length is exact): R1 misses and
Maru stores its KV; R2 hits vLLM's own prefix cache; after
``/reset_prefix_cache`` R3 can reuse KV only from Maru. Each request is
greedy, ignores EOS, generates a fixed number of tokens and returns the
top-5 logprobs keyed by token id. The prefix-cache counters are read before
and after each request.
"""

from __future__ import annotations

import json
import random
import re
import urllib.request
from typing import Any

from tests.e2e.kv.cases import Case
from tests.e2e.kv.judge import Hits, Output, PromptRun

MODEL = "m"  # --served-model-name the harness gives vLLM
_WORDS = (
    "cache tensor latency memory region layer block prefix token chunk store load "
    "server pool device stream kernel batch request engine worker shard"
).split()


def _http(url: str, body: Any = None, timeout: float = 900) -> Any:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        url,
        data=data,
        method="GET" if body is None else "POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode()
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _sum(name: str, text: str, labels: str = "") -> float:
    pattern = rf"^{re.escape(name)}\{{[^}}]*{labels}[^}}]*\}} ([0-9.eE+-]+)$"
    return sum(float(m.group(1)) for m in re.finditer(pattern, text, re.M))


def parse_metrics(text: str) -> dict[str, float]:
    """The prefix-cache counters of a /metrics page, summed over engines."""
    return {
        "prefix_cache_hits": _sum("vllm:prefix_cache_hits_total", text),
        "external_prefix_cache_hits": _sum(
            "vllm:external_prefix_cache_hits_total", text
        ),
        "transferred": _sum(
            "vllm:prompt_tokens_by_source_total",
            text,
            labels='source="external_kv_transfer"',
        ),
    }


def prompt_length(case: Case) -> int:
    """256 * chunks + 1: a hit stops short of the prompt's last token."""
    return 256 * case.probe.chunks + 1


def _prompt_ids(base: str, n: int, seed: str) -> list[int]:
    rng = random.Random(seed)
    lines: list[str] = []
    while True:
        words = " ".join(rng.choice(_WORDS) for _ in range(12))
        lines.append(f"Record {len(lines)}: {words}.")
        if len(lines) % 20 == 0:
            body = {"model": MODEL, "prompt": "\n".join(lines)}
            tokens = _http(f"{base}/tokenize", body)["tokens"]
            if len(tokens) >= n:
                return tokens[:n]


def _complete(base: str, ids: list[int], max_tokens: int) -> Output:
    r = _http(
        f"{base}/v1/completions",
        {
            "model": MODEL,
            "prompt": ids,
            "max_tokens": max_tokens,
            "min_tokens": max_tokens,
            "ignore_eos": True,
            "temperature": 0,
            "seed": 0,
            "logprobs": 5,
            "return_tokens_as_token_ids": True,
        },
    )
    lp = r["choices"][0]["logprobs"]
    return Output(
        tokens=list(lp["tokens"]),
        lps=[float(x) for x in lp["token_logprobs"]],
        top=[dict(sorted((t or {}).items())) for t in lp["top_logprobs"]],
    )


def _metrics(base: str) -> dict[str, float]:
    return parse_metrics(_http(f"{base}/metrics"))


def run_probe(base: str, case: Case, seed: str) -> list[PromptRun]:
    """R1, R2, reset, R3 for each of the case's prompts."""
    n = prompt_length(case)
    runs: list[PromptRun] = []
    for p in range(case.probe.prompts):
        ids = _prompt_ids(base, n, f"{seed}-{p}")
        outputs: dict[str, Output] = {}
        hits: dict[str, Hits] = {}
        for tag in ("R1", "R2", "R3"):
            if tag == "R3":
                _http(f"{base}/reset_prefix_cache", {})
            before = _metrics(base)
            outputs[tag] = _complete(base, ids, case.probe.max_tokens)
            after = _metrics(base)
            hits[tag] = Hits(
                local=int(after["prefix_cache_hits"] - before["prefix_cache_hits"]),
                maru=int(
                    after["external_prefix_cache_hits"]
                    - before["external_prefix_cache_hits"]
                ),
                transferred=int(after["transferred"] - before["transferred"]),
            )
        runs.append(PromptRun(prompt_tokens=n, outputs=outputs, hits=hits))
    return runs
