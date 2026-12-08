# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""The MaruKVConnector names that tests/e2e/kv/kvcheck.py reads.

kvcheck records the KV that Maru stores and loads by reading the connector's
internals. A rename there breaks the check only when someone runs it on a GPU;
these tests fail on the rename instead. They need torch and vLLM.
"""

import dataclasses
import inspect

import pytest

pytest.importorskip("torch")
pytest.importorskip("vllm")

from maru_vllm import connector, kv_groups  # noqa: E402
from tests.e2e.kv.kvcheck import CheckedMaruKVConnector  # noqa: E402


def _fields(cls) -> set[str]:
    return {f.name for f in dataclasses.fields(cls)}


def test_request_metadata_has_the_fields_kvcheck_reads():
    assert "requests" in _fields(connector.MaruConnectorMetadata)
    assert {
        "req_id",
        "token_ids",
        "block_ids",
        "group_block_ids",
        "is_store",
        "async_load",
        "num_computed_tokens",
        "num_scheduled_tokens",
        "num_matched_chunks",
        "load_start_token",
        "load_end_token",
    } <= _fields(connector.MaruReqMeta)


def test_kv_groups_have_the_fields_kvcheck_reads():
    assert {
        "group_id",
        "kind",
        "layer_names",
        "block_size",
        "state_bytes",
        "sliding_window",
    } <= _fields(kv_groups.KVGroup)
    assert {"group", "tensors"} <= _fields(kv_groups.GroupCache)


def test_worker_sets_the_attributes_kvcheck_reads():
    worker = inspect.getsource(connector.MaruWorkerConnector)
    for name in (
        "_block_size",
        "_kv_chunk_tokens",
        "_multi_group",
        "_group_caches",
        "_use_layerwise",
    ):
        assert f"self.{name}" in worker, name
    assert "self._worker = MaruWorkerConnector(" in inspect.getsource(
        connector.MaruKVConnector
    )


def test_kvcheck_hooks_override_connector_methods():
    for name in (
        "register_kv_caches",
        "start_load_kv",
        "get_finished",
        "wait_for_save",
    ):
        assert name in vars(CheckedMaruKVConnector), name
        assert callable(getattr(connector.MaruKVConnector, name)), name
    keys = connector._chunk_keys(list(range(32)), 16)
    assert len(keys) == 2 and keys[0] != keys[1]
