# SPDX-License-Identifier: Apache-2.0
"""The file store: a memory node's pool in a file, served from the page cache."""

import dataclasses
import mmap
import os

import pytest

from maru_common.remote_protocol import RemoteHintRequest
from maru_common.storage_types import HintAction, ItemResult, PoolKind, Status
from maru_storage_service.config import NodeConfigError, parse_node_config
from maru_storage_service.config_fields import NotServableError
from maru_storage_service.drivers import file as file_driver
from maru_storage_service.drivers.file import (
    ODP_ENV,
    FilePoolError,
    check_odp,
    create_file_pool,
    odp_missing,
)
from maru_storage_service.node_run import check_servable
from tests.unit.ms_node_helpers import PAGE
from tests.unit.test_ms_region_extension import ExtensionEnv, FakeExtension


def raw_file_config(directory, **tier):
    return {
        "node_id": "mem",
        "server": "tcp://127.0.0.1:1",
        "page_size": PAGE,
        "tiers": [{"store": "file", "size": 16 * PAGE, "path": directory, **tier}],
    }


@pytest.fixture
def odp(monkeypatch):
    for name, value in ODP_ENV.items():
        monkeypatch.setenv(name, value)


def test_the_pool_file_is_allocated_unnamed_and_mapped_shared(tmp_path):
    pool = create_file_pool("mem", "e1", str(tmp_path), 10 * PAGE + 5, PAGE)
    try:
        assert pool.capacity == 10 * PAGE
        assert pool.info().kind == PoolKind.DRAM
        assert not os.path.exists(pool.path)  # the name goes, the space stays
        assert os.fstat(pool.fd).st_size == 10 * PAGE
        assert os.fstat(pool.fd).st_blocks * 512 >= 10 * PAGE  # fallocate
        assert pool.region.handle.to_dict() == {
            "store": "file",
            "pool_id": pool.pool_id,
            "path": pool.path,
            "length": 10 * PAGE,
        }
        assert pool.region.fd == pool.fd and not pool.claimed
        tier = file_driver.FileTier.__new__(file_driver.FileTier)
        view = tier.map_for_transfers(pool)
        view[PAGE : PAGE + 3] = b"abc"
        view.flush()
        assert os.pread(pool.fd, 3, PAGE) == b"abc"  # the mapping is the file
        assert bytes(view[0:8]) == b"\0" * 8
        view.close()
    finally:
        pool.close()


def test_keep_file_and_sparse_pools(tmp_path):
    pool = create_file_pool(
        "mem", "e2", str(tmp_path), 4 * PAGE, PAGE, keep_file=True, preallocate=False
    )
    try:
        assert os.path.exists(pool.path)
        assert os.fstat(pool.fd).st_blocks == 0
    finally:
        pool.close()
        os.unlink(pool.path)


def test_bad_pool_settings_are_refused(tmp_path):
    with pytest.raises(FilePoolError, match="not a directory"):
        create_file_pool("mem", "e", str(tmp_path / "missing"), 4 * PAGE, PAGE)
    with pytest.raises(FilePoolError, match="holds no page"):
        create_file_pool("mem", "e", str(tmp_path), PAGE - 1, PAGE)
    create_file_pool("mem", "same", str(tmp_path), PAGE, PAGE, keep_file=True).close()
    with pytest.raises(FilePoolError, match="cannot create"):
        create_file_pool("mem", "same", str(tmp_path), PAGE, PAGE)


def test_config_parses_round_trips_and_is_memory_only(tmp_path):
    from maru_storage_service.cli import config_to_dict

    raw = raw_file_config(str(tmp_path), keep_file=True)
    config = parse_node_config(raw, role="memory")
    tier = config.tiers[0]
    assert tier.store == "file" and tier.size == 16 * PAGE
    assert dict(tier.options) == {
        "path": str(tmp_path),
        "keep_file": True,
        "preallocate": True,
        "require_odp": True,
    }
    assert parse_node_config(config_to_dict(config), role="memory") == config
    with pytest.raises(NodeConfigError, match="role memory"):
        parse_node_config(raw, role="gpu")
    with pytest.raises(NodeConfigError, match="absolute path"):
        parse_node_config(raw_file_config("relative"), role="memory")
    raw["region_extension"] = {"name": "hostssd"}
    assert parse_node_config(raw, role="memory").region_extension.name == "hostssd"


def test_a_start_without_odp_is_refused(tmp_path, monkeypatch):
    for name in ODP_ENV:
        monkeypatch.delenv(name, raising=False)
    config = parse_node_config(raw_file_config(str(tmp_path)), role="memory")
    assert odp_missing() == list(ODP_ENV)
    with pytest.raises(NotServableError, match="on-demand paging"):
        check_servable(config)
    assert odp_missing({**ODP_ENV, "UCX_REG_NONBLOCK_MEM_TYPES": "cuda,host"}) == []
    relaxed = parse_node_config(
        raw_file_config(str(tmp_path), require_odp=False), role="memory"
    )
    check_odp(relaxed.tiers[0])
    for name, value in ODP_ENV.items():
        monkeypatch.setenv(name, value)
    check_servable(config)


class FileExtensionEnv(ExtensionEnv):
    """A memory node whose one store is a file pool, with an extension."""

    def __init__(self, monkeypatch, extension):
        super().__init__(monkeypatch, extension)
        os.makedirs(f"{self.directory}/pool")
        raw = raw_file_config(
            f"{self.directory}/pool", high_watermark=0.9, low_watermark=0.8
        )
        tier = parse_node_config(raw, role="memory").tiers[0]
        self.config = dataclasses.replace(
            self.config, tiers=(dataclasses.replace(tier, size=16 * PAGE),)
        )

    def start_file(self):
        self.node = self.start()
        self.parts, self.ops = self.node.role.parts, self.node.role.ops
        self.reader_node.heartbeat(
            memory_peer=(self.config.node_id, self.node.node_epoch)
        )
        return self.node


class FileExtension(FakeExtension):
    def validate_access(self, handle, access):
        assert handle["store"] == "file" and access.fd >= 0
        assert access.length == handle["length"]

    def mapped(self, handle, access, *, fresh):
        self.mapped_regions.append(handle["pool_id"])
        self.fresh[handle["pool_id"]] = fresh

    def retire(self, handle):
        self.retired.append(handle["pool_id"])
        return not self.hold


@pytest.fixture
def file_env(monkeypatch, odp):
    from tests.unit.remote_fakes import reset_fake_agents

    reset_fake_agents()
    envs = []

    def make():
        env = FileExtensionEnv(monkeypatch, FileExtension())
        envs.append(env)
        env.start_file()
        return env

    yield make
    for env in reversed(envs):
        env.close()
    reset_fake_agents()


def test_a_file_pool_serves_writes_reads_and_hints(file_env):
    env = file_env()
    tier = env.node.tier("file")
    pool = tier.pools[0]
    assert env.extension.mapped_regions == [pool.pool_id]
    assert env.extension.fresh == {pool.pool_id: True}
    _, hello = env.connect()
    assert hello.hint_actions == ["read_hint", "read_hint_end"]
    credit = env.reserve().credits[0]
    memory = env.parts._maps[credit.pool_id]
    memory[credit.offset : credit.offset + PAGE] = b"y" * PAGE
    assert env.write([credit]).items[0].result == ItemResult.ADDED
    assert env.lookup().result == ItemResult.HIT
    # The bytes the NIC wrote are the file's
    assert os.pread(pool.fd, PAGE, credit.offset) == b"y" * PAGE
    result = []
    env.node.role.hint(
        4, RemoteHintRequest(HintAction.READ_HINT, "r", [credit]), result.append
    )
    assert result.pop().status == Status.OK
    assert env.extension.hints[-1][2] == [
        {
            "handle": pool.region.handle.to_dict(),
            "offset": credit.offset,
            "length": credit.length,
        }
    ]


def test_closing_the_node_retires_and_closes_the_extension(file_env):
    env = file_env()
    pool_id = env.node.tier("file").pools[0].pool_id
    env.node.stop()
    assert env.extension.retired == [pool_id] and env.extension.closed


def test_a_file_pool_mapping_is_shared_with_the_kernel_cache(tmp_path):
    pool = create_file_pool("mem", "e3", str(tmp_path), 4 * PAGE, PAGE)
    try:
        a = mmap.mmap(pool.fd, pool.capacity, flags=mmap.MAP_SHARED)
        b = mmap.mmap(
            pool.fd, pool.capacity, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ
        )
        a[0:4] = b"kvkv"
        assert b[0:4] == b"kvkv"
        a.close()
        b.close()
    finally:
        pool.close()
