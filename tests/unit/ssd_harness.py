# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""CPU fixtures for SSD staging and storage."""

import os
import tempfile
from pathlib import Path

import pytest

from maru_storage_service.drivers import ssd, ssd_alignment
from maru_storage_service.ownership import NodeOwnership

PAGE = 4096
STAGING = 4 * PAGE


@pytest.fixture
def pool_file(monkeypatch):
    # Exercise file creation and locking; CPU tests use buffered header I/O.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        orig = os.open
        seen = []

        def buffered(name, flags, *args, **kwargs):
            if name in ("pool.data", "pool.data.init"):
                seen.append((name, flags))
                assert flags & os.O_DIRECT and flags & os.O_NOFOLLOW
                flags &= ~os.O_DIRECT
            return orig(name, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", buffered)
        monkeypatch.setattr(ssd, "check_filesystem", lambda fd: None)
        monkeypatch.setattr(
            ssd, "direct_alignment", lambda fd: ssd_alignment.DioAlignment(512, 512)
        )
        ownership = NodeOwnership(directory, "n")
        file = ssd.SsdFile(ownership)
        yield file, root, ownership, seen
        file.close()
        ownership.close()
