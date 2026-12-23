# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared mappings of held Resource Manager regions."""

import mmap
import os

from .ipc import GetAccessResp
from .types import MaruHandle


def map_node_region(access: GetAccessResp, handle: MaruHandle) -> mmap.mmap:
    """Map a held region read-write, consuming any fd in the access reply."""
    prot = mmap.PROT_READ | mmap.PROT_WRITE
    if access.map_fd is not None:
        return map_fd_region(access, handle, prot)
    fd = os.open(access.dax_path, os.O_RDWR)
    return _map_and_close(fd, handle.length, prot, handle.offset)


def map_fd_region(access: GetAccessResp, handle: MaruHandle, prot: int) -> mmap.mmap:
    """Consume a validated MAP_HOLD or NODE_HOLD fd, even if mapping fails."""
    fd = access.map_fd
    if fd is None:
        raise ValueError("Missing region fd")
    access.map_fd = None
    return _map_and_close(fd, handle.length, prot, 0)


def _map_and_close(fd: int, length: int, prot: int, offset: int) -> mmap.mmap:
    try:
        return mmap.mmap(fd, length, flags=mmap.MAP_SHARED, prot=prot, offset=offset)
    finally:
        os.close(fd)
