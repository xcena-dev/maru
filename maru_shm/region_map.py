# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Shared mappings of node regions held in the Resource Manager."""

import mmap
import os

from .ipc import GetAccessResp
from .types import MaruHandle


def map_node_region(access: GetAccessResp, handle: MaruHandle) -> mmap.mmap:
    """Map a held region read-write, consuming any fd in the access reply."""
    fd = access.map_fd
    if fd is None:
        fd = os.open(access.dax_path, os.O_RDWR)
        offset = handle.offset
    else:
        access.map_fd = None
        offset = 0
    try:
        return mmap.mmap(
            fd,
            handle.length,
            flags=mmap.MAP_SHARED,
            prot=mmap.PROT_READ | mmap.PROT_WRITE,
            offset=offset,
        )
    finally:
        os.close(fd)
