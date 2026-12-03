# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""hostssd: read hints for a memory node's file pool, served by the page cache.

A Maru region extension (entry point ``hostssd`` in ``maru.region_extensions``)
for the ``file`` store. Each read hint becomes page-cache fills of its ranges,
done by the kernel from the SSD, in the order the requests arrived; a promoted
request's ranges go first and an ended request's remaining ranges are dropped.
"""

from .extension import Config, HostSsdExtension, create_extension

__all__ = ["Config", "HostSsdExtension", "create_extension"]
