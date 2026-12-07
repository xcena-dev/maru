# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Linux memfd seal constants (include/uapi/linux/fcntl.h).

Some Python builds omit these names even on kernels that support the seals.
"""

import fcntl

F_ADD_SEALS = getattr(fcntl, "F_ADD_SEALS", 1033)
F_GET_SEALS = getattr(fcntl, "F_GET_SEALS", 1034)
# Shrink, grow and further seals: the size is fixed and stays fixed
SIZE_SEALS = (
    getattr(fcntl, "F_SEAL_SHRINK", 0x0002)
    | getattr(fcntl, "F_SEAL_GROW", 0x0004)
    | getattr(fcntl, "F_SEAL_SEAL", 0x0001)
)
