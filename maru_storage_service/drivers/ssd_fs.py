# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Identify the mount and NVMe controller backing an open file."""

import ctypes
import os
import re
import struct
from pathlib import Path

from .ssd_alignment import _AT_EMPTY_PATH, _LIBC, _mount_info


class SsdFsError(ValueError):
    pass


def check_device(device: Path, subsystems: Path) -> None:
    namespace = device.resolve(strict=True)
    if (namespace / "partition").exists():
        namespace = namespace.parent
    if not re.fullmatch(r"nvme\d+n\d+", namespace.name):
        raise SsdFsError(f"{namespace}: expected an NVMe namespace")
    for subsystem in subsystems.iterdir():
        controllers = [
            p for p in subsystem.iterdir() if re.fullmatch(r"nvme\d+", p.name)
        ]
        if namespace.parent not in (
            subsystem.resolve(),
            *(c.resolve(strict=True) for c in controllers),
        ):
            continue
        if len(controllers) == 1:
            transport = (controllers[0] / "transport").read_text().strip()
            if transport == "pcie":
                return
        raise SsdFsError(f"{namespace} via {subsystem}: expected one PCIe controller")
    raise SsdFsError(f"{namespace}: unknown NVMe subsystem")


def check_filesystem(fd: int) -> None:
    result = ctypes.create_string_buffer(256)
    if _LIBC.fstatfs(fd, result) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    mount = _mount_info(fd)
    kind = mount[0] if mount else None
    if ctypes.c_long.from_buffer(result).value != {
        "ext4": 0xEF53,
        "xfs": 0x58465342,
    }.get(kind):
        raise SsdFsError(f"SSD needs local ext4 or XFS, found {kind}")
    dev = os.fstat(fd).st_dev
    check_device(
        Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}"),
        Path("/sys/class/nvme-subsystem"),
    )


def birth_time(fd: int) -> int | str:
    result = ctypes.create_string_buffer(256)
    statx = getattr(_LIBC, "statx", None)
    if statx is None or statx(fd, b"", _AT_EMPTY_PATH, 0x800, result) != 0:
        return "-"
    if not struct.unpack_from("=I", result)[0] & 0x800:
        return "-"
    seconds, nanos = struct.unpack_from("=qI", result, 80)
    return seconds * 1_000_000_000 + nanos
