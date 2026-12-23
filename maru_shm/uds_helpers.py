# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Socket helper utilities.

Provides reliable read/write helpers over sockets.
"""

import array
import os
import socket


def read_full(sock: socket.socket, n: int) -> bytes:
    """Read exactly n bytes from socket.

    Args:
        sock: Connected socket.
        n: Number of bytes to read.

    Returns:
        Exactly n bytes.

    Raises:
        ConnectionResetError: If connection closed before n bytes received.
    """
    parts: list[bytes] = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionResetError("Connection closed before all data received")
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)


def close_fds(fds: list[int]) -> None:
    """Close every fd in ``fds``, ignoring ones already closed."""
    for fd in fds:
        try:
            os.close(fd)
        except OSError:
            pass


def read_full_with_fds(
    sock: socket.socket, n: int, max_fds: int = 1
) -> tuple[bytes, list[int]]:
    """Read exactly n bytes, and the fds (SCM_RIGHTS) that come with them.

    The caller owns the returned fds. Raises, with every received fd closed,
    ConnectionResetError if the connection closes early, or ConnectionError if
    the control data is truncated or the peer sent more than ``max_fds`` fds.
    """
    item = array.array("i").itemsize
    space = socket.CMSG_SPACE(max_fds * item)
    flags = getattr(socket, "MSG_CMSG_CLOEXEC", 0)
    parts: list[bytes] = []
    fds: list[int] = []
    remaining = n
    try:
        while remaining > 0:
            data, ancdata, msg_flags, _ = sock.recvmsg(remaining, space, flags)
            for level, kind, cdata in ancdata:
                if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                    got = array.array("i")
                    got.frombytes(cdata[: len(cdata) - len(cdata) % item])
                    fds.extend(got)
                    if not flags:
                        for fd in got:
                            os.set_inheritable(fd, False)
            if msg_flags & socket.MSG_CTRUNC:
                raise ConnectionError(
                    "file descriptor data was truncated: the peer may have sent "
                    "too many file descriptors or this process may have reached "
                    "its open-file limit"
                )
            if len(fds) > max_fds:
                raise ConnectionError(
                    "the peer sent more file descriptors than expected"
                )
            if not data:
                raise ConnectionResetError("Connection closed before all data received")
            parts.append(data)
            remaining -= len(data)
    except BaseException:
        close_fds(fds)
        raise
    return b"".join(parts), fds


def write_full(sock: socket.socket, data: bytes) -> None:
    """Write all bytes to socket.

    Args:
        sock: Connected socket.
        data: Bytes to send.
    """
    sock.sendall(data)
