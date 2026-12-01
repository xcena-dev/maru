# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Explicit ownership of node read buffers."""

from typing import Protocol, runtime_checkable


@runtime_checkable
class ReadLease(Protocol):
    """Release the lease after the last read or GPU copy. Release is idempotent.

    Create tensors directly from ``view``. Never call release() on the view
    or on a view from another buffer exporter backed by it.
    """

    @property
    def view(self) -> memoryview: ...

    def release(self) -> None: ...
