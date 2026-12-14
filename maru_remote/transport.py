# SPDX-License-Identifier: Apache-2.0
"""Thin NIXL wrapper: register host memory, exchange metadata, batch READ/WRITE.

A memory node's memory node registers mapped CXL regions; a worker registers
its host staging buffer. Metadata bytes travel in memory node replies, not
through NIXL's own side channels, so the transport never opens sockets.

A timed-out transfer or failed cancellation can leave the NIC accessing its
buffers. :class:`TransferTimeout` and :class:`TransferUncertainError` carry a
:class:`PendingTransfer` so the caller can retain those buffers until
:meth:`PendingTransfer.poll` confirms handle release.

:meth:`NixlTransport.post` starts a transfer without waiting; its owner polls
:meth:`PendingTransfer.poll_state`. Only ``DONE`` ends a transfer: one
released in ``ERR`` may still have bytes in the network.

The default NIXL agent runs without its progress thread. A worker data path
injects a native adapter with progress enabled and a 1 ms event-wait fallback.
Transfer state queries still drive UCX on their caller. A memory node
issues no transfers and retains progress OFF, so it drives UCX while a worker
connects (``maru_remote.progress``).
"""

from __future__ import annotations

import ctypes
import logging
import threading
import time
from collections.abc import Set
from contextlib import contextmanager
from enum import StrEnum
from typing import Any

logger = logging.getLogger(__name__)

_POLL_SLEEP_S = 0.0002
# What NIXL raises for a transfer whose peer is gone: its agent or
# registration ended, or NIXL invalidated the peer agent once its connection
# failed (its process died: the RC retries ran out)
REMOTE_DISCONNECT = "NIXL_ERR_REMOTE_DISCONNECT"
PEER_INVALIDATED = "NIXL_ERR_NOT_FOUND"


def buffer_address(buf: Any) -> int:
    """Return the start address of a host buffer.

    Accepts memoryview, bytearray, numpy arrays and CPU torch tensors.

    Args:
        buf: The buffer object.

    Returns:
        The address of the first byte.
    """
    if hasattr(buf, "data_ptr"):
        return int(buf.data_ptr())
    if hasattr(buf, "ctypes"):
        return int(buf.ctypes.data)
    return ctypes.addressof(ctypes.c_char.from_buffer(buf))


def _default_agent(agent_name: str, ucx_device: str) -> Any:
    """Create a real NIXL agent with only the UCX backend and no progress thread.

    Args:
        agent_name: Unique agent name.
        ucx_device: UCX device string (e.g. ``"mlx5_0:1"``); empty for default.

    Returns:
        A ``nixl_agent`` instance.

    Raises:
        ImportError: if NIXL is not installed (``pip install nixl``).
    """
    from nixl._api import nixl_agent, nixl_agent_config

    agent = nixl_agent(
        agent_name, nixl_agent_config(enable_prog_thread=False, backends=[])
    )
    params = {"ucx_devices": ucx_device} if ucx_device else {}
    agent.create_backend("UCX", params)
    return agent


class TransferState(StrEnum):
    """What one poll of a posted transfer found.

    ``ERR`` is no fence: the handle is released and the peer may be
    disconnected, but bytes can still land on both sides until the
    registrations they name end.
    """

    PENDING = "PENDING"  # handle held: running, unreadable, or unreleased
    DONE = "DONE"  # NIXL said DONE and released the handle: every byte moved
    ERR = "ERR"  # released without DONE: bytes may still land

    @property
    def released(self) -> bool:
        """Whether the handle is released (it no longer holds the peer)."""
        return self is not TransferState.PENDING

    @property
    def ended(self) -> bool:
        """Whether no byte of the transfer moves any more: ``DONE`` only."""
        return self is TransferState.DONE


class PendingTransfer:
    """A transfer whose handle and buffers have not been released."""

    def __init__(self, transport: NixlTransport, op: str, peer: str, handle: Any):
        """Wrap a NIXL transfer handle that was not released.

        Args:
            transport: The transport that created the handle.
            op: ``"READ"`` or ``"WRITE"``.
            peer: Peer name.
            handle: Handle from ``initialize_xfer``.
        """
        self.op = op
        self.peer = peer
        self._transport = transport
        self.handle = handle
        self.finished = False
        # True once NIXL reported DONE: every byte moved. A transfer released
        # in any other state (an error, or a state that could not be read)
        # may still have bytes in the network.
        self.completed = False
        # The posting thread polls the transfer itself until it hands the
        # handle over (a timeout or an unconfirmed failure); until then
        # poll() leaves the handle alone so it is never released under it.
        self.in_flight = True
        # Pools of one worker share the transport: two clients may poll the
        # same transfer, and its handle must be released once.
        self._poll_lock = threading.Lock()
        self._query_warned = False  # a failed state query is logged once

    def hand_over(self, finished: bool = False) -> None:
        """Called by the posting thread once it stops using the handle.

        Args:
            finished: Whether that thread already released the handle.
        """
        with self._poll_lock:
            self.in_flight = False
            self.finished = self.finished or finished

    def poll(self, release_disconnected: bool = False) -> bool:
        """Check whether the transfer has ended; release the handle if so.

        Args:
            release_disconnected: Take NIXL's errors for a gone peer
                (remote disconnect, invalidated peer agent) as an error end
                and release the handle (its pages stay with the caller as
                for any error end).

        Returns:
            True only after a terminal state and NIXL handle release.
            False while progress, state queries or cleanup are uncertain,
            including while the posting thread still polls it.
        """
        with self._poll_lock:
            if self.finished:
                return True
            if self.in_flight:
                return False
            try:
                state = self._transport.check_state(self.handle)
            except Exception as exc:
                text = str(exc)
                if release_disconnected and (
                    REMOTE_DISCONNECT in text or PEER_INVALIDATED in text
                ):
                    state = "ERR"
                else:
                    if not self._query_warned:
                        self._query_warned = True
                        logger.warning(
                            "NIXL %s to %s: state check failed: %s",
                            self.op,
                            self.peer,
                            exc,
                        )
                    # Releasing an active NIXL handle can succeed while its
                    # RMA still touches memory. A failed query is no
                    # completion proof.
                    return False
            if state == "PROC":
                return False
            if state == "DONE":
                self.completed = True
            else:
                # As for a transfer that fails while its thread waits: the
                # connection is suspect, and the peer is connected anew.
                self._transport.mark_failed(self.peer)
            self.finished = self._transport.release_handle(
                self.op, self.peer, self.handle
            )
            return self.finished

    def poll_state(self, release_disconnected: bool = False) -> TransferState:
        """Poll once and distinguish handle release from DONE.

        Returns:
            ``DONE`` once NIXL reported DONE and the handle is released;
            ``ERR`` once the handle is released in any other terminal state;
            ``PENDING`` otherwise. Only ``DONE`` ends the transfer.
        """
        if not self.poll(release_disconnected):
            return TransferState.PENDING
        return TransferState.DONE if self.completed else TransferState.ERR


class TransferUncertainError(RuntimeError):
    """A transfer failed without confirmed cancellation; keep its buffers."""

    def __init__(self, message: str, pending: PendingTransfer):
        """Keep the unreleased handle available for polling and cleanup."""
        super().__init__(message)
        self.pending = pending


class TransferTimeout(TimeoutError):  # noqa: N818 (mirrors TimeoutError)
    """A transfer missed its deadline; ``pending`` still owns its buffers."""

    def __init__(self, message: str, pending: PendingTransfer):
        """Create the error.

        Args:
            message: Human-readable description.
            pending: The unreleased transfer.
        """
        super().__init__(message)
        self.pending = pending


class NixlTransport:
    """One NIXL agent with UCX only, exposing byte-range READ/WRITE.

    The agent is created without internal locking, so every call into it
    holds one lock. A transfer takes the lock for each agent call and drops
    it while sleeping between completion polls, so a WRITE can be posted
    while a READ from another thread is still in flight.
    """

    def __init__(
        self, agent_name: str, *, ucx_device: str = "", agent: Any | None = None
    ) -> None:
        """Create the transport.

        Args:
            agent_name: Unique agent name.
            ucx_device: UCX device string; empty for the UCX default.
            agent: Pre-built agent (tests inject a fake); a real one is
                created when omitted.
        """
        if agent is None:
            agent = _default_agent(agent_name, ucx_device)
        elif ucx_device:
            agent.create_backend("UCX", {"ucx_devices": ucx_device})
        self._agent = agent
        self._registrations: list[Any] = []
        self._peers: set[str] = set()
        # Peers a transfer to ended in an error (their connection is in
        # the error state); a timeout is left to the isolation of its pages
        self._tainted: set[str] = set()
        self._pending: dict[int, PendingTransfer] = {}
        self._lock = threading.Lock()
        self._released = threading.Condition(self._lock)

    def register(self, addr: int, nbytes: int, tag: str = "") -> Any:
        """Register ``[addr, addr+nbytes)`` as DRAM.

        Args:
            addr: Start address.
            nbytes: Length in bytes.
            tag: Optional label.

        Returns:
            A handle for :meth:`deregister`.

        Raises:
            RuntimeError: if NIXL refuses the registration.
        """
        with self._lock:
            reg = self._agent.register_memory([(addr, nbytes, 0, tag)], "DRAM")
            if reg is None:
                raise RuntimeError(f"NIXL refused to register {addr:#x}+{nbytes}")
            self._registrations.append(reg)
        return reg

    def deregister(self, handle: Any) -> None:
        """Undo :meth:`register`.

        Args:
            handle: Value returned by :meth:`register`.
        """
        with self._lock:
            self._agent.deregister_memory(handle)
            self._registrations.remove(handle)

    def metadata(self) -> bytes:
        """Return current agent metadata (connection info + registered regions)."""
        with self._lock:
            return bytes(self._agent.get_agent_metadata())

    def partial_metadata(self, registration: Any) -> bytes:
        """Metadata naming one registration only, with connection info.

        A peer that loads it can reach this registration and nothing else
        this agent registered; loading it into a peer that already knows this
        agent adds the range to what it knows.

        Args:
            registration: Value returned by :meth:`register`.

        Returns:
            Metadata bytes for the peer's :meth:`add_peer`.
        """
        with self._lock:
            return bytes(
                self._agent.get_partial_agent_metadata(registration, inc_conn_info=True)
            )

    def add_peer(
        self,
        md: bytes,
        *,
        peer: str | None = None,
        timeout_s: float = 0.0,
    ) -> str:
        """Load metadata after the affected peer's transfers have ended.

        NIXL can discard all metadata of a peer when adding a registration
        fails. Its active requests then report an error before their RMA
        ends, so metadata updates wait for every existing handle of that
        peer. Checking the handles and loading metadata hold the same lock
        that creates new transfers. Waiting releases it so those transfers
        can finish.

        Args:
            md: Metadata bytes from the peer's :meth:`metadata`.
            peer: Name already loaded for these metadata, if known. When
                omitted, wait for all peers: the blob's name is opaque here.
            timeout_s: Maximum wait for existing handles, in seconds.

        Returns:
            The peer name as ``str``.

        Raises:
            RuntimeError: if handles remain at the deadline, or the known
                peer failed while waiting; no metadata is loaded then.
            Exception: if NIXL refuses the metadata after handles have ended.
        """
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            with self._lock:
                pending = [
                    p for p in self._pending.values() if peer is None or p.peer == peer
                ]
                if not pending:
                    if peer in self._tainted:
                        raise RuntimeError(
                            f"NIXL peer {peer} failed before metadata load"
                        )
                    name = self._agent.add_remote_agent(md)
                    name = name.decode() if isinstance(name, bytes) else str(name)
                    self._peers.add(name)
                    return name
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"NIXL {peer or 'peers'} still has unreleased transfers; "
                    "metadata was not loaded"
                )
            for transfer in pending:
                transfer.poll()
            time.sleep(min(_POLL_SLEEP_S, max(0.0, deadline - time.monotonic())))

    def add_range(
        self, name: str, metadata: bytes, *, wait_s: float | None = None
    ) -> bool:
        """Install one partial registration when the peer has no active handles."""
        if not self._lock.acquire(wait_s is not None):
            return False
        try:
            while pending := next(
                (p for p in self._pending.values() if p.peer == name), None
            ):
                if wait_s is None or not self._released.wait_for(
                    lambda: id(pending.handle) not in self._pending, wait_s
                ):
                    return False
            if name in self._tainted:
                raise RuntimeError("peer is unavailable")
            try:
                actual = self._agent.add_remote_agent(metadata)
                if (
                    actual.decode() if isinstance(actual, bytes) else str(actual)
                ) != name:
                    raise ValueError("agent name mismatch")
            except Exception:
                self._tainted.add(name)
                raise
            self._peers.add(name)
            return True
        finally:
            self._lock.release()

    def remove_peer(self, name: str) -> None:
        """Forget a peer.

        Args:
            name: Peer name returned by :meth:`add_peer`.
        """
        with self._lock:
            if any(p.peer == name for p in self._pending.values()):
                raise RuntimeError(f"NIXL peer {name} still has unreleased transfers")
            self._remove_remote_agent(name)
            self._peers.discard(name)
            self._tainted.discard(name)

    def _remove_remote_agent(self, name: str) -> None:
        """Caller holds the lock. A peer NIXL invalidated (its connection
        failed) is gone already."""
        try:
            self._agent.remove_remote_agent(name)
        except Exception as exc:
            if PEER_INVALIDATED not in str(exc):
                raise

    def has_peer(self, name: str) -> bool:
        """Whether a peer is loaded (added by :meth:`add_peer`, not removed)."""
        with self._lock:
            return name in self._peers

    def peer_metadata_matches(self, present: Set[str], absent: Set[str]) -> bool:
        """Check the recorded peers and NIXL registrations after a failed update."""
        with self._lock:
            check = self._agent.check_remote_metadata
            return (
                self._peers == present
                and all(check(name) for name in present)
                and not any(check(name) for name in absent)
            )

    def peer_ready_hint(self, name: str) -> bool:
        """Refresh hint. Posting rechecks both sets under the transport lock."""
        return name in self._peers and name not in self._tainted

    def peer_usable(self, name: str) -> bool:
        """Whether NIXL's connection to a loaded peer has not failed.

        UCX fails a connection on its own when the peer stops answering, and
        NIXL then closes it but keeps it in the peer; loading the peer's
        metadata again crashes the process. A peer a transfer to ended in an
        error is unusable. Otherwise an empty notification tells the two states apart
        without touching a closed connection: NIXL refuses to send it then.
        The answer holds for the moment of the check; UCX may fail the
        connection right after it. The peer drops the notifications with
        :meth:`discard_notifs`.

        Args:
            name: Peer name returned by :meth:`add_peer`.

        Returns:
            False if a transfer to the peer ended in an error or NIXL refused
            to send to it.
        """
        with self._lock:
            if name in self._tainted:
                return False
            try:
                self._agent.send_notif(name, b"")
            except Exception:
                return False
        return True

    def announce(self, name: str) -> bool:
        """Send a peer an empty notification once its metadata is loaded.

        The notification travels over the connection that loading the peer
        sets up, so it reaches a memory node once that connection is
        complete; the memory node drives UCX until then
        (``maru_remote.progress``).

        Args:
            name: Peer name returned by :meth:`add_peer`.

        Returns:
            False if NIXL refused to send it (the connection failed).
        """
        with self._lock:
            try:
                self._agent.send_notif(name, b"")
            except Exception:
                return False
        return True

    def take_notifs(self) -> dict[str, list[bytes]]:
        """Drive UCX once and return the notifications peers sent since.

        Returns:
            Peer name -> messages it sent.
        """
        with self._lock:
            notifs = self._agent.get_new_notifs()
        return {
            (k.decode() if isinstance(k, bytes) else str(k)): list(v)
            for k, v in notifs.items()
        }

    def discard_notifs(self) -> None:
        """Drop the notifications peers sent (their :meth:`peer_usable` checks)."""
        self.take_notifs()

    def pending_peers(self) -> set[str]:
        """Peers that still have a transfer whose handle is not released."""
        with self._lock:
            return {p.peer for p in self._pending.values() if not p.finished}

    def disconnect(self, name: str) -> bool:
        """Drop the connection to a peer, as after a transfer error.

        A reliable connection that saw an error fails every later transfer;
        removing the peer lets the next :meth:`add_peer` connect anew.
        The peer and its remote keys stay while any transfer still owns a
        handle, including one another thread still polls. Invalidating that
        metadata can make NIXL report ERR while an RMA continues writing.

        Args:
            name: Peer name returned by :meth:`add_peer`.

        Returns:
            True if the peer is gone; False while transfers remain or NIXL
            refused to remove it.
        """
        with self._lock:
            pending = [p for p in self._pending.values() if p.peer == name]
        for p in pending:
            p.poll()  # releases the handle if NIXL lets it go now
        try:
            with self._lock:
                if any(p.peer == name for p in self._pending.values()):
                    # Invalidating metadata while a transfer is active also
                    # destroys its rkeys and makes NIXL report ERR before the
                    # RMA has ended. Keep the peer until every transfer ends.
                    return False
                self._remove_remote_agent(name)
                self._peers.discard(name)
                self._tainted.discard(name)
        except Exception as exc:
            logger.error("closing the NIXL connection to %s failed: %s", name, exc)
            return False
        return True

    @contextmanager
    def post_lock(self, deadline):
        """Serialize posting until the transfer deadline."""
        acquired = self._lock.acquire(timeout=max(0.0, deadline - time.monotonic()))
        try:
            yield acquired
        finally:
            if acquired:
                self._lock.release()

    def post_nowait(self, op, peer, pairs, *, timeout_s=30.0):
        """Post without waiting for completion. Return None on lock timeout."""
        with self.post_lock(time.monotonic() + timeout_s) as acquired:
            return self.post_locked(op, peer, pairs) if acquired else None

    def post_locked(self, op, peer, pairs):
        """Submit the address pairs while holding the post lock."""
        pending = None
        try:
            if peer not in self._peers or peer in self._tainted:
                raise RuntimeError("RDMA peer is unavailable")
            local = self._agent.get_xfer_descs(
                [(la, n, 0) for la, _, n in pairs], "DRAM"
            )
            remote = self._agent.get_xfer_descs(
                [(ra, n, 0) for _, ra, n in pairs], "DRAM"
            )
            handle = self._agent.initialize_xfer(op, local, remote, peer)
            pending = PendingTransfer(self, op, peer, handle)
            pending.in_flight = False
            self._pending[id(handle)] = pending
            pending.direct_state = self._agent.transfer(handle)
            pending.completed = pending.direct_state == "DONE"
            return pending
        except BaseException as exc:
            if pending is not None:
                pending.direct_state = None
                exc.pending_transfer = pending
            raise

    def poll_nowait(self, pending):
        """Observe completion and release a handle with one lock attempt each."""
        if not self._lock.acquire(False):
            return False
        locked = False
        try:
            locked = pending._poll_lock.acquire(False)
            if not locked:
                return False
            if pending.finished:
                return True
            if pending.in_flight:
                return False
            state = getattr(pending, "direct_state", None)
            try:
                if state not in ("DONE", "ERR"):
                    state = self._agent.check_xfer_state(pending.handle)
                    pending.direct_state = state
                if state == "PROC":
                    return False
                if state == "DONE":
                    pending.completed = True
                else:
                    self._tainted.add(pending.peer)
                self._agent.release_xfer_handle(pending.handle)
            except Exception:
                return False
            pending.finished = True
            self._pending.pop(id(pending.handle), None)
            self._released.notify_all()
            return True
        finally:
            if locked:
                pending._poll_lock.release()
            self._lock.release()

    def read(
        self,
        peer: str,
        pairs: list[tuple[int, int, int]],
        *,
        timeout_s: float = 30.0,
    ) -> float:
        """RDMA READ each ``(local, remote, nbytes)`` pair in one request.

        Args:
            peer: Peer name.
            pairs: ``(local_addr, remote_addr, nbytes)`` tuples.
            timeout_s: Completion deadline in seconds.

        Returns:
            Seconds spent transferring.

        Raises:
            TransferTimeout: if the transfer does not finish in time; the
                caller must retain buffers until ``exc.pending.poll()`` succeeds.
            TransferUncertainError: if completion or cleanup fails and handle
                release cannot be confirmed; retain buffers as for timeout.
            RuntimeError: if the transfer ends in an error state.
        """
        return self._xfer("READ", peer, pairs, timeout_s)

    def write(
        self,
        peer: str,
        pairs: list[tuple[int, int, int]],
        *,
        timeout_s: float = 30.0,
    ) -> float:
        """RDMA WRITE each ``(local, remote, nbytes)`` pair in one request.

        Args:
            peer: Peer name.
            pairs: ``(local_addr, remote_addr, nbytes)`` tuples.
            timeout_s: Completion deadline in seconds.

        Returns:
            Seconds spent transferring.

        Raises:
            TransferTimeout: if the transfer does not finish in time; the
                caller must retain buffers until ``exc.pending.poll()`` succeeds.
            TransferUncertainError: if completion or cleanup fails and handle
                release cannot be confirmed; retain buffers as for timeout.
            RuntimeError: if the transfer ends in an error state.
        """
        return self._xfer("WRITE", peer, pairs, timeout_s)

    def post(
        self, op: str, peer: str, pairs: list[tuple[int, int, int]]
    ) -> PendingTransfer:
        """Post one batched READ or WRITE and return without waiting.

        Each remote range resolves to the key loaded with the peer's
        metadata; local ranges must be registered here. The returned transfer
        owns its handle, and holds the peer (no :meth:`disconnect`,
        :meth:`close` or metadata load for it), until
        :meth:`PendingTransfer.poll_state` leaves ``PENDING``.

        Args:
            op: ``"READ"`` (remote to local) or ``"WRITE"`` (local to remote).
            peer: Peer name returned by :meth:`add_peer`.
            pairs: ``(local_addr, remote_addr, nbytes)`` tuples.

        Returns:
            The transfer. A failed post still returns it: the request may
            have reached the NIC, so polling decides, and the peer is
            marked failed.

        Raises:
            ValueError: if ``op`` is unknown or ``pairs`` is empty.
            Exception: if NIXL refuses to create the request; nothing was
                posted.
            BaseException: an interrupt after the request exists is raised
                as is, with the transfer as ``pending_transfer``.
        """
        if op not in ("READ", "WRITE"):
            raise ValueError(f"unknown NIXL operation {op!r}")
        if not pairs:
            raise ValueError("a transfer needs at least one range")
        pending = self._prepare(op, peer, pairs)
        try:
            with self._lock:
                state = self._agent.transfer(pending.handle)
            if state == "DONE":
                pending.completed = True
            elif state == "ERR":
                self.mark_failed(peer)
            if state in ("DONE", "ERR"):
                released = self.release_handle(op, peer, pending.handle)
                pending.hand_over(finished=released)
        except Exception as exc:
            logger.warning("posting NIXL %s to %s failed: %s", op, peer, exc)
            self.mark_failed(peer)
        except BaseException as exc:
            exc.pending_transfer = pending  # type: ignore[attr-defined]
            raise
        finally:
            if pending.in_flight:
                pending.hand_over()  # polling takes it from here
        return pending

    def check_state(self, handle: Any) -> str:
        """Return the NIXL state string of a transfer handle.

        Args:
            handle: Handle from ``initialize_xfer``.

        Returns:
            ``"PROC"``, ``"DONE"`` or ``"ERR"``.
        """
        with self._lock:
            return str(self._agent.check_xfer_state(handle))

    def mark_failed(self, peer: str) -> None:
        """Note that a transfer to ``peer`` ended in an error.

        Args:
            peer: Peer name.
        """
        with self._lock:
            self._tainted.add(peer)

    def release_handle(self, op: str, peer: str, handle: Any) -> bool:
        """Release a transfer handle; False keeps its buffers owned.

        Args:
            op: ``"READ"`` or ``"WRITE"``.
            peer: Peer name.
            handle: Handle from ``initialize_xfer``.

        Returns:
            True if NIXL confirmed release, False if cleanup must be retried.
        """
        try:
            with self._lock:
                self._agent.release_xfer_handle(handle)
                self._pending.pop(id(handle), None)
                self._released.notify_all()
            return True
        except Exception as exc:
            logger.warning("releasing NIXL %s handle to %s failed: %s", op, peer, exc)
            return False

    def close(self) -> None:
        """Remove peers and deregister memory after all handles are released.

        Raises:
            RuntimeError: if transfers still own buffers.
            Exception: if NIXL cleanup fails. Keep the buffers alive and retry.
        """
        with self._lock:  # snapshot only; each call below takes the lock itself
            if self._pending:
                raise RuntimeError("NIXL transfers still own registered memory")
            peers = list(self._peers)
            registrations = list(self._registrations)
        for name in peers:
            self.remove_peer(name)
        for reg in registrations:
            self.deregister(reg)

    def _prepare(
        self, op: str, peer: str, pairs: list[tuple[int, int, int]]
    ) -> PendingTransfer:
        """Create the NIXL request and track it, still in the caller's hands."""
        with self._lock:
            local = self._agent.get_xfer_descs(
                [(la, n, 0) for la, _ra, n in pairs], "DRAM"
            )
            remote = self._agent.get_xfer_descs(
                [(ra, n, 0) for _la, ra, n in pairs], "DRAM"
            )
            handle = self._agent.initialize_xfer(op, local, remote, peer)
            pending = PendingTransfer(self, op, peer, handle)
            self._pending[id(handle)] = pending
        return pending

    def _xfer(
        self,
        op: str,
        peer: str,
        pairs: list[tuple[int, int, int]],
        timeout_s: float,
    ) -> float:
        """Run one batched transfer and poll it to completion.

        Args:
            op: ``"READ"`` or ``"WRITE"``.
            peer: Peer name.
            pairs: ``(local_addr, remote_addr, nbytes)`` tuples.
            timeout_s: Completion deadline in seconds.

        Returns:
            Seconds spent transferring.

        Raises:
            TransferTimeout: if the transfer does not finish in time.
            RuntimeError: if the transfer ends in an error state.
            BaseException: an interrupt while the transfer may run is raised
                as is, with the unfinished transfer as ``pending_transfer``.
        """
        if not pairs:
            return 0.0
        pending = self._prepare(op, peer, pairs)
        handle = pending.handle
        try:
            return self._run(op, peer, handle, pending, timeout_s)
        except BaseException as exc:
            if not isinstance(exc, Exception) and not hasattr(exc, "pending_transfer"):
                exc.pending_transfer = pending  # interrupted: the caller keeps it
            raise
        finally:
            if pending.in_flight:
                # An interrupt anywhere after the handle exists: whoever
                # polls the transfer later may release it.
                pending.hand_over()

    def _run(
        self,
        op: str,
        peer: str,
        handle: Any,
        pending: PendingTransfer,
        timeout_s: float,
    ) -> float:
        """Post a transfer and poll it to completion (see :meth:`_xfer`)."""
        t0 = time.perf_counter()
        state = None
        try:
            with self._lock:
                state = self._agent.transfer(handle)
            deadline = t0 + timeout_s
            while state == "PROC":
                if time.perf_counter() > deadline:
                    raise TransferTimeout(
                        f"NIXL {op} to {peer} exceeded {timeout_s}s",
                        pending,
                    )
                time.sleep(_POLL_SLEEP_S)  # lock released: other threads may post
                with self._lock:
                    state = self._agent.check_xfer_state(handle)
            if state != "DONE":
                raise RuntimeError(f"NIXL {op} to {peer} ended in state {state}")
            pending.completed = True
        except TransferTimeout:
            pending.hand_over()
            raise
        except Exception as exc:
            with self._lock:
                self._tainted.add(peer)
            # Only a confirmed terminal state permits releasing the handle.
            # A post/query exception may leave a live RMA behind even when
            # release_xfer_handle would return success.
            released = state == "ERR" and self.release_handle(op, peer, handle)
            pending.hand_over(finished=released)
            if not released:
                raise TransferUncertainError(
                    f"NIXL {op} to {peer} failed without confirmed cancellation",
                    pending,
                ) from exc
            raise
        except BaseException as exc:
            # Interrupted (KeyboardInterrupt, SystemExit) while the transfer
            # may still run: hand it over unfinished, so close keeps the
            # memory registered, and tell the caller which transfer it was so
            # it keeps the buffers out of use.
            pending.hand_over()
            exc.pending_transfer = pending
            raise
        released = self.release_handle(op, peer, handle)
        pending.hand_over(finished=released)
        if not released:
            raise TransferUncertainError(
                f"NIXL {op} to {peer} completed but its handle is unreleased", pending
            )
        return time.perf_counter() - t0
