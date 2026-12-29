# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""One authenticated remote stream; callbacks receive a response or ConnectionError."""

from __future__ import annotations

import errno
import hmac
import logging
import os
import secrets
import selectors
import socket
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, wait
from typing import Any

from maru_common.node_protocol import (
    PeerClosedError,
    recv_frame,
    send_frame,
    send_frame_nowait,
    send_frame_until,
)
from maru_common.protocol import PROTOCOL_VERSION, MessageHeader
from maru_common.remote_protocol import (
    LEGACY_FRAME_VERSION,
    REMOTE_MESSAGE_CLASSES,
    HelloRequest,
    HelloResponse,
    RemoteMessageType,
)
from maru_common.serializer import RESPONSE_BIT, Serializer
from maru_common.storage_types import Status
from maru_remote.auth import NONCE_BYTES, prove, set_keepalive
from maru_remote.framing import parse_address
from maru_remote.framing import recv_frame as recv_proof
from maru_remote.framing import send_frame as send_proof

from .ports import ServerStopped

logger = logging.getLogger(__name__)
Reply = Callable[[Any], None]


_STOP_POLL_S = 0.05


class NotSentError(ConnectionError):
    """The stream had closed before the request: nothing of it was sent."""


def _startup_io[T](
    operation: Callable[[], T],
    interrupted: threading.Event | None,
    *,
    sock: socket.socket | None = None,
) -> T:
    """Give up a blocked lookup, or wake and join a blocked socket handshake."""
    if interrupted is None:
        return operation()
    if interrupted.is_set():
        raise ServerStopped()
    result: Future[T] = Future()

    def run():
        try:
            result.set_result(operation())
        except BaseException as exc:
            result.set_exception(exc)

    thread = threading.Thread(target=run, name="maru-remote-open", daemon=True)
    thread.start()
    while not interrupted.is_set():
        if wait((result,), timeout=_STOP_POLL_S).done and not interrupted.is_set():
            return result.result()
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        thread.join()
    # A libc lookup cannot be cancelled. Its thread only returns addresses.
    raise ServerStopped()


def _connect(
    address: tuple[str, int], timeout_s: float, interrupted: threading.Event | None
) -> socket.socket:
    """Try each resolved address, allowing the run to stop during a TCP connect."""
    if interrupted is None:
        return socket.create_connection(address, timeout_s)
    addresses = _startup_io(
        lambda: socket.getaddrinfo(*address, type=socket.SOCK_STREAM), interrupted
    )
    last_error = OSError("getaddrinfo returned no addresses")
    for family, kind, proto, _, endpoint in addresses:
        if interrupted.is_set():
            raise ServerStopped()
        try:
            sock = socket.socket(family, kind, proto)
        except OSError as exc:
            last_error = exc
            continue
        try:
            sock.setblocking(False)
            deadline = time.monotonic() + timeout_s
            error = sock.connect_ex(endpoint)
            if error in (errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EINTR):
                with selectors.DefaultSelector() as selector:
                    selector.register(sock, selectors.EVENT_WRITE)
                    while not interrupted.is_set():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("remote connect timed out")
                        if selector.select(min(remaining, _STOP_POLL_S)):
                            break
                    else:
                        raise ServerStopped()
                error = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            if error:
                raise OSError(error, os.strerror(error))
            sock.settimeout(timeout_s)
            return sock
        except OSError as exc:
            last_error = exc
            sock.close()
        except BaseException:
            sock.close()
            raise
    raise last_error


def _handshake(
    sock: socket.socket, key: bytes, hello: HelloRequest, deadline: float
) -> tuple[Serializer, HelloResponse]:
    set_keepalive(sock)
    challenge = recv_proof(sock)
    if challenge is None:
        raise PeerClosedError("connection closed before key challenge")
    nonce = challenge.get("nonce")
    if not isinstance(nonce, bytes) or len(nonce) != NONCE_BYTES:
        raise ConnectionError("missing remote key challenge")
    mine = secrets.token_bytes(NONCE_BYTES)
    sock.settimeout(max(0.001, deadline - time.monotonic()))
    send_proof(
        sock,
        {
            "op": "auth",
            "nonce": mine,
            "proof": prove(key, "handler", nonce),
            "frame_version": PROTOCOL_VERSION,
        },
    )
    reply = recv_proof(sock)
    if reply is None:
        raise PeerClosedError("connection closed before key proof")
    proof = reply.get("proof")
    if not isinstance(proof, bytes) or not hmac.compare_digest(
        proof, prove(key, "agent", mine)
    ):
        raise ConnectionError("remote key proof failed")
    peer_version = reply.get("frame_version", LEGACY_FRAME_VERSION)
    if type(peer_version) is not int:
        raise ConnectionError("invalid memory node frame protocol version")
    if peer_version != PROTOCOL_VERSION:
        raise ConnectionError(
            f"incompatible frame protocol version (GPU {PROTOCOL_VERSION}, "
            f"memory {peer_version})"
        )
    if not reply.get("ok"):
        raise ConnectionError("remote authentication refused")
    serializer = Serializer(REMOTE_MESSAGE_CLASSES)
    frame = serializer.encode(RemoteMessageType.HELLO, hello)
    sock.settimeout(max(0.001, deadline - time.monotonic()))
    send_frame(sock, frame)
    got = recv_frame(sock)
    if got is None:
        raise PeerClosedError("connection closed before HELLO")
    header, response = serializer.decode_response(got[0])
    if (
        header.sequence != MessageHeader.unpack(frame).sequence
        or header.msg_type != RemoteMessageType.HELLO | RESPONSE_BIT
    ):
        raise ConnectionError("unexpected HELLO response")
    return serializer, response


class RemoteConnection:
    """Seq-matched requests, without reconnects or op sequence bookkeeping.

    Callbacks run on the response reader (or the thread detecting failure)
    and must return promptly. A response timeout only removes its waiter.
    """

    def __init__(self, sock: socket.socket, serializer: Serializer):
        self._sock, self._serializer = sock, serializer
        self._send_lock = threading.Condition(threading.Lock())
        self._sending_tail = False
        self._lock = threading.Lock()
        self._pending: dict[int, tuple[int, Reply]] = {}
        # Seqs a close took over: their callers get its error
        self._lost: set[int] = set()
        self._closed = threading.Event()
        self.on_grant_ready = None
        self._on_close: list[Callable[[], None]] = []
        self._reader = threading.Thread(
            target=self._read_loop, name="maru-remote-client", daemon=True
        )
        self._reader.start()

    @classmethod
    def open(
        cls,
        address: str | tuple[str, int],
        key: bytes,
        hello: HelloRequest,
        timeout_s: float,
        *,
        interrupted: threading.Event | None = None,
    ) -> tuple[RemoteConnection, HelloResponse]:
        """Prove both keys and exchange HELLO; raise ServerStopped on interruption."""
        deadline = time.monotonic() + timeout_s
        endpoint = parse_address(address) if isinstance(address, str) else address
        sock = _connect(endpoint, timeout_s, interrupted)
        try:
            serializer, response = _startup_io(
                lambda: _handshake(sock, key, hello, deadline), interrupted, sock=sock
            )
            sock.settimeout(None)
            return cls(sock, serializer), response
        except BaseException:
            sock.close()
            raise

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    def _send_reliable(self, frame, deadline=None):
        """Keep the stream reserved while a full socket drains outside the lock."""
        if deadline is not None and time.monotonic() >= deadline:
            raise NotSentError("remote send timed out")
        sent = send_frame_nowait(self._sock, frame)
        if sent == len(frame):
            return
        self._sending_tail = True
        self._send_lock.release()
        try:
            if deadline is None:
                self._sock.sendall(memoryview(frame)[sent:])
            else:
                try:
                    send_frame_until(self._sock, frame, deadline, sent=sent)
                except TimeoutError as exc:
                    if not getattr(exc, "sent", 1):
                        raise NotSentError(str(exc)) from exc
                    raise
        finally:
            self._send_lock.acquire()
            self._sending_tail = False
            self._send_lock.notify_all()

    def submit(
        self,
        msg_type: int,
        request: Any,
        callback: Reply,
        *,
        deadline: float | None = None,
    ) -> int:
        """Answer the callback once. An expired send deadline also raises:
        NotSentError before any byte of the request went out, else TimeoutError."""
        frame = self._serializer.encode(msg_type, request)
        seq = MessageHeader.unpack(frame).sequence
        with self._lock:
            closed = self.closed
            if not closed:
                self._pending[seq] = (msg_type | RESPONSE_BIT, callback)
        if closed:
            self._reply(callback, NotSentError("remote connection is closed"))
            return seq

        wait = -1 if deadline is None else max(0.0, deadline - time.monotonic())
        acquired = self._send_lock.acquire(timeout=wait)
        try:
            if not acquired:
                raise NotSentError("remote send lock timed out")
            if self._sending_tail and not self._send_lock.wait_for(
                lambda: not self._sending_tail,
                None if deadline is None else max(0.0, deadline - time.monotonic()),
            ):
                raise NotSentError("remote send timed out")
            self._send_reliable(frame, deadline)
        except (OSError, ValueError) as exc:
            # The reader closes the stream and runs the callbacks.
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            if isinstance(exc, NotSentError) or (
                deadline is not None and isinstance(exc, TimeoutError)
            ):
                raise
        finally:
            if acquired:
                self._send_lock.release()
        return seq

    def try_submit(self, msg_type, make_request, callback, *, nowait=True):
        """Return an unsent status, or None when the pending callback owns the reply."""
        with self._send_lock:
            if self._sending_tail and not nowait:
                self._send_lock.wait_for(lambda: not self._sending_tail)
            if self.closed:
                return Status.REJECTED
            if self._sending_tail:
                return Status.BUSY
            request = make_request()
            if request is None:
                return Status.REJECTED
            frame = self._serializer.encode(msg_type, request)
            seq = MessageHeader.unpack(frame).sequence
            with self._lock:
                if self.closed:
                    return Status.REJECTED
                self._pending[seq] = msg_type | RESPONSE_BIT, callback
            try:
                if not nowait:
                    self._send_reliable(frame)
                    return None
                sent = send_frame_nowait(self._sock, frame)
                if sent == 0:
                    with self._lock:
                        return Status.BUSY if self._pending.pop(seq, None) else None
                if sent == len(frame):
                    return None
            except OSError:
                pass
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return None

    def call(self, msg_type: int, request: Any, timeout_s: float) -> Any:
        """Wait for one seq-matched response; raise on timeout or connection failure."""
        deadline = time.monotonic() + timeout_s
        answered = threading.Event()
        result: list[Any] = []

        def done(response: Any) -> None:
            result.append(response)
            answered.set()

        seq = self.submit(msg_type, request, done, deadline=deadline)
        if not answered.wait(deadline - time.monotonic()):
            with self._lock:
                timed_out = self._pending.pop(seq, None) is not None
                lost = seq in self._lost
            if timed_out:
                raise TimeoutError("remote request timed out")
            if lost:
                raise ConnectionError("remote connection closed")
            # The reader took the answer first: it settles this call
            answered.wait()
        response = result.pop()
        if isinstance(response, ConnectionError):
            # Its traceback holds this frame: neither may hold it then
            try:
                raise response
            finally:
                del response
        return response

    def on_close(self, callback: Callable[[], None]) -> None:
        """``callback`` once the stream ends, before the pending callbacks
        get their error (at once if it has ended)."""
        with self._lock:
            if not self.closed:
                self._on_close.append(callback)
                return
        self._closed_hook(callback)

    def close(self) -> None:
        """Close the stream and fail all pending callbacks exactly once."""
        self._fail(ConnectionError("remote connection closed"))
        if threading.current_thread() is not self._reader:
            self._reader.join(timeout=2)

    @staticmethod
    def _reply(callback: Reply, response: Any) -> None:
        try:
            callback(response)
        except Exception:
            logger.debug("remote callback failed", exc_info=True)

    @staticmethod
    def _closed_hook(hook: Callable[[], None]) -> None:
        try:
            hook()
        except Exception:
            logger.debug("remote close hook failed", exc_info=True)

    def _fail(self, error: ConnectionError) -> None:
        with self._lock:
            if self.closed:
                return
            self._closed.set()
            pending, self._pending = self._pending, {}
            self._lost = set(pending)
            closing, self._on_close = self._on_close, []
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._sock.close()
        for hook in closing:
            self._closed_hook(hook)
        for _, callback in pending.values():
            self._reply(callback, error)

    def _read_loop(self) -> None:
        try:
            while not self.closed:
                got = recv_frame(self._sock)
                if got is None:
                    raise ConnectionError("remote connection ended")
                header, response = self._serializer.decode_response(got[0])
                if (
                    header.sequence == 0
                    and header.msg_type == RemoteMessageType.GRANT_READY | RESPONSE_BIT
                ):
                    if self.on_grant_ready:
                        self.on_grant_ready(response)
                    continue
                with self._lock:
                    pending = self._pending.get(header.sequence)
                    if pending is not None:
                        if header.msg_type != pending[0]:
                            raise ConnectionError("remote response code mismatch")
                        del self._pending[header.sequence]
                if pending is not None:
                    self._reply(pending[1], response)
        except Exception as exc:
            self._fail(ConnectionError(str(exc)))
