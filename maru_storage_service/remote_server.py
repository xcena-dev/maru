# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""Authenticated memory-node control requests and operation replay."""

from __future__ import annotations

import collections
import itertools
import logging
import socket
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, Protocol

from maru_common.node_protocol import FrameHeaderError, recv_frame, send_frame
from maru_common.protocol import PROTOCOL_VERSION, MessageHeader
from maru_common.remote_protocol import (
    DEFAULT_WRITER_SETUP_TIMEOUT_S,
    LEDGER_CODES,
    LEGACY_FRAME_VERSION,
    OP_WINDOW_FULL,
    REMOTE_MESSAGE_CLASSES,
    REMOTE_WIRE_VERSION,
    AgentsResponse,
    CancelRequest,
    CancelResponse,
    GoodbyeResponse,
    GrantReady,
    HelloRefusal,
    HelloRequest,
    HelloResponse,
    PingResponse,
    ReaderExitResponse,
    RemoteHintResponse,
    RemoteMessageType,
    RemotePool,
    RemoteWriteDoneRequest,
    RemoteWriteDoneResponse,
    ReserveRequest,
    ReserveResponse,
    RoomLimit,
    StageAnswer,
    StageEnd,
    StageResponse,
    UnstageResponse,
    peer_origin,
)
from maru_common.serializer import (
    DecodedRequest,
    MessageDecodeError,
    Serializer,
    bounded_page,
    op_digest,
)
from maru_common.storage_types import (
    GRANT_PROGRESS_CAPABILITY,
    MAX_BATCH,
    MAX_POOLS_PER_NODE,
    POOL_GROWTH_CAPABILITY,
    POOL_RECLAIM_CAPABILITY,
    REMOTE_CAPABILITY,
    SSD_REMOTE_CAPABILITY,
    STAGED_STORE_CAPABILITY,
    WORKER_RDMA_CAPABILITY,
    HintAction,
    ItemOutcome,
    ItemResult,
    Location,
    OpRef,
    Status,
)
from maru_remote.auth import (
    AUTH_TIMEOUT_S,
    MAX_CONNECTIONS,
    MAX_PER_SOURCE,
    NONCE_BYTES,
    ConnectionAuth,
    connection_limit,
    set_keepalive,
)
from maru_remote.framing import parse_address
from maru_remote.framing import recv_frame as recv_proof
from maru_remote.framing import send_frame as send_proof
from maru_remote.progress import ConnectProgress

from .op_ledger import LedgerEntry, OpLedger, Verdict

logger = logging.getLogger(__name__)
_JOIN_TIMEOUT_S = 2.0
# Cleanup lanes may wait for writer revocations already running
_DRAIN_TIMEOUT_S = DEFAULT_WRITER_SETUP_TIMEOUT_S
_ACCEPT_POLL_S = 0.05
_MAX_PENDING_HINTS = 64
_MAX_WRITE_WAIT_MS = 10_000


class RemoteOps(Protocol):
    """Page operations; each done is called exactly once, from any thread."""

    def reserve(
        self,
        origin: str,
        request: ReserveRequest,
        done: Callable[[ReserveResponse], None],
        *,
        write_wait: Callable[[list[Location]], None] | None = None,
        progress: Callable[..., None] | None = None,
        is_closed: Callable[[], bool] | None = None,
    ) -> None:
        """Credit pages to this peer run."""
        ...

    def write_done(
        self,
        origin: str,
        request: RemoteWriteDoneRequest,
        done: Callable[[RemoteWriteDoneResponse | None], None],
    ) -> None:
        """Commit completed writes and quarantine uncertain ones. ``done(None)``:
        a COMMIT or persist result is unknown and the run ends unanswered."""
        ...

    def cancel(
        self,
        origin: str,
        request: CancelRequest,
        done: Callable[[CancelResponse], None],
    ) -> None:
        """Return credits never posted to, including by reserve sequence."""
        ...

    def fence_domain(self, origin, request, done) -> None: ...
    def agents(self, origin, request, done) -> None: ...
    def hint(self, origin, request, done) -> None: ...

    def room(self, origin: str) -> tuple[int, RoomLimit | None]:
        """Bytes this peer could reserve now, and any quarantine limit."""
        ...

    def peer_received(self, origin: str) -> None:
        """An authenticated peer sent a control request."""
        ...

    def peer_lost(self, origin: str) -> None:
        """The peer run has no live connection; outstanding pages need fencing."""
        ...

    def peer_retired(self, origin: str) -> None:
        """A new epoch or GOODBYE ended this origin permanently; returns once
        its cleanup, agent removal included, has finished."""
        ...


class RemoteServer(ABC):
    """One endpoint per memory node run, ready last and stopped first."""

    @abstractmethod
    def start(self) -> None:
        """Bind and listen, raising OSError if the address is taken."""

    @abstractmethod
    def ready(self, server_epoch: str, pools: list[RemotePool]) -> None:
        """Serve HELLOs for the open run and its registered pools."""

    @abstractmethod
    def stop(self) -> None:
        """Refuse new operations and close every connection. Idempotent."""


class _Connection:
    """A control reader, response writer and bounded hint worker for one stream."""

    def __init__(self, server: TcpRemoteServer, sock: socket.socket, source: str):
        self.server, self.sock, self.source = server, sock, source
        self.extension_id = next(server._connection_ids)
        self.auth = ConnectionAuth(server._key)
        self.started = time.monotonic()
        self.hello: HelloRequest | None = None
        self.origin = ""
        self.closed = threading.Event()
        self.draining = False
        # A GOODBYE was taken: later requests are not
        self.goodbye = False
        self._outbox: collections.deque[tuple[bytes, bool, Any]] = collections.deque()
        self._hints: collections.deque[DecodedRequest] = collections.deque()
        self._cv = threading.Condition()
        self._control = collections.deque()
        self._control_thread = None
        self._reader = threading.Thread(
            target=self._read_loop, name="maru-remote-read", daemon=True
        )
        # Made once proven: a thread never started keeps its target, a
        # cycle with this connection
        self._writer: threading.Thread | None = None
        self._hint_thread: threading.Thread | None = None

    def start(self) -> None:
        self._reader.start()

    def post_response(
        self,
        header: MessageHeader,
        response: Any,
        *,
        close: bool = False,
        discarded: Callable[[], None] | None = None,
    ) -> None:
        """``discarded`` runs if the answer never goes out: the connection
        closed before the writer took it."""
        frame = self.server.serializer.encode_response(header, response)
        with self._cv:
            taken = not (self.closed.is_set() or self.draining)
            if taken:
                self.draining = close
                self._outbox.append((frame, close, discarded))
                self._cv.notify_all()
        if not taken and discarded is not None:
            discarded()

    def enqueue_control(self, task, *, cleanup=False):
        with self._cv:
            if not cleanup and (
                self.closed.is_set()
                or self.draining
                or len(self._control) >= _MAX_PENDING_HINTS
            ):
                return False
            self._control.append(task)
            if self._control_thread is None:
                self._control_thread = threading.Thread(
                    target=self._control_loop, name="maru-peer-control", daemon=True
                )
                self._control_thread.start()
            self._cv.notify_all()
            return True

    def _control_loop(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._control)
                task = self._control.popleft()
            if task is None:
                with self.server._cv:
                    self.server._connections.discard(self)
                return
            try:
                task()
            except Exception:
                logger.exception("peer control failed")
                self.close()

    def enqueue_hint(self, decoded: DecodedRequest) -> None:
        with self._cv:
            if self.closed.is_set() or self.draining:
                return
            if len(self._hints) >= _MAX_PENDING_HINTS:
                self.post_response(
                    decoded.header,
                    RemoteHintResponse(Status.BUSY, error="hint queue full"),
                )
                return
            self._hints.append(decoded)
            if self._hint_thread is None:
                self._hint_thread = threading.Thread(
                    target=self._hint_loop, name="maru-remote-hint", daemon=True
                )
                self._hint_thread.start()
            self._cv.notify_all()

    def close(self) -> None:
        with self._cv:
            if self.closed.is_set():
                return
            self.closed.set()
            # A frame the writer took may have gone out; the rest never do
            discarded = [d for _, _, d in self._outbox if d is not None]
            self._outbox.clear()
            self._hints.clear()
            self._cv.notify_all()
        for callback in discarded:
            callback()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
        self.server._connection_closed(self)

    def join(self, deadline: float) -> None:
        for thread in (
            self._reader,
            self._writer,
            self._hint_thread,
            self._control_thread,
        ):
            if (
                thread is not None
                and thread.is_alive()
                and thread is not threading.current_thread()
            ):
                thread.join(max(0, deadline - time.monotonic()))

    def _authenticate(self) -> bool:
        self.sock.settimeout(AUTH_TIMEOUT_S)
        send_proof(self.sock, {"nonce": self.auth.nonce})
        message = recv_proof(self.sock)
        if (
            message is None
            or message.get("op") != "auth"
            or not isinstance(message.get("nonce"), bytes)
            or len(message["nonce"]) != NONCE_BYTES
        ):
            return False
        reply = self.auth.check(message)
        if self.auth.proved:
            peer_version = message.get("frame_version", LEGACY_FRAME_VERSION)
            if "frame_version" in message:
                reply["frame_version"] = PROTOCOL_VERSION
            if type(peer_version) is not int or peer_version != PROTOCOL_VERSION:
                reply["ok"] = False
        send_proof(self.sock, reply)
        if not reply["ok"]:
            return False
        self.sock.settimeout(None)
        return True

    def _read_loop(self) -> None:
        try:
            if not self._authenticate():
                return
            self._writer = threading.Thread(
                target=self._write_loop, name="maru-remote-write", daemon=True
            )
            self._writer.start()
            # After a GOODBYE is taken the writer closes, after its ACK
            while not self.closed.is_set() and not self.draining and not self.goodbye:
                try:
                    got = recv_frame(self.sock)
                except FrameHeaderError as exc:
                    if (
                        self.hello is None
                        and exc.header.msg_type == RemoteMessageType.HELLO
                    ):
                        self.post_response(
                            exc.header,
                            HelloResponse(status=Status.REJECTED, error=str(exc)),
                            close=True,
                        )
                    break
                if got is None:
                    break
                try:
                    decoded = self.server.serializer.decode_request_payload(got[0])
                except MessageDecodeError as exc:
                    header = exc.header
                    if header is None:
                        # recv_frame already validated this header before decoding the payload.
                        header = MessageHeader.unpack(got[0])
                        if (
                            self.hello is not None
                            or header.msg_type != RemoteMessageType.HELLO
                        ):
                            break
                    if header.msg_type == RemoteMessageType.HELLO:
                        logger.info("remote HELLO refused: invalid payload: %s", exc)
                    self.post_response(
                        header,
                        {"status": Status.REJECTED, "error": str(exc)},
                        close=self.hello is None,
                    )
                    continue
                self.server._dispatch(self, decoded)
        except Exception:
            logger.debug("remote connection ended", exc_info=True)
        finally:
            if not self.draining and not self.goodbye:
                self.close()

    def _write_loop(self) -> None:
        try:
            while True:
                with self._cv:
                    self._cv.wait_for(lambda: self._outbox or self.closed.is_set())
                    if self.closed.is_set():
                        return
                    frame, close, _ = self._outbox.popleft()
                send_frame(self.sock, frame)
                if close:
                    return
        except (OSError, ValueError):
            logger.debug("remote response failed", exc_info=True)
        finally:
            self.close()

    def _hint_loop(self) -> None:
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._hints or self.closed.is_set())
                if self.closed.is_set():
                    return
                decoded = self._hints.popleft()
            done = partial(self.post_response, decoded.header)
            self.server._invoke(
                self.server.extension_hint,
                (self.extension_id, decoded.request, done, self.closed.is_set),
                RemoteHintResponse,
                done,
            )


@dataclass
class _Peer:
    epoch: str
    origin: str
    connection: _Connection | None
    retire_after_loss: bool = False


class TcpRemoteServer(RemoteServer):
    """TCP control plane with a run-wide operation ledger."""

    def __init__(
        self,
        listen: str,
        key: bytes,
        *,
        node_id: str,
        node_epoch: str,
        capabilities: list[str],
        page_size: int,
        agent_name: str,
        progress: ConnectProgress,
        ops: RemoteOps,
        boot: str = "",
        netdev: str | None = None,
        agent_metadata: Callable[[], bytes] = lambda: b"",
        op_window: int = 4096,
        check_memory: Callable[[], bool] = lambda: True,
        hint_actions: list[str] | None = None,
        extension_hint: Callable | None = None,
        extension_reserve_hint: Callable | None = None,
        extension_write_end: Callable | None = None,
        connection_closed: Callable[[int], None] | None = None,
        ssd: bool = False,
    ):
        if not key:
            raise ValueError("a remote server requires a key")
        if op_window < 1:
            raise ValueError("ledger bound must be positive")
        self._listen, self._key = listen, key
        self.node_id, self.node_epoch = node_id, node_epoch
        self.capabilities, self.page_size = list(capabilities), page_size
        self.agent_name, self.progress, self.ops = agent_name, progress, ops
        self.serializer = Serializer(REMOTE_MESSAGE_CLASSES)
        self.ledger = OpLedger(op_window)
        self.boot = boot
        self.netdev = netdev
        self.write_pinned = False
        # The configured store, not an advertised bit, makes an SSD node
        self.ssd = ssd
        self.reads = None
        self._metadata = b""
        self._rooms = {}
        self._cleaning = set()
        self.check_memory = check_memory
        self.hint_actions = hint_actions or []
        self.extension_hint = extension_hint
        self.extension_reserve_hint = extension_reserve_hint
        self.extension_write_end = extension_write_end
        self.connection_closed = connection_closed
        self.agent_metadata = agent_metadata
        self._cv = threading.Condition(threading.RLock())
        self._stopped = threading.Event()
        self._sock: socket.socket | None = None
        self.address: tuple[str, int] | None = None
        self._accept_thread: threading.Thread | None = None
        self._connections: set[_Connection] = set()
        self._connection_ids = itertools.count(1)
        self._peers: dict[str, _Peer] = {}
        self._retired: set[tuple[str, str]] = set()
        self._server_epoch: str | None = None
        self._pools: list[RemotePool] = []
        self._limit = min(MAX_CONNECTIONS, connection_limit())

    def start(self) -> None:
        with self._cv:
            if self._stopped.is_set():
                raise RuntimeError("remote server is stopped")
            if self._sock is not None:
                return
            address = parse_address(self._listen)
            if self.netdev:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    sock.setsockopt(
                        socket.SOL_SOCKET,
                        socket.SO_BINDTODEVICE,
                        self.netdev.encode() + bytes(1),
                    )
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind(address)
                    sock.listen()
                    self.write_pinned = True
                except OSError:
                    sock.close()
                    sock = socket.create_server(address)
            else:
                sock = socket.create_server(address)
            sock.settimeout(_ACCEPT_POLL_S)
            self._sock = sock
            self.address = sock.getsockname()[:2]
            self._accept_thread = threading.Thread(
                target=self._accept_loop, name="maru-remote-accept", daemon=True
            )
            self._accept_thread.start()

    def add_pool(self, pool):
        with self._cv:
            if not self._stopped.is_set():
                self._pools.append(pool)

    def row_count(self) -> int:
        """Peer rows of this run. Not under the lock: only the pool thread
        adds rows once the server is ready."""
        return len(self._pools)

    def ready(self, server_epoch: str, pools: list[RemotePool]) -> None:
        if self.ssd:
            self._metadata = self.agent_metadata()
        with self._cv:
            if not self._stopped.is_set():
                self._server_epoch, self._pools = server_epoch, list(pools)

    def stop(self) -> None:
        deadline = time.monotonic() + _JOIN_TIMEOUT_S
        with self._cv:
            if self._stopped.is_set():
                return
            self._stopped.set()
            if self._sock is not None:
                self._sock.close()
            connections = list(self._connections)
            self._cv.notify_all()
        for conn in connections:
            conn.close()
        self.progress.close()
        threads = [self._accept_thread]
        for thread in threads:
            if thread is not None and thread is not threading.current_thread():
                thread.join(max(0, deadline - time.monotonic()))
        drain = time.monotonic() + _DRAIN_TIMEOUT_S
        for conn in connections:
            conn.join(deadline)
            control = conn._control_thread
            if control is not None and control.is_alive():
                control.join(max(0, drain - time.monotonic()))
                if control.is_alive():
                    raise TimeoutError("peer control failed to drain")

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stopped.is_set():
            with self._cv:
                unproven = [
                    c
                    for c in self._connections
                    if not c.auth.proved
                    and time.monotonic() - c.started >= AUTH_TIMEOUT_S
                ]
            for conn in unproven:
                conn.close()
            try:
                sock, address = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                if not self._stopped.is_set():
                    logger.debug("remote accept failed", exc_info=True)
                    self._stopped.wait(_ACCEPT_POLL_S)
                continue
            with self._cv:
                mine = sum(
                    c.source == address[0] and not c.auth.proved
                    for c in self._connections
                )
                if (
                    self._stopped.is_set()
                    or len(self._connections) >= self._limit
                    or mine >= MAX_PER_SOURCE
                ):
                    sock.close()
                    continue
                try:
                    set_keepalive(sock)
                    conn = _Connection(self, sock, address[0])
                    self._connections.add(conn)
                    conn.start()
                except OSError:
                    sock.close()
                    logger.debug("remote accept setup failed", exc_info=True)

    def _connection_closed(self, conn: _Connection) -> None:
        with self._cv:
            if conn.hello is not None:
                self.ledger.forget_waiter(conn.origin, conn)
                node = conn.hello.node_id
                peer = self._peers.get(node)
                if peer is not None and peer.connection is conn:
                    peer.connection = None
                    logger.info("remote peer lost: %s", peer.origin)
                    # After this connection's earlier control ops
                    self._cleaning.add(node)
                    conn.enqueue_control(
                        partial(self._lost, node, peer, conn), cleanup=True
                    )
            if conn._control_thread:
                conn.enqueue_control(None, cleanup=True)
            else:
                self._connections.discard(conn)
        if conn.auth.proved and self.connection_closed is not None:
            self.connection_closed(conn.extension_id)

    def _lost(self, node, peer, conn):
        # Control ops the reader took finish before the cleanup
        if conn._reader is not threading.current_thread():
            conn._reader.join()
        with self._cv:
            retire = peer.retire_after_loss
        if not retire:
            self.ops.peer_lost(peer.origin)
            with self._cv:
                if not peer.retire_after_loss:
                    self._cleaning.discard(node)
                    return
        self._retire_origin(node, peer)

    def _retire_origin(self, node, peer):
        """End a run's origin; a later HELLO of the node waits for this."""
        self.ops.peer_retired(peer.origin)
        self.ledger.drop(peer.origin)
        logger.info("remote peer retired: %s", peer.origin)
        with self._cv:
            self._retired.add((node, peer.epoch))
            if self._peers.get(node) is peer:
                del self._peers[node]
            self._rooms.pop(peer.origin, None)
            self._cleaning.discard(node)

    def _goodbye(self, conn, header):
        """The ACK means no new op of this origin; its cleanup follows."""
        node = conn.hello.node_id
        with self._cv:
            self._retired.add((node, conn.hello.node_epoch))
            peer = self._peers.get(node)
            if peer is not None and peer.connection is conn:
                peer.connection = None
                self._cleaning.add(node)
                conn.enqueue_control(
                    partial(self._retire_origin, node, peer), cleanup=True
                )
        conn.post_response(header, GoodbyeResponse(Status.OK), close=True)

    def _ack(self, origin: str, ack: int) -> None:
        # A seq at its own ack is STALE and applies the watermark without an entry.
        self.ledger.begin(origin, OpRef(origin, ack, b"", ack), b"")

    def _hello(self, conn: _Connection, decoded: DecodedRequest) -> None:
        req: HelloRequest = decoded.request
        dynamic = POOL_GROWTH_CAPABILITY in self.capabilities
        refusal = None
        status, error = Status.REJECTED, ""
        if req.version != REMOTE_WIRE_VERSION:
            refusal = HelloRefusal.VERSION
        elif self._server_epoch is None or (self.ssd and self.reads is None):
            status, refusal = Status.BUSY, HelloRefusal.NOT_READY
        elif req.server_epoch != self._server_epoch:
            status, refusal = Status.BUSY, HelloRefusal.SERVER_EPOCH
        elif (
            not self.ssd and dynamic != (POOL_GROWTH_CAPABILITY in req.capabilities)
        ) or (
            POOL_RECLAIM_CAPABILITY in self.capabilities
            and POOL_RECLAIM_CAPABILITY not in req.capabilities
        ):
            error = "incompatible pool protocol"
        elif not dynamic and req.page_size != self.page_size:
            refusal = HelloRefusal.PAGE_SIZE
        elif (req.node_id, req.node_epoch) in self._retired:
            refusal = HelloRefusal.RETIRED
        elif (
            not {REMOTE_CAPABILITY, WORKER_RDMA_CAPABILITY} <= set(req.capabilities)
            or set(req.capabilities)
            - {
                REMOTE_CAPABILITY,
                WORKER_RDMA_CAPABILITY,
                POOL_GROWTH_CAPABILITY,
                POOL_RECLAIM_CAPABILITY,
                STAGED_STORE_CAPABILITY,
                SSD_REMOTE_CAPABILITY,
            }
            or (
                self.ssd
                and not {SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY}
                <= set(req.capabilities)
            )
        ):
            error = "incompatible capabilities"
        else:
            origin = peer_origin(req.node_id, req.node_epoch)
            old = self._peers.get(req.node_id)
            if old and old.epoch == req.node_epoch and old.connection is not None:
                # The live connection stays; this one is a duplicate
                logger.info("remote HELLO refused: %s: duplicate", origin)
                conn.post_response(
                    decoded.header,
                    HelloResponse(
                        Status.REJECTED,
                        error="this GPU run is already connected",
                        refusal=HelloRefusal.DUPLICATE,
                        node_id=self.node_id,
                    ),
                    close=True,
                )
                return
            if old and (req.node_id in self._cleaning or old.epoch != req.node_epoch):
                # A new run waits until the old one's cleanup has finished
                if old.epoch != req.node_epoch:
                    old.retire_after_loss = True
                if old.connection is not None:
                    old.connection.close()
                elif req.node_id not in self._cleaning:
                    self._cleaning.add(req.node_id)
                    conn.enqueue_control(
                        partial(self._retire_origin, req.node_id, old), cleanup=True
                    )
                conn.post_response(
                    decoded.header,
                    HelloResponse(Status.BUSY, refusal=HelloRefusal.NOT_READY),
                    close=True,
                )
                return
            conn.hello, conn.origin = req, origin
            self._peers[req.node_id] = _Peer(req.node_epoch, origin, conn)
            self._ack(origin, req.ack)
            self.ops.peer_received(origin)
            room, limit = self._peer_room(origin)
            conn.post_response(
                decoded.header,
                HelloResponse(
                    status=Status.OK,
                    node_id=self.node_id,
                    node_epoch=self.node_epoch,
                    server_epoch=self._server_epoch,
                    capabilities=[
                        c
                        for c in self.capabilities
                        if c != GRANT_PROGRESS_CAPABILITY or req.grant_progress
                    ],
                    agent_name=self.agent_name,
                    agent_metadata=self._metadata
                    if self.ssd
                    else self.agent_metadata(),
                    stage=self.reads.peer if self.reads else None,
                    pools=[] if dynamic else self._pools,
                    pool_version=len(self._pools) if dynamic else 0,
                    room=room,
                    limit=limit,
                    boot=self.boot,
                    hint_actions=self.hint_actions,
                ),
            )
            logger.info("remote HELLO accepted: %s", origin)
            return
        error = error or str(refusal)
        logger.info(
            "remote HELLO refused: %s@%s: %s", req.node_id, req.node_epoch, error
        )
        conn.post_response(
            decoded.header,
            HelloResponse(status=status, refusal=refusal, error=error),
            close=True,
        )

    def _peer_room(self, origin):
        if self.ssd:
            return self._rooms.get(origin, (0, None))
        if POOL_GROWTH_CAPABILITY not in self.capabilities:
            self.progress.drain()
        return self.ops.room(origin)

    def _ssd_control(self, conn, decoded):
        code, header, req = decoded.header.msg_type, decoded.header, decoded.request
        if code == RemoteMessageType.RESERVE and conn.closed.is_set():
            return
        done = partial(conn.post_response, header)
        if code in LEDGER_CODES:
            invoke = self._op(conn, decoded)
            if invoke:
                self._invoke(*invoke)
        elif code == RemoteMessageType.GOODBYE:
            self._goodbye(conn, header)
            return
        else:
            method = getattr(self.ops, RemoteMessageType(code).name.lower())
            self._invoke(
                method, (conn.origin, req, done), REMOTE_MESSAGE_CLASSES[code][1], done
            )
        self._rooms[conn.origin] = self.ops.room(conn.origin)

    def _ping(self, origin, req):
        room, limit = self._peer_room(origin)
        if POOL_GROWTH_CAPABILITY not in self.capabilities:
            return PingResponse(Status.OK, room=room, limit=limit)
        with self._cv:
            version = len(self._pools) if req.version is None else req.version
            if not 0 <= req.cursor <= version <= len(self._pools) <= MAX_POOLS_PER_NODE:
                return PingResponse(Status.REJECTED, "invalid pool cursor")
            rows = self._pools[req.cursor : min(version, req.cursor + MAX_BATCH)]
        return bounded_page(
            lambda part: PingResponse(
                Status.OK,
                room=room,
                limit=limit,
                cursor=req.cursor,
                version=version,
                pools=part,
            ),
            rows,
        )

    def _dispatch(self, conn: _Connection, decoded: DecodedRequest) -> None:
        code, header = decoded.header.msg_type, decoded.header
        if code == RemoteMessageType.GRANT_READY:
            conn.close()
            return
        response_cls = REMOTE_MESSAGE_CLASSES[RemoteMessageType(code)][1]
        invoke = None
        with self._cv:
            if self._stopped.is_set() or conn.closed.is_set():
                return
            if conn.hello is not None:
                self.ops.peer_received(conn.origin)
        if conn.hello and code in (
            RemoteMessageType.STAGE,
            RemoteMessageType.UNSTAGE,
            RemoteMessageType.READER_EXIT,
        ):
            req = decoded.request
            if self.reads is None:
                if code == RemoteMessageType.STAGE:
                    reply = StageResponse(
                        Status.REJECTED,
                        items=[StageAnswer(StageEnd.CANCELLED)] * len(req.items),
                    )
                else:
                    reply = response_cls(Status.OK)  # no read lease here
            elif code == RemoteMessageType.STAGE:
                self.reads.stage(conn.origin, req, partial(conn.post_response, header))
                return
            elif code == RemoteMessageType.UNSTAGE:
                self.reads.regions.unstage(conn.hello.node_id, req)
                reply = UnstageResponse(Status.OK)
            else:
                self.reads.regions.reader_exit(conn.hello.node_id, req.worker)
                reply = ReaderExitResponse(Status.OK)
            conn.post_response(header, reply)
            return
        extension_hint = code == RemoteMessageType.HINT and self.extension_hint
        if (
            self.ssd
            and conn.hello
            and code not in (RemoteMessageType.HELLO, RemoteMessageType.PING)
            and not extension_hint
        ):
            if not conn.enqueue_control(partial(self._ssd_control, conn, decoded)):
                # Not taken: a ledger op is sent again, AGENTS stays unapplied
                error = OP_WINDOW_FULL if code in LEDGER_CODES else "control lane full"
                conn.post_response(header, response_cls(Status.BUSY, error=error))
            elif code == RemoteMessageType.GOODBYE:
                conn.goodbye = True
            return
        if not self.check_memory():
            fields = {"boot": self.boot} if code == RemoteMessageType.HELLO else {}
            conn.post_response(
                header,
                response_cls(
                    status=Status.BUSY,
                    error="memory generation changed or unknown",
                    **fields,
                ),
                close=True,
            )
            return
        if code == RemoteMessageType.PING and conn.hello is not None:
            conn.post_response(header, self._ping(conn.origin, decoded.request))
            return
        if (
            code == RemoteMessageType.HINT
            and conn.hello is not None
            and self.extension_hint is not None
        ):
            conn.enqueue_hint(decoded)
            return
        with self._cv:
            if self._stopped.is_set() or conn.closed.is_set():
                return
            if conn.hello is None:
                if code == RemoteMessageType.HELLO:
                    self._hello(conn, decoded)
                else:
                    conn.post_response(
                        header,
                        response_cls(
                            status=Status.REJECTED, error="HELLO must be first"
                        ),
                        close=True,
                    )
                return
            if code == RemoteMessageType.HELLO:
                logger.info("remote HELLO refused: %s: already greeted", conn.origin)
                conn.post_response(
                    header,
                    HelloResponse(status=Status.REJECTED, error="already greeted"),
                )
            elif code == RemoteMessageType.GOODBYE:
                self._goodbye(conn, header)
            elif code == RemoteMessageType.AGENTS:
                self._invoke(
                    self.ops.agents,
                    (
                        conn.origin,
                        decoded.request,
                        lambda reply: conn.post_response(header, reply),
                    ),
                    AgentsResponse,
                    lambda reply: conn.post_response(header, reply),
                )
            elif code == RemoteMessageType.HINT:
                self._invoke(
                    self.ops.hint,
                    (
                        conn.origin,
                        decoded.request,
                        lambda reply: conn.post_response(header, reply),
                    ),
                    RemoteHintResponse,
                    lambda reply: conn.post_response(header, reply),
                )
            elif code in LEDGER_CODES:
                invoke = self._op(conn, decoded)
        if invoke is not None:
            self._invoke(*invoke)

    def _op(self, conn: _Connection, decoded: DecodedRequest) -> tuple | None:
        code, req, header = decoded.header.msg_type, decoded.request, decoded.header
        response_cls = REMOTE_MESSAGE_CLASSES[RemoteMessageType(code)][1]
        origin, op = conn.origin, req.op
        digest = op_digest(decoded.payload)
        if op.origin != origin or op.digest != digest:
            conn.post_response(
                header,
                response_cls(status=Status.REJECTED, error="origin/digest mismatch"),
            )
            return
        self._ack(origin, op.ack)
        verdict, entry = self.ledger.begin(origin, op, digest)
        if verdict == Verdict.STALE:
            if code == RemoteMessageType.WRITE_DONE:
                response = RemoteWriteDoneResponse(
                    Status.OK, items=[ItemOutcome(ItemResult.STALE)] * len(req.items)
                )
            else:
                response = response_cls(status=Status.REJECTED, error="stale op")
            conn.post_response(header, response)
            if code == RemoteMessageType.WRITE_DONE:
                # Never committed, but its WRITEs are over
                self._write_end(conn, [item.location for item in req.items])
            return
        if verdict in (Verdict.CONFLICT, Verdict.BUSY):
            conn.post_response(
                header,
                response_cls(
                    status=Status.REJECTED
                    if verdict == Verdict.CONFLICT
                    else Status.BUSY,
                    error="op digest conflict"
                    if verdict == Verdict.CONFLICT
                    else OP_WINDOW_FULL,
                ),
            )
            return
        assert entry is not None

        def reply(response):
            if (
                entry.grant_connection is not None
                and entry.grant_connection != conn.extension_id
                and response.waiting
            ):
                response = replace(response, waiting=False, short_reason="connection")
            conn.post_response(header, response)

        waiting, displaced = self.ledger.attach(entry, reply, conn)
        if not waiting:
            reply(entry.response)
        if displaced is not None:
            displaced(
                response_cls(status=Status.BUSY, error="too many resends of this op")
            )
        if verdict == Verdict.REPLAY:
            return
        finish_entry = self._completion(origin, entry)

        def done(response):
            if response is None:
                conn.close()
            else:
                finish_entry(response)

        method = getattr(self.ops, RemoteMessageType(code).name.lower())
        if code == RemoteMessageType.RESERVE:
            # Run after its connection was lost, it grants nothing
            method = partial(method, is_closed=conn.closed.is_set)
        if (
            code == RemoteMessageType.RESERVE
            and req.progress_seq
            and conn.hello.grant_progress
            and GRANT_PROGRESS_CAPABILITY in self.capabilities
        ):
            notice = replace(header, sequence=0, msg_type=RemoteMessageType.GRANT_READY)

            def progress(error=None):
                conn.post_response(
                    notice,
                    GrantReady(
                        req.worker,
                        req.progress_seq,
                        error,
                        req.domain if error == "fenced" else None,
                    ),
                )

            entry.grant_connection = conn.extension_id
            method = partial(method, progress=progress)
        if (
            code == RemoteMessageType.RESERVE
            and req.hint in self.hint_actions
            and self.extension_reserve_hint is not None
        ):
            finish = done
            advice = req

            def send_hint(credits, hint_req):
                try:
                    self.extension_reserve_hint(
                        conn.extension_id, hint_req, credits, conn.closed.is_set
                    )
                except Exception:
                    logger.exception("extension reserve hint failed")

            if req.hint == HintAction.WRITE_WAIT:
                if not 0 < req.wait_ms <= _MAX_WRITE_WAIT_MS:
                    return method, (origin, req, done), response_cls, done
                action = (
                    HintAction.WRITE_HINT
                    if HintAction.WRITE_HINT in self.hint_actions
                    else HintAction.WRITE_WAIT
                )
                advice = replace(req, hint=action, wait_ms=0)

                def wait_for_hint(credits):
                    nonlocal advice
                    advice = None  # the extension sees these pages exactly once
                    send_hint(credits, req)

                method = partial(method, write_wait=wait_for_hint)

            def done(response):
                if response.credits and advice is not None:
                    send_hint(response.credits, advice)
                finish(response)

        if (
            code in (RemoteMessageType.WRITE_DONE, RemoteMessageType.CANCEL)
            and self.extension_write_end is not None
        ):
            answered = done
            ended = threading.Event()
            if code == RemoteMessageType.WRITE_DONE:
                locations, reserve = [item.location for item in req.items], None
            else:
                locations = list(req.locations)
                reserve = (
                    (req.op.origin, req.reserve_seq)
                    if req.reserve_seq is not None
                    else None
                )

            def done(response):
                answered(response)
                if ended.is_set():
                    return
                ended.set()
                # The WRITEs are over (or never come) whatever the answer
                self._write_end(conn, locations, reserve)

        return method, (origin, req, done), response_cls, done

    def _write_end(self, conn: _Connection, locations, reserve=None) -> None:
        if self.extension_write_end is None:
            return
        try:
            self.extension_write_end(
                conn.extension_id, locations, conn.closed.is_set, reserve
            )
        except Exception:
            logger.exception("extension write hint end failed")

    def _completion(self, origin: str, entry: LedgerEntry) -> Callable[[Any], None]:
        lock = threading.Lock()

        def done(response: Any) -> None:
            with lock:
                if self._stopped.is_set() or entry.done.is_set():
                    return
                replies = self.ledger.finish(origin, entry, response)
            for reply in replies:
                reply(response)

        return done

    @staticmethod
    def _invoke(
        method: Callable, args: tuple, response_cls: type, done: Callable
    ) -> None:
        try:
            method(*args)
        except Exception:
            logger.debug("remote operation failed", exc_info=True)
            done(response_cls(status=Status.REJECTED, error="operation failed"))
