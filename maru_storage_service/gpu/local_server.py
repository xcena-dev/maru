# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""LocalServer: the UDS endpoint for this node's workers.

Per connection a reader answers in order, and what other threads finish later
(WRITE_DONE answers, NOTIFY) goes out in the order posted: from the
posting thread when nothing posted is ahead and the socket takes it without
waiting, else from a writer thread. All send under the send lock, so a worker
that stops reading holds up only its own threads.
"""

import collections
import grp
import logging
import os
import socket
import stat
import threading
import uuid
from dataclasses import replace

from maru_common.node_protocol import (
    NODE_MESSAGE_CLASSES,
    NOTIFY_SEQUENCE,
    AttachRequest,
    AttachResponse,
    Budgets,
    NodeMessageType,
    Notify,
    Peers,
    ReadJoinResponse,
    SsdStaging,
    TransferDefaults,
    peer_credentials,
    process_start_time,
    recv_frame,
    same_pid_namespace,
    send_frame,
    send_frame_nowait,
)
from maru_common.protocol import MessageHeader
from maru_common.remote_protocol import UnstageResponse
from maru_common.serializer import DecodedRequest, MessageDecodeError, Serializer
from maru_common.storage_types import (
    GRANT_PROGRESS_CAPABILITY,
    HINT_CAPABILITY,
    LOCAL_CREDIT_CAPABILITY,
    MAX_BATCH,
    MS_PROTOCOL,
    POOL_GROWTH_CAPABILITY,
    POOL_RECLAIM_CAPABILITY,
    SSD_REMOTE_CAPABILITY,
    SSD_STAGE_CAPABILITY,
    STAGED_STORE_CAPABILITY,
    WORKER_RDMA_CAPABILITY,
    NotifyKind,
    PoolDescriptor,
    SessionRole,
    Status,
)

from ..drivers.remote import worker_staging
from ..drivers.ssd import ssd_staging_size
from ..ownership import FileLock, LocalServerError, NodeOwnership
from .remote_stage import StageRelay
from .ssd_staging import Owner, StagingBusyError
from .worker_registry import AttachIdentity, AttachRefusal, WorkerRecord
from .workers import WorkerOps

logger = logging.getLogger("maru_storage_service.local_server")

OUTBOX_MAX_FRAMES = 4096
_SSD_REQUESTS = {NodeMessageType.STAGE, NodeMessageType.SSD_WRITE}
_LISTEN_BACKLOG = 128
_DISABLED = {
    NodeMessageType.LOCAL_PIN: "local pins are not supported",
    NodeMessageType.LOCAL_UNPIN: "local pins are not supported",
}


class Connection:
    """One worker connection."""

    def __init__(self, server: "LocalServer", sock: socket.socket):
        self.server = server
        self.sock = sock
        self.send_lock = threading.Lock()
        self.stage_seq = 0
        self.ssd_frame_items = 0
        self.staging = None
        self.worker: WorkerRecord | None = None
        self.writer_id = uuid.uuid4().hex
        self.peer_subscribed = False
        self.pool_cursor = None
        self.map_pending = None
        self.mapped = set()
        self.failed_mappings = {}
        self.peer_pid, self.peer_uid, _ = peer_credentials(sock)
        self._closed = threading.Event()
        self._outbox: collections.deque = collections.deque()
        self._outbox_cv = threading.Condition()
        # A thread is sending a posted frame
        self._sending = False
        # The end of a frame a posting thread began: send_lock stays held for
        # the writer, which sends it before anything else
        self._rest: memoryview | None = None
        self._rest_discarded = None
        # Notices wait for the ATTACH answer, the first frame
        self._attach_answered = False
        self._held_notices: list[bytes] = []
        self._reader = threading.Thread(
            target=self._read_loop, name="maru-local-conn", daemon=True
        )
        self._writer = threading.Thread(
            target=self._write_loop, name="maru-local-send", daemon=True
        )

    def start(self) -> None:
        self._writer.start()
        self._reader.start()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    def send(self, frame: bytes, fds=()) -> bool:
        """Send now; any error closes the connection (the stream is out of step)."""
        if self.closed:
            return False
        try:
            with self.send_lock:
                send_frame(self.sock, frame, fds)
            return True
        except (OSError, ValueError) as e:
            logger.debug("send to pid %d failed: %s", self.peer_pid, e)
            self.close()
            return False

    def respond(self, header: MessageHeader, response, fds=()) -> bool:
        if self.server.posted and header.msg_type != NodeMessageType.ATTACH:
            self.post_response(header, response)
            return not self.closed
        return self.send(self.server.serializer.encode_response(header, response), fds)

    def post_response(
        self, header: MessageHeader, response, fds=(), *, discarded=None
    ) -> None:
        """Send from the writer thread, after every frame posted before.
        ``discarded``, for an answer without ``fds``, runs if the connection
        ended before all of it was sent: the worker cannot decode it."""
        frame = self.server.serializer.encode_response(header, response)
        if not fds:
            self._post(frame, discarded)
            return
        with self._outbox_cv:
            self._outbox.append((frame, fds, None))
            self._outbox_cv.notify()

    def post_notify(self, notify: Notify) -> None:
        frame = self.server.serializer.encode(
            NodeMessageType.PEERS
            if isinstance(notify, Peers)
            else NodeMessageType.NOTIFY,
            notify,
            seq=NOTIFY_SEQUENCE,
        )
        with self._outbox_cv:
            if not self._attach_answered:
                # Held ones count against the outbox bound too
                queued = len(self._held_notices) + len(self._outbox)
                if (
                    self.server.posted
                    and queued + int(self._sending or self._rest is not None)
                    >= OUTBOX_MAX_FRAMES
                ):
                    if self.server.relay:
                        self.server.relay.metrics["outbox_overflow"] += 1
                    self.close()
                    return
                self._held_notices.append(frame)
                return
        self._post(frame)

    def attach_answered(self) -> None:
        """The ATTACH answer is sent or queued: held notices follow it."""
        with self._outbox_cv:
            self._attach_answered = True
            held, self._held_notices = self._held_notices, []
            for frame in held:
                self._post(frame)

    def post_pool(self, notice, fd):
        frame = self.server.serializer.encode(
            NodeMessageType.NOTIFY, notice, seq=NOTIFY_SEQUENCE
        )
        with self._outbox_cv:
            self._outbox.append((frame, () if fd is None else (fd,), None))
            self._outbox_cv.notify()

    def _post(self, frame: bytes, discarded=None) -> None:
        """Sent by this thread if nothing posted is ahead and the socket
        takes it at once; the writer sends the rest, in order."""
        with self._outbox_cv:
            if (
                not self.closed
                and self.server.posted
                and len(self._outbox) + int(self._sending or self._rest is not None)
                >= OUTBOX_MAX_FRAMES
            ):
                if self.server.relay:
                    self.server.relay.metrics["outbox_overflow"] += 1
                self.close()
            closed = self.closed
            if not closed:
                if self._outbox or self._sending or self._rest is not None:
                    self._outbox.append((frame, (), discarded))
                    self._outbox_cv.notify()
                    return
                self._sending = True
        if closed:
            if discarded is not None:
                discarded()
            return
        sent = None
        try:
            sent = self._send_nowait(frame)
        finally:
            with self._outbox_cv:
                self._sending = False
                if sent is None:
                    closed = self.closed
                    if not closed:
                        self._outbox.appendleft((frame, (), discarded))
                elif sent < len(frame):
                    closed = self.closed
                    if closed:
                        self.send_lock.release()
                    else:
                        self._rest = memoryview(frame)[sent:]
                        self._rest_discarded = discarded
                if self._outbox or self._rest is not None:
                    self._outbox_cv.notify()
        if closed and discarded is not None:
            discarded()

    def _send_nowait(self, frame: bytes) -> int | None:
        """The bytes the socket took at once; None if none went (the send
        lock is busy, or the socket full). After a part the send lock
        stays held."""
        if not self.send_lock.acquire(blocking=False):
            return None
        sent, failed = 0, False
        try:
            sent = send_frame_nowait(self.sock, frame)
        except (OSError, ValueError) as e:
            logger.debug("send to pid %d failed: %s", self.peer_pid, e)
            failed = True
        finally:
            if not 0 < sent < len(frame):
                self.send_lock.release()
        if failed:
            self.close()  # the stream is out of step
        return sent or None

    def _send_rest(self, rest: memoryview) -> bool:
        """End a frame a posting thread began; it left the send lock held."""
        try:
            self.sock.sendall(rest)
            return True
        except (OSError, ValueError) as e:
            logger.debug("send to pid %d failed: %s", self.peer_pid, e)
            self.close()
            return False
        finally:
            self.send_lock.release()

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        with self._outbox_cv:
            # The writer reports the frame it took
            discarded = [d for _, _, d in self._outbox]
            self._outbox.clear()
            self._held_notices.clear()
            if self._rest is not None:  # never sent: its send lock goes
                self._rest = None
                discarded.append(self._rest_discarded)
                self.send_lock.release()
            self._outbox_cv.notify_all()
        for callback in discarded:
            if callback is not None:
                callback()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def join(self, timeout: float) -> None:
        for thread in (self._reader, self._writer):
            if thread.is_alive() and thread is not threading.current_thread():
                thread.join(timeout)

    def _write_loop(self) -> None:
        while True:
            with self._outbox_cv:
                while not self.closed and (
                    self._sending or (not self._outbox and self._rest is None)
                ):
                    self._outbox_cv.wait()
                if self.closed:
                    return
                rest, self._rest = self._rest, None
                discarded = self._rest_discarded
                if rest is None:
                    frame, fds, discarded = self._outbox.popleft()
                self._sending = True
            sent = self.send(frame, fds) if rest is None else self._send_rest(rest)
            if not sent and discarded is not None:
                discarded()
            with self._outbox_cv:
                self._sending = False

    def _read_loop(self) -> None:
        try:
            while not self.closed:
                try:
                    got = recv_frame(self.sock, max_fds=0)
                except (OSError, ValueError) as e:
                    logger.debug("connection of pid %d broke: %s", self.peer_pid, e)
                    break
                if got is None:
                    break
                frame, _ = got
                try:
                    decoded = self.server.serializer.decode_request_payload(frame)
                except MessageDecodeError as e:
                    if e.header is None:
                        logger.warning("undecodable message from pid %d", self.peer_pid)
                        break
                    if e.header.msg_type in _SSD_REQUESTS | {
                        NodeMessageType.REMOTE_STAGE,
                        NodeMessageType.UNSTAGE,
                    }:
                        break
                    self.respond(
                        e.header, {"status": Status.REJECTED.value, "error": str(e)}
                    )
                    continue
                try:
                    self.server.dispatch(self, decoded)
                except Exception as e:
                    logger.exception("request 0x%02X failed", decoded.header.msg_type)
                    if decoded.header.msg_type in _SSD_REQUESTS | {
                        NodeMessageType.REMOTE_STAGE,
                        NodeMessageType.UNSTAGE,
                    }:
                        break
                    self.respond(
                        decoded.header,
                        {
                            "status": Status.REJECTED.value,
                            "error": f"internal error: {e}",
                        },
                    )
        finally:
            self.close()
            self.server.forget(self)
            try:
                self.sock.close()
            except OSError:
                pass


class LocalServer:
    def __init__(
        self,
        path: str,
        manager: WorkerOps | None,
        *,
        node_id: str,
        node_epoch: str,
        server_address: str,
        page_size: int,
        budgets: Budgets,
        pools: list[tuple[PoolDescriptor, int | None]],
        transfer_defaults: TransferDefaults | None = None,
        socket_group: str | None = None,
        capabilities: frozenset[str] = frozenset(),
        ownership: NodeOwnership | None = None,
    ):
        self.path = path
        self.relay = None
        self.ssd_ops = None
        self.ssd = None
        self.staging_ledger = None
        # ATTACH capabilities this endpoint serves
        self.capabilities = capabilities
        self.refill_overrides = frozenset()
        self.socket_group = socket_group
        self.manager = manager
        self.node_id = node_id
        self.node_epoch = node_epoch
        self.server_address = server_address
        self.page_size = page_size
        self.budgets = budgets
        # (descriptor, fd or None); memfd indexes the fds sent with the reply
        self.pools = pools
        self.transfer_defaults = transfer_defaults or TransferDefaults()
        self.serializer = Serializer(NODE_MESSAGE_CLASSES)
        self._lock = threading.Lock()
        self._conns: set[Connection] = set()
        self._ssd_readers: list[Connection] = []
        self._registered = []
        # Positions of _registered whose pool went back to an extent
        self._retired = set()
        self._sock: socket.socket | None = None
        self._ownership = ownership or FileLock(f"{path}.lock")
        self._owns_ownership = ownership is None
        self._bound: tuple[int, int] | None = None  # (st_dev, st_ino) we created
        self._accept: threading.Thread | None = None
        self._stopping = False

    # ------------------------------------------------------------- lifecycle

    def claim(self) -> None:
        """Claim local ownership and bind (0660); start() accepts workers."""
        self._ownership.claim()
        self._remove_stale_socket()
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM | socket.SOCK_CLOEXEC)
        try:
            sock.bind(self.path)
            st = os.lstat(self.path)
            self._bound = (st.st_dev, st.st_ino)
            # The kernel checks write permission on connect: never world-writable
            os.chmod(self.path, 0o660)
            if self.socket_group is not None:
                os.chown(self.path, -1, grp.getgrnam(self.socket_group).gr_gid)
        except (OSError, KeyError) as e:
            sock.close()
            raise LocalServerError(f"cannot bind {self.path}: {e}") from e
        self._sock = sock

    @property
    def posted(self) -> bool:
        """Answers and notices go out in order through a bounded outbox."""
        return bool(self.ssd) or WORKER_RDMA_CAPABILITY in self.capabilities

    @property
    def started(self) -> bool:
        """Whether it accepted connections (workers may have attached)."""
        return getattr(self, "_accept", None) is not None

    def start(self) -> None:
        """Listen and accept; claim() came first."""
        if self._sock is None or self.manager is None:
            raise LocalServerError("start() needs claim() and the StorageManager")
        try:
            self._sock.listen(_LISTEN_BACKLOG)
        except OSError as e:
            raise LocalServerError(f"cannot listen on {self.path}: {e}") from e
        self._accept = threading.Thread(
            target=self._accept_loop, name="maru-local-accept", daemon=True
        )
        self._accept.start()
        logger.info("LocalServer listening on %s", self.path)

    def _remove_stale_socket(self) -> None:
        try:
            st = os.lstat(self.path)
        except FileNotFoundError:
            return
        if not stat.S_ISSOCK(st.st_mode):
            raise LocalServerError(f"{self.path} exists and is not a socket")
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            probe.connect(self.path)
        except (ConnectionRefusedError, FileNotFoundError):
            os.unlink(self.path)  # left by a StorageService that ended
            return
        finally:
            probe.close()
        raise LocalServerError(f"another StorageService is serving {self.path}")

    def stop(self) -> None:
        with self._lock:
            self._stopping = True
            conns = list(self._conns)
        if self._sock is not None:
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self._sock.close()
        if self._accept is not None:
            self._accept.join(timeout=5.0)
        for conn in conns:
            conn.close()
        for conn in conns:
            conn.join(timeout=5.0)
        if self._bound is not None:
            # Unlink only the socket this instance made
            try:
                st = os.lstat(self.path)
                if (st.st_dev, st.st_ino) == self._bound:
                    os.unlink(self.path)
            except FileNotFoundError:
                pass
            self._bound = None
        if self._owns_ownership:
            self._ownership.close()

    def connections(self) -> list[Connection]:
        with self._lock:
            return list(self._conns)

    def register_pool(self, pool, registration):
        fd = pool.worker_fd()
        descriptor = pool.descriptor(memfd=0 if fd is not None else None)
        with self._lock:
            self._registered.append((descriptor, fd, registration))
            for conn in self._conns:
                self._send_pool(conn)

    def retire_pool(self, pool_id):
        """No worker gets the pool's registrations any more, nor counts as
        mapping them."""
        with self._lock:
            for i, (descriptor, _, _) in enumerate(self._registered):
                if descriptor.pool.pool_id == pool_id:
                    self._retired.add(i)
            for conn in self._conns:
                conn.mapped.discard(pool_id)
                conn.failed_mappings.pop(pool_id, None)

    def _send_pool(self, conn):
        pos = conn.pool_cursor
        if pos is None or conn.map_pending or conn.closed:
            return
        while pos in self._retired:
            pos += 1
        if pos >= len(self._registered):
            return
        descriptor, fd, registration = self._registered[pos]
        conn.map_pending = (descriptor.pool.pool_id, registration, pos + 1)
        conn.post_pool(
            Notify(
                NotifyKind.POOL_ADD,
                pool=descriptor,
                node_epoch=self.node_epoch,
                registration=registration,
                cursor=pos + 1,
            ),
            fd,
        )

    def _resize_ssd_frames(self, stage, attaching=None):
        for index, conn in enumerate(self._ssd_readers):
            width = stage.frame_width(len(self._ssd_readers), index)
            if conn.ssd_frame_items != width:
                conn.ssd_frame_items = width
                if conn is not attaching:
                    conn.post_notify(
                        Notify(NotifyKind.SSD_READ_FRAME, ssd_frame_items=width)
                    )

    def _remove_ssd_reader(self, conn):
        with self._lock:
            if conn in self._ssd_readers:
                self._ssd_readers.remove(conn)
                self._resize_ssd_frames(self.relay.peer.stage)

    def forget(self, conn: Connection) -> None:
        self._remove_ssd_reader(conn)
        with self._lock:
            self._conns.discard(conn)
        if conn.worker is not None and self.manager is not None:
            self.manager.workers.connection_lost(conn.worker, conn)
        elif conn.staging is not None:
            conn.staging.retire()

    def _accept_loop(self) -> None:
        listener = self._sock
        while listener is not None:
            try:
                sock, _ = listener.accept()
            except OSError:
                return
            sock.set_inheritable(False)
            try:
                conn = Connection(self, sock)
            except OSError:
                sock.close()
                continue
            with self._lock:
                if self._stopping:
                    sock.close()
                    return
                self._conns.add(conn)
            conn.start()

    # -------------------------------------------------------------- requests

    def _manager(self) -> WorkerOps:
        """Requests come after start(), which checked it is set."""
        if self.manager is None:
            raise LocalServerError("the StorageService is still starting")
        return self.manager

    def dispatch(self, conn: Connection, decoded: DecodedRequest) -> None:
        header = decoded.header
        code = NodeMessageType(header.msg_type)  # decoding checked the code
        _, response_cls = NODE_MESSAGE_CLASSES[code]
        if code in (NodeMessageType.NOTIFY, NodeMessageType.PEERS):
            conn.respond(
                header,
                {
                    "status": Status.REJECTED.value,
                    "error": f"{code.name} is not a request",
                },
            )
            return
        if code == NodeMessageType.ATTACH:
            try:
                self._attach(conn, decoded)
            finally:
                conn.attach_answered()
            return
        if code in _DISABLED:
            conn.respond(
                header, response_cls(status=Status.DISABLED, error=_DISABLED[code])
            )
            return
        if code in _SSD_REQUESTS:
            if self.ssd_ops is None:
                conn.close()
            else:
                self.ssd_ops.dispatch(
                    self._manager(),
                    conn,
                    header,
                    decoded.request,
                    write=code == NodeMessageType.SSD_WRITE,
                    timeout=self.ssd.config.options["timeout_s"],
                )
            return
        rec = conn.worker
        if rec is None or rec.conn is not conn or rec.detached or rec.exited:
            conn.respond(
                header, response_cls(status=Status.REJECTED, error="not attached")
            )
            return
        request = decoded.request
        manager = self._manager()
        if rec.role == SessionRole.PROBE and code not in (
            NodeMessageType.DETACH,
            NodeMessageType.HINT,
        ):
            conn.respond(
                header,
                response_cls(status=Status.REJECTED, error="a probe only detaches"),
            )
            return
        if code == NodeMessageType.REMOTE_STAGE:
            if self.relay:
                self.relay.stage(conn, header, request)
            else:
                StageRelay.refuse(conn, header, request, Status.REJECTED, "no_peer")
            return
        if code == NodeMessageType.UNSTAGE:
            if not 0 < len(request.items) <= MAX_BATCH:
                conn.close()
                return
            if self.relay:
                # Answered OK only once the memory node took the returns
                self.relay.unstage(
                    rec.incarnation,
                    request.items,
                    lambda status: conn.post_response(header, UnstageResponse(status)),
                )
            else:
                conn.post_response(header, UnstageResponse(Status.BUSY))
            return
        if hasattr(manager, "queue_control") and code in (
            NodeMessageType.CREDIT_RETURN,
            NodeMessageType.ABORT,
        ):
            manager.queue_control(
                conn,
                header,
                getattr(manager, code.name.lower()),
                rec,
                request if code == NodeMessageType.CREDIT_RETURN else decoded,
            )
            return
        if code == NodeMessageType.MAP_ACK:
            with self._lock:
                pending = conn.map_pending == (
                    request.pool_id,
                    request.registration,
                    request.cursor,
                )
                received = (
                    conn.pool_cursor is not None
                    and 0 < request.cursor <= conn.pool_cursor
                )
                ok = (
                    request.incarnation == rec.incarnation
                    and request.node_epoch == self.node_epoch
                    and (pending or received)
                )
                if ok:
                    descriptor, _, reg = self._registered[request.cursor - 1]
                    ok = (
                        reg == request.registration
                        and descriptor.pool.pool_id == request.pool_id
                    )
                if ok:
                    if request.cursor - 1 in self._retired:
                        pass  # its pool went back to an extent since
                    elif request.installed and request.pool_id in conn.failed_mappings:
                        ok = False
                    elif request.installed:
                        conn.mapped.add(request.pool_id)
                    else:
                        conn.mapped.discard(request.pool_id)
                        conn.failed_mappings[request.pool_id] = (
                            descriptor.pool.page_size
                        )
                    if pending:
                        conn.pool_cursor = request.cursor
                        conn.map_pending = None
                        self._send_pool(conn)
            conn.respond(
                header, response_cls(status=Status.OK if ok else Status.REJECTED)
            )
        elif code == NodeMessageType.HINT:
            hint = getattr(manager, "hint", None)
            if hint is None or HINT_CAPABILITY not in self.capabilities:
                conn.respond(header, response_cls(status=Status.DISABLED))
            elif HINT_CAPABILITY not in rec.capabilities:
                conn.respond(
                    header,
                    response_cls(status=Status.REJECTED, error="hint_v1 required"),
                )
            else:
                conn.respond(header, hint(rec, request))
        elif code == NodeMessageType.PEERS_PAGE:
            if POOL_GROWTH_CAPABILITY in rec.capabilities and hasattr(
                manager, "remote"
            ):
                conn.respond(header, manager.remote.page(request))
            else:
                conn.respond(header, response_cls(status=Status.REJECTED))
        elif code == NodeMessageType.CREDIT:
            if hasattr(manager, "request_credit"):
                manager.request_credit(
                    rec, decoded, lambda response: conn.post_response(header, response)
                )
            else:
                conn.respond(header, manager.credit(rec, decoded))
        elif code == NodeMessageType.CREDIT_RETURN:
            conn.respond(header, manager.credit_return(rec, request))
        elif code == NodeMessageType.WRITE_DONE:
            manager.write_done(
                rec,
                decoded,
                lambda response: conn.post_response(header, response),
                waiter=conn,
            )
        elif code == NodeMessageType.ABORT:
            conn.respond(header, manager.abort(rec, decoded))
        elif code == NodeMessageType.UNMAP_ACK:
            conn.respond(header, manager.unmap_ack(rec, request))
        elif code == NodeMessageType.READ_JOIN:
            join = getattr(manager, "read_join", None)
            conn.respond(
                header,
                join(rec, request) if join else ReadJoinResponse(Status.DISABLED),
            )
        elif code == NodeMessageType.DETACH:
            self._remove_ssd_reader(conn)
            response = manager.workers.detach(rec, conn, request.staging_released)
            if response.status == Status.OK and self.staging_ledger:
                self.staging_ledger.worker_unmapped(
                    rec.incarnation, request.ssd_unmapped
                )
            conn.respond(header, response)
            manager.workers.after_detach_reply(rec)
        else:  # every code of the table is handled above
            conn.respond(header, response_cls(status=Status.REJECTED, error="unknown"))

    def _attach(self, conn: Connection, decoded: DecodedRequest) -> None:
        header = decoded.header
        req: AttachRequest = decoded.request

        def reject(why: str, status: Status = Status.REJECTED) -> None:
            logger.warning("ATTACH from pid %d refused: %s", conn.peer_pid, why)
            conn.respond(
                header, AttachResponse(status=status, error=why, node_id=self.node_id)
            )

        if conn.worker is not None:
            return reject("this connection is already attached")
        if req.protocol != MS_PROTOCOL:
            return reject(f"protocol {req.protocol!r}; this node speaks {MS_PROTOCOL}")
        if not req.incarnation:
            return reject("incarnation is empty")
        if min(req.staging_load_slots, req.staging_slots, req.registered_staging) < 0:
            return reject("negative staging load slots")
        if req.step_objects < 0:
            return reject(f"step_objects {req.step_objects} is negative")
        probe = req.role == SessionRole.PROBE
        page_size = self.page_size
        dynamic = POOL_GROWTH_CAPABILITY in self.capabilities
        if not probe:
            if not req.groups:
                return reject("groups is empty")
            if any(g.object_bytes <= 0 for g in req.groups):
                return reject("a group has no object bytes")
            largest = max(g.object_bytes for g in req.groups)
            if dynamic:
                if POOL_GROWTH_CAPABILITY not in req.capabilities:
                    return reject("dynamic pools require pool_growth_v1")
                if (
                    WORKER_RDMA_CAPABILITY in self.capabilities
                    and STAGED_STORE_CAPABILITY not in req.capabilities
                ):
                    return reject("dynamic remote pools require staged_store_v1")
                if (
                    POOL_RECLAIM_CAPABILITY in self.capabilities
                    and POOL_RECLAIM_CAPABILITY not in req.capabilities
                ):
                    return reject("dynamic remote pools require pool_reclaim_v1")
                page_size = largest
            elif largest > self.page_size:
                return reject(
                    f"object_bytes {largest} is larger than the page size "
                    f"{self.page_size}"
                )
        try:
            same_ns = same_pid_namespace(conn.peer_pid)
            node_pid = conn.peer_pid
            pid_start = process_start_time(node_pid)
        except OSError as e:
            return reject(f"cannot read the peer process: {e}", Status.BUSY)
        if (
            not probe
            and WORKER_RDMA_CAPABILITY in req.capabilities
            and WORKER_RDMA_CAPABILITY in self.capabilities
            and not same_ns
        ):
            return reject("worker_rdma_v1 needs the same pid namespace")
        if same_ns and (req.pid != node_pid or req.pid_start != pid_start):
            return reject(
                f"pid {req.pid} (start {req.pid_start}) is not the peer, pid "
                f"{node_pid} (start {pid_start})"
            )
        ident = AttachIdentity(
            incarnation=req.incarnation,
            engine_id=req.engine_id,
            dp_index=req.dp_index,
            tp_rank=req.tp_rank,
            pid=node_pid,
            pid_start=pid_start,
            namespace=req.namespace,
            instance=req.instance,
            staging_id=req.staging_id,
            page_size=page_size,
        )
        manager = self._manager()
        if WORKER_RDMA_CAPABILITY in self.capabilities:
            if not probe and WORKER_RDMA_CAPABILITY not in req.capabilities:
                return reject("remote requires worker_rdma_v1")
        if (
            not probe
            and self.relay
            and not {SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY}
            <= set(req.capabilities)
        ):
            return reject("remote SSD requires ssd_remote_v1 and staged_store_v1")
        agreed = [c for c in req.capabilities if c in self.capabilities]
        staging = None
        ssd_staging = None
        if self.ssd and not probe and SSD_STAGE_CAPABILITY not in req.capabilities:
            return reject("ssd requires ssd_stage_v1")
        if self.ssd and self.ssd.file and not probe:
            opts = self.ssd.config.options
            mapped = {m.staging_id: m.size for m in req.ssd_mapped}
            if len(mapped) != len(req.ssd_mapped):
                return reject("duplicate SSD mapping")
            try:
                ssd_staging = self.staging_ledger.attach(
                    manager.pools,
                    Owner(req.incarnation, node_pid, pid_start, ident),
                    conn.peer_pid,
                    req.ssd_report_seq,
                    mapped,
                    size=ssd_staging_size(
                        opts,
                        self.page_size,
                        req.step_objects + req.staging_load_slots
                        if req.step_objects
                        else 0,
                        hugepage=self.ssd.config.hugepage,
                    ),
                    limit=opts.get("staging_max_bytes"),
                    alignment=self.ssd.file.alignment.memory,
                    hugepage=self.ssd.config.hugepage,
                )
            except StagingBusyError as exc:
                self.staging_ledger.refused(str(exc))
                return reject(str(exc), Status.BUSY)
            conn.staging = ssd_staging
            try:
                rec = self.staging_ledger.install(
                    ssd_staging, lambda: manager.workers.attach(conn, ident)
                )
            except BaseException:
                self.staging_ledger.undelivered(ssd_staging)
                ssd_staging.sent()
                raise
        elif probe:
            rec = manager.workers.attach_probe(conn, ident)
        elif hasattr(manager, "remote"):
            slots = (
                req.step_objects + req.staging_load_slots
                if req.step_objects and STAGED_STORE_CAPABILITY in agreed
                else 0
            )
            resize = GRANT_PROGRESS_CAPABILITY in agreed
            if req.staging_slots and resize:
                slots = req.staging_slots
            staging = worker_staging(
                manager.remote.options, page_size, slots, dynamic=dynamic, resize=resize
            )
            if staging.size < 2 * page_size:
                return reject("worker staging does not fit the object stride")
            if staging.size > (1 << 63) - 1:
                return reject("worker staging too large")
            if resize and req.registered_staging:
                if (
                    req.registered_staging > staging.size
                    or req.registered_staging < 2 * page_size
                    or req.registered_staging % page_size
                ):
                    return reject("registered staging does not fit the worker budget")
                staging.size = req.registered_staging
            rec = manager.workers.attach(
                conn, ident, staging.size, resize=resize and not req.registered_staging
            )
            if resize and not isinstance(rec, AttachRefusal):
                if rec.staging_bytes < staging.size:
                    logger.warning(
                        "worker staging admission reduced from %d to %d bytes",
                        staging.size,
                        rec.staging_bytes,
                    )
                staging.size = rec.staging_bytes
                staging.quarantine_max = min(staging.quarantine_max, staging.size)
        else:
            rec = manager.workers.attach(conn, ident)
        if isinstance(rec, AttachRefusal):
            if ssd_staging:
                self.staging_ledger.undelivered(ssd_staging)
                ssd_staging.sent()
            return reject(rec.error, rec.status)
        rec.capabilities = frozenset(agreed)
        conn.worker = rec
        budgets = None if probe else self.budgets
        local_credit = not probe and LOCAL_CREDIT_CAPABILITY in agreed
        initial_cursor = 0
        low_override = None
        if local_credit:
            goal = max(req.step_objects, 1) * page_size
            if "credit_refill_high" in self.refill_overrides:
                goal = max(budgets.credit_refill_high, page_size)
            elif "credit_refill_low" in self.refill_overrides:
                goal = max(goal, budgets.credit_refill_low)
            target = manager.workers.while_attached(
                rec,
                lambda: manager.pools.admit_local(rec.incarnation, page_size, goal),
                conn=conn,
            )
            if target is None:
                return reject("worker connection ended", Status.BUSY)
            if "credit_refill_low" in self.refill_overrides:
                low_override = budgets.credit_refill_low
            low = target if low_override is None else min(low_override, target)
            budgets = replace(budgets, credit_refill_low=low, credit_refill_high=target)
            manager.pools.growth.assign_ready(page_size, target // page_size)
            with self._lock:
                initial_cursor = max(
                    (
                        i
                        for i, (d, _, _) in enumerate(self._registered, 1)
                        if d.pool.page_size == page_size and i - 1 not in self._retired
                    ),
                    default=0,
                )
        elif dynamic and not probe and not hasattr(manager, "remote"):
            manager.workers.while_attached(
                rec,
                lambda: manager.pools.attach_writer(rec.incarnation, page_size),
                conn=conn,
            )
        response = AttachResponse(
            status=Status.OK,
            node_id=self.node_id,
            node_epoch=self.node_epoch,
            server=self.server_address,
            page_size=page_size,
            pools=[] if probe else [descriptor for descriptor, _ in self.pools],
            budgets=budgets,
            initial_pool_cursor=initial_cursor,
            local_refill_low=low_override,
            transfer_defaults=self.transfer_defaults,
            local_pin=False,
            pid=node_pid,
            pid_start=pid_start,
            capabilities=agreed,
            peers=manager.remote.peers
            if hasattr(manager, "remote") and not dynamic
            else [],
            staging=staging,
        )
        fds = [] if probe else [fd for _, fd in self.pools if fd is not None]
        try:
            if ssd_staging:
                file = self.ssd.file
                response.ssd = SsdStaging(
                    ssd_staging.id,
                    len(fds),
                    ssd_staging.size,
                    file.alignment.offset,
                    file.info.pool_id,
                    file.info.pool_generation,
                    opts["timeout_s"],
                    min(
                        MAX_BATCH,
                        ssd_staging.size // self.page_size,
                        opts["instance_inflight_max_bytes"] // self.page_size,
                        opts["io_inflight_max_bytes"] // self.page_size,
                    ),
                )
                fds.append(ssd_staging.fd)
            if response.remote_stage and not probe:
                with self._lock:
                    self._ssd_readers.append(conn)
                    self._resize_ssd_frames(response.remote_stage, attaching=conn)
                    response.ssd_frame_items = conn.ssd_frame_items
                    # Queued ahead of any later SSD_READ_FRAME to this
                    # connection; the writer sends it outside the lock
                    conn.post_response(header, response, fds)
                if conn.closed:
                    return
            elif not conn.respond(header, response, fds):
                return
        finally:
            if ssd_staging:
                ssd_staging.sent()
        if local_credit:

            def room_changed(amount):
                conn.post_notify(Notify(NotifyKind.CREDIT_ROOM, bytes=amount))

            manager.workers.while_attached(
                rec,
                lambda: manager.pools.subscribe_local(
                    rec.incarnation, target, room_changed
                ),
                conn=conn,
            )
        if dynamic and not probe and hasattr(manager, "remote"):
            with manager.remote.lock:
                conn.peer_subscribed = True
                if manager.remote.peers:
                    conn.post_notify(
                        Peers([], version=len(manager.remote.peers[0].pools))
                    )
        if dynamic and not probe:
            with self._lock:
                conn.pool_cursor = 0
                self._send_pool(conn)
        logger.info(
            "%s %s attached: engine %s dp %d tp %d pid %d%s",
            req.role.value,
            req.incarnation,
            req.engine_id,
            req.dp_index,
            req.tp_rank,
            node_pid,
            ""
            if budgets is None
            else f"; staging {staging.size} bytes"
            if staging
            else f"; credit {budgets.credit_refill_high // page_size} pages "
            f"at hand, up to {budgets.credit_max_bytes // page_size} pages",
        )
