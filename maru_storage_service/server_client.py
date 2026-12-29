# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""ServerClient: the node session with MaruServer.

Unknown ops are resent within their run. A conditional NODE_OPEN renews an
expired session while MaruServer still holds that run.
"""

import dataclasses
import logging
import threading
import time
from collections.abc import Callable

from maru_common.ms_rpc import PLACEHOLDER_OP, MsRpcClient, OpOrigin, RpcUnknownError
from maru_common.node_protocol import process_identity
from maru_common.protocol import (
    MESSAGE_CLASSES,
    MS_MESSAGE_CLASSES,
    CommitItem,
    CommitRequest,
    CommitResponse,
    HandshakeRequest,
    HandshakeResponse,
    MessageType,
    NodeCloseRequest,
    NodeCloseResponse,
    NodeHeartbeatRequest,
    NodeHeartbeatResponse,
    NodeOpenPartRequest,
    NodeOpenRequest,
    NodeOpenResponse,
    NodeOrphansRequest,
    NodePoolAddRequest,
    NodePoolListRequest,
    NodePoolRemoveRequest,
    NodeRecoverListRequest,
    RecoverItem,
    RetireRequest,
    RetireResponse,
    WorkerExitRequest,
    WorkerExitResponse,
)
from maru_common.serializer import MessageDecodeError, bounded_page, op_digest
from maru_common.storage_types import (
    EPOCH_SEQ_MAX,
    MAX_BATCH,
    MAX_POOLS_PER_NODE,
    NODE_OPEN_PROTOCOL,
    POOL_GROWTH_CAPABILITY,
    CloseMode,
    ExitCause,
    KeyLocation,
    PoolInfo,
    PoolUsage,
    RmDomain,
    Status,
    WorkerRef,
)

from .ports import EpochChanged, NodeOpenError, ReplyError, ServerStopped

logger = logging.getLogger(__name__)

BOOT_ID_PATH = "/proc/sys/kernel/random/boot_id"
RESEND_PAUSE_S = 0.05
RESEND_PAUSE_MAX_S = 1.0


def read_host_boot_id(path: str = BOOT_ID_PATH) -> str:
    with open(path) as f:
        return f.read().strip()


class ServerClient:
    """Implements MetadataPort."""

    def __init__(
        self,
        url: str,
        node_id: str,
        node_epoch: str,
        *,
        rpc_timeout_s: float = 2.0,
        host_boot_id: str | None = None,
    ):
        self.url = url
        self.node_id = node_id
        self.node_epoch = node_epoch
        self.host_boot_id = host_boot_id or read_host_boot_id()
        self._rpc = MsRpcClient(
            url,
            timeout_s=rpc_timeout_s,
            message_classes=MESSAGE_CLASSES,
            strict_codes=MS_MESSAGE_CLASSES,
            name="maru-node-rpc",
        )
        self._origin = OpOrigin(node_epoch)
        self._stop = threading.Event()
        self._epoch_lost = threading.Event()
        self.session: str | None = None
        self.server_epoch: str | None = None
        self.epoch_seq: int | None = None
        self.memory_peer: tuple[str, str] | None = None
        self.heartbeat_s = 0.0
        self.session_ttl_s = 0.0
        self._heartbeat: threading.Thread | None = None
        self._on_epoch: Callable[[str], None] | None = None
        self._open_request: NodeOpenRequest | None = None
        self._renew_lock = threading.Lock()
        self.resends = 0
        self.renewals = 0
        self.last_heartbeat_ok = 0.0  # monotonic time of the last OK heartbeat
        # Why the session was lost
        self.lost_reason: str | None = None

    # ---------------------------------------------------------------- session

    def observe_run(self) -> HandshakeResponse:
        hello = self._startup_call(
            MessageType.HANDSHAKE, HandshakeRequest(node_id=self.node_id)
        )
        if not hello.success or not hello.server_epoch:
            raise NodeOpenError(f"{self.url} is not a --backend node server")
        if NODE_OPEN_PROTOCOL not in hello.capabilities:
            raise NodeOpenError(f"{self.url} does not support {NODE_OPEN_PROTOCOL}")
        return hello

    def open(
        self,
        pools: list[PoolInfo],
        rm_domains: list[RmDomain] | None = None,
        capabilities: list[str] | None = None,
        *,
        observed: HandshakeResponse | None = None,
        quarantined: list[str] | None = None,
    ) -> NodeOpenResponse:
        """NODE_OPEN until answered; NodeOpenError if refused."""
        observed = observed or self.observe_run()
        request = NodeOpenRequest(
            node_id=self.node_id,
            node_epoch=self.node_epoch,
            host_boot_id=self.host_boot_id,
            protocol=NODE_OPEN_PROTOCOL,
            renew=False,
            expected_server_epoch=observed.server_epoch,
            expected_node_epoch=observed.node_epoch or "",
            capabilities=list(capabilities or []),
            pools=list(pools),
            rm_domains=list(rm_domains or []),
            pid_ns=process_identity()[3],
        )
        if POOL_GROWTH_CAPABILITY in request.capabilities:
            if POOL_GROWTH_CAPABILITY not in observed.capabilities:
                raise NodeOpenError("server does not support dynamic pools")
            request = self._send_manifest(
                request, observed.pool_version, quarantined or []
            )
        while True:
            self._open_request = request
            response = self._startup_call(MessageType.NODE_OPEN, request)
            if response.status != Status.EPOCH:
                break
            fresh = self.observe_run()
            # A restarted server can accept this initial open only while the
            # node is unclaimed. Never adopt a competing run's epoch on retry.
            if (
                request.manifest
                or fresh.server_epoch == request.expected_server_epoch
                or fresh.node_epoch
            ):
                break
            request = dataclasses.replace(
                request,
                expected_server_epoch=fresh.server_epoch,
                expected_node_epoch="",
            )
        if response.status != Status.OK:
            raise NodeOpenError(
                f"MaruServer refused NODE_OPEN: {response.status} {response.error}"
            )
        if response.server_epoch != request.expected_server_epoch:
            raise NodeOpenError("server_epoch changed during NODE_OPEN")
        if not 0 <= response.epoch_seq <= EPOCH_SEQ_MAX:
            raise NodeOpenError(f"epoch_seq {response.epoch_seq} is out of range")
        if response.heartbeat_s <= 0 or response.session_ttl_s <= 0:
            raise NodeOpenError(
                f"heartbeat_s {response.heartbeat_s} and session_ttl_s "
                f"{response.session_ttl_s} must be positive"
            )
        if request.manifest:
            rows = self.pool_list(
                response.server_epoch, self.node_epoch, response.pool_version
            )
            response.pool_registrations = {r.pool.pool_id: r.registration for r in rows}
            if not set(pools).issubset(r.pool for r in rows):
                raise NodeOpenError("pool registration list differs from OPEN")
            response.adopted = [r.pool for r in rows if r.adopted]
        with self._renew_lock:
            self._take_session(response)
        logger.info(
            "Node session open: node %s epoch %s epoch_seq %d (server epoch %s)",
            self.node_id,
            self.node_epoch,
            self.epoch_seq,
            self.server_epoch,
        )
        return response

    def _send_manifest(self, request, version, quarantined):
        devices = [
            RmDomain(d.rm_domain, (device,) if device is not None else ())
            for d in request.rm_domains
            for device in (d.device_ids or (None,))
        ]
        parts = {"pools": request.pools, "domains": devices, "quarantined": quarantined}
        header = dataclasses.replace(
            request,
            pools=[],
            rm_domains=[],
            manifest=op_digest(parts).hex(),
            prior_version=version,
        )
        base = NodeOpenPartRequest(
            header,
            0,
            len(request.pools),
            len(devices),
            quarantine_count=len(quarantined),
        )
        offset = 0
        for kind, rows in parts.items():
            pos = 0
            while pos < len(rows) or (kind == "pools" and not rows):

                def make(chunk, offset=offset, kind=kind):
                    return dataclasses.replace(base, offset=offset, **{kind: chunk})

                part = bounded_page(make, rows[pos : pos + MAX_BATCH])
                reply = self._startup_call(MessageType.NODE_OPEN_PART, part)
                if reply.status != Status.OK:
                    raise NodeOpenError(reply.error or "manifest page refused")
                n = len(getattr(part, kind))
                if n == 0:
                    break
                pos += n
                offset += n
        return header

    def pool_list(self, server_epoch, node_epoch, version, *, call=None):
        call = call or self._startup_call
        rows = []
        total = None
        while True:
            reply = call(
                MessageType.NODE_POOL_LIST,
                NodePoolListRequest(
                    self.node_id, server_epoch, node_epoch or "", version, len(rows)
                ),
            )
            if (
                reply.status != Status.OK
                or reply.version != version
                or not 0 <= reply.total <= MAX_POOLS_PER_NODE
                or (total is not None and reply.total != total)
                or len(reply.rows) > MAX_BATCH
            ):
                raise NodeOpenError("pool list changed or refused")
            total = reply.total
            rows.extend(reply.rows)
            if reply.complete:
                if (
                    len(rows) != total
                    or len({r.pool.pool_id for r in rows}) != total
                    or any(r.registration <= 0 for r in rows)
                ):
                    raise NodeOpenError("incomplete pool registration list")
                return rows
            if not reply.rows or len(rows) >= total:
                raise NodeOpenError("invalid pool cursor")

    def add_pool(self, info, released_pool=""):
        session, epoch = self._ids()
        reply = self._call_op(
            MessageType.NODE_POOL_ADD,
            NodePoolAddRequest(
                session, epoch, self.node_epoch, info, PLACEHOLDER_OP, released_pool
            ),
            1,
        )
        if reply.status != Status.OK or reply.registration <= 0:
            raise NodeOpenError(reply.error or "pool registration refused")
        return reply.registration

    def remove_pool(self, pool_id, registration, *, with_keys=False):
        """NODE_POOL_REMOVE until its result is known; False when a pinned or
        preserved key kept a pool removed ``with_keys``."""
        session, epoch = self._ids()
        reply = self._call_op(
            MessageType.NODE_POOL_REMOVE,
            NodePoolRemoveRequest(
                session,
                epoch,
                self.node_epoch,
                pool_id,
                registration,
                PLACEHOLDER_OP,
                with_keys,
            ),
            1,
        )
        if reply.status != Status.OK:
            raise NodeOpenError(reply.error or "pool removal refused")
        return not reply.kept

    def orphans(self, opened):
        items = list(opened.orphans)
        cursor = opened.next_cursor
        while cursor is not None:
            session, epoch = self._ids()
            answer = self._rpc.call(
                MessageType.NODE_ORPHANS, NodeOrphansRequest(session, epoch, cursor)
            )
            if answer.status != Status.OK:
                raise NodeOpenError("NODE_ORPHANS refused")
            items.extend(answer.orphans)
            cursor = answer.next_cursor
        return items

    def _startup_call(self, code, request):
        pause = RESEND_PAUSE_S
        while not self._stop.is_set():
            try:
                response = self._rpc.call(code, request)
                if code != MessageType.NODE_OPEN or response.status != Status.BUSY:
                    return response
            except RpcUnknownError as e:
                if isinstance(e.__cause__, MessageDecodeError):
                    raise NodeOpenError(
                        f"incompatible {code.name} reply from {self.url}"
                    ) from e
                logger.warning("%s to %s: %s; trying again", code.name, self.url, e)
            self._stop.wait(pause)
            pause = min(pause * 2, RESEND_PAUSE_MAX_S)
        raise ServerStopped("stopped before the node session opened")

    def _take_session(self, response: NodeOpenResponse) -> None:
        """Caller holds _renew_lock."""
        self.session = response.node_session
        self.server_epoch = response.server_epoch
        self.epoch_seq = response.epoch_seq
        self.heartbeat_s = response.heartbeat_s
        self.session_ttl_s = response.session_ttl_s

    @property
    def epoch_lost(self) -> bool:
        """MaruServer answered EPOCH to this session."""
        return self._epoch_lost.is_set()

    def close_session(self, mode: CloseMode) -> bool:
        """NODE_CLOSE, one attempt; whether it was answered OK."""
        if self.session is None or self.server_epoch is None or self.epoch_lost:
            return False
        try:
            response: NodeCloseResponse = self._rpc.call(
                MessageType.NODE_CLOSE,
                NodeCloseRequest(
                    session=self.session, server_epoch=self.server_epoch, mode=mode
                ),
            )
        except RpcUnknownError as e:
            logger.warning("NODE_CLOSE(%s) unanswered: %s", mode.value, e)
            return False
        return response.status == Status.OK

    def stop(self) -> None:
        """Give up unresolved ops and stop the heartbeat (NODE_CLOSE still works)."""
        self._stop.set()
        if (
            self._heartbeat is not None
            and self._heartbeat is not threading.current_thread()
        ):
            self._heartbeat.join(timeout=5.0)

    def close(self) -> None:
        self.stop()
        self._rpc.close()

    # -------------------------------------------------------------- heartbeat

    def start_heartbeat(
        self,
        usage: Callable[[], list[PoolUsage]],
        on_response: Callable[[NodeHeartbeatResponse], None],
        on_epoch: Callable[[str], None],
    ) -> None:
        self._on_epoch = on_epoch

        def loop() -> None:
            while not self._stop.wait(self.heartbeat_s):
                if self.epoch_lost:
                    return  # the run is over
                session = self.session
                try:
                    response = self.heartbeat(usage())
                except RpcUnknownError as e:
                    logger.warning("NODE_HEARTBEAT unanswered: %s", e)
                    continue
                except Exception:
                    logger.exception("NODE_HEARTBEAT failed")
                    continue
                if response.status == Status.EPOCH:
                    if self._renew(session) is False:
                        self._lose_epoch(response.error)
                    continue
                if response.status != Status.OK:
                    logger.error(
                        "NODE_HEARTBEAT: %s %s", response.status, response.error
                    )
                    continue
                self.last_heartbeat_ok = time.monotonic()
                try:
                    on_response(response)
                except Exception:
                    logger.exception("handling a heartbeat response failed")

        heartbeat = threading.Thread(
            target=loop, name="maru-node-heartbeat", daemon=True
        )
        heartbeat.start()
        # Published once started: stop() may run meanwhile and joins only a
        # started thread; the loop sees _stop and ends.
        self._heartbeat = heartbeat

    def heartbeat(self, usage: list[PoolUsage]) -> NodeHeartbeatResponse:
        """One NODE_HEARTBEAT."""
        session, epoch = self._ids()
        response: NodeHeartbeatResponse = self._rpc.call(
            MessageType.NODE_HEARTBEAT,
            NodeHeartbeatRequest(session, epoch, usage, memory_peer=self.memory_peer),
        )
        return response

    def clear_memory_peer(self) -> None:
        """Withdraw the peer once the periodic heartbeat has stopped."""
        if self.session is None or self.epoch_lost:
            return
        self.memory_peer = None
        try:
            response = self.heartbeat([])
        except Exception as exc:
            logger.warning("Could not withdraw memory peer: %s", exc)
            return
        if response.status != Status.OK:
            logger.warning("Memory peer withdrawal refused: %s", response.status)

    def _ids(self) -> tuple[str, str]:
        """(session, server_epoch) of the open session."""
        session, epoch = self.session, self.server_epoch
        if session is None or epoch is None:
            raise RuntimeError("the node session is not open")
        return session, epoch

    def _renew(self, failed_session: str | None) -> bool | None:
        """After EPOCH: True if the session is usable again (reopened in this
        run, or already by another thread), False if MaruServer restarted or
        ended the run (``lost_reason`` says which), None if it could not be
        told yet."""
        with self._renew_lock:
            if self.epoch_lost:
                return False
            if self.session != failed_session:
                return True
            assert self._open_request is not None
            request = dataclasses.replace(
                self._open_request, renew=True, expected_node_epoch=self.node_epoch
            )
            try:
                response = self._rpc.call(MessageType.NODE_OPEN, request)
            except RpcUnknownError as e:
                logger.warning("renewing the node session: %s", e)
                return None
            if response.status == Status.BUSY:
                return None
            if response.server_epoch != self.server_epoch and (
                response.server_epoch or response.status == Status.OK
            ):
                self.lost_reason = (
                    f"MaruServer restarted (server epoch {self.server_epoch} -> "
                    f"{response.server_epoch})"
                )
                return False
            if response.status != Status.OK or response.epoch_seq != self.epoch_seq:
                self.lost_reason = (
                    f"MaruServer ended this run: {response.status} {response.error} "
                    f"(epoch_seq {response.epoch_seq})"
                )
                return False
            if request.manifest:
                try:
                    self.pool_list(
                        response.server_epoch,
                        self.node_epoch,
                        response.pool_version,
                        call=self._rpc.call,
                    )
                except (NodeOpenError, RpcUnknownError):
                    return None
            self.session = response.node_session
            self.heartbeat_s = response.heartbeat_s or self.heartbeat_s
            self.session_ttl_s = response.session_ttl_s or self.session_ttl_s
            self.renewals += 1
            logger.warning("node session expired and was renewed (same node epoch)")
            return True

    def _lose_epoch(self, error) -> None:
        """MaruServer no longer knows the session: tell the heartbeat's
        ``on_epoch`` (called on every loss seen, so idempotent)."""
        with self._renew_lock:
            first = not self._epoch_lost.is_set()
            self._epoch_lost.set()
            reason = self.lost_reason or f"MaruServer answered EPOCH: {error}"
        if first:
            logger.error("node session %s lost: %s", self.session, reason)
        on_epoch = self._on_epoch
        if on_epoch is not None:
            on_epoch(reason)

    # -------------------------------------------------------------------- ops

    def commit(self, items: list[CommitItem]) -> CommitResponse:
        """COMMIT until its result is known."""
        session, epoch = self._ids()
        response: CommitResponse = self._call_op(
            MessageType.COMMIT,
            CommitRequest(
                session=session,
                server_epoch=epoch,
                op=PLACEHOLDER_OP,
                items=items,
            ),
            len(items),
        )
        return response

    def retire(self, items: list[KeyLocation]) -> RetireResponse:
        """RETIRE until its result is known."""
        session, epoch = self._ids()
        response: RetireResponse = self._call_op(
            MessageType.RETIRE,
            RetireRequest(
                session=session,
                server_epoch=epoch,
                op=PLACEHOLDER_OP,
                items=items,
            ),
            len(items),
        )
        return response

    def worker_exit(
        self, workers: list[WorkerRef], cause: ExitCause
    ) -> WorkerExitResponse:
        """WORKER_EXIT until its result is known."""
        session, epoch = self._ids()
        response: WorkerExitResponse = self._call_op(
            MessageType.WORKER_EXIT,
            WorkerExitRequest(
                session=session,
                server_epoch=epoch,
                op=PLACEHOLDER_OP,
                workers=workers,
                cause=cause,
            ),
            len(workers),
        )
        return response

    def recover_list(self, pool_id: str) -> list[RecoverItem]:
        """All committed locations of an adopted pool (NODE_RECOVER_LIST)."""
        items: list[RecoverItem] = []
        cursor = None
        pause = RESEND_PAUSE_S
        while True:
            if self._stop.is_set():
                raise ServerStopped("stopped while listing an adopted pool")
            session, epoch = self._ids()
            try:
                response = self._rpc.call(
                    MessageType.NODE_RECOVER_LIST,
                    NodeRecoverListRequest(
                        session=session,
                        server_epoch=epoch,
                        pool_id=pool_id,
                        cursor=cursor,
                    ),
                )
            except RpcUnknownError as e:
                logger.warning("NODE_RECOVER_LIST %s: %s; trying again", pool_id, e)
                self._stop.wait(pause)
                pause = min(pause * 2, RESEND_PAUSE_MAX_S)
                continue
            if response.status == Status.BUSY:
                self._stop.wait(pause)
                continue
            if response.status == Status.EPOCH:
                if self._renew(session) is False:
                    self._lose_epoch(response.error)
                    raise EpochChanged(response.error)
                self._stop.wait(pause)
                continue
            if response.status != Status.OK:
                raise NodeOpenError(
                    f"NODE_RECOVER_LIST {pool_id}: {response.status} {response.error}"
                )
            items.extend(response.items)
            if response.next_cursor is None:
                return items
            cursor = response.next_cursor

    def _call_op(
        self, msg_type: MessageType, request, count: int, *, tracked: bool = True
    ):
        """Resend unanswered requests and BUSY in the same MaruServer run.
        UNKNOWN resolves the op with a ReplyError. UNPIN resends pin ids."""
        if not 1 <= count <= MAX_BATCH:
            raise ValueError(f"{count} items; a request carries 1..{MAX_BATCH}")
        if self.epoch_lost:
            raise EpochChanged("the node session is gone")
        if tracked:
            request = self._origin.stamp(request)
        seq = request.op.seq if tracked else None
        pause = RESEND_PAUSE_S
        attempt = 0
        while True:
            if self._stop.is_set():
                raise ServerStopped(f"{msg_type.name} op {seq} left unresolved")
            if attempt:
                # may wait while _renew holds the lock during NODE_OPEN
                with self._renew_lock:
                    session = self.session
                if self.epoch_lost:
                    if tracked:
                        self._origin.resolved(seq)
                    raise EpochChanged(f"{msg_type.name} op {seq}: session lost")
                if session != request.session:  # renewed meanwhile
                    request = dataclasses.replace(request, session=session)
                self.resends += 1
                if tracked:
                    request = self._origin.refresh(request)
            attempt += 1
            try:
                response = self._rpc.call(msg_type, request)
            except RpcUnknownError as e:
                logger.warning(
                    "%s op %s: result unknown (%s); sending the same request again",
                    msg_type.name,
                    seq,
                    e,
                )
                self._stop.wait(pause)
                pause = min(pause * 2, RESEND_PAUSE_MAX_S)
                continue
            if response.status == Status.BUSY:
                self._stop.wait(pause)
                pause = min(pause * 2, RESEND_PAUSE_MAX_S)
                continue
            if response.status == Status.EPOCH:
                renewed = self._renew(request.session)
                if renewed is False:
                    if tracked:
                        self._origin.resolved(seq)  # a new server keeps no record
                    self._lose_epoch(response.error)
                    raise EpochChanged(response.error)
                if renewed is None:
                    self._stop.wait(pause)
                    pause = min(pause * 2, RESEND_PAUSE_MAX_S)
                # The same op under a renewed session (the digest leaves it out)
                continue
            if tracked:
                self._origin.resolved(seq)
            if response.status == Status.UNKNOWN:
                raise ReplyError(response.error or f"{msg_type.name} outcome unknown")
            if (
                response.status == Status.OK
                and msg_type
                not in (MessageType.NODE_POOL_ADD, MessageType.NODE_POOL_REMOVE)
                and len(response.items) != count
            ):
                logger.error(
                    "%s op %s: %d results for %d items",
                    msg_type.name,
                    seq,
                    len(response.items),
                    count,
                )
                raise ReplyError(f"{msg_type.name}: {len(response.items)} results")
            return response

    @property
    def op_origin(self) -> OpOrigin:
        return self._origin
