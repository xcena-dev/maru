# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""ServerConn: the worker session with MaruServer.

Reopening with the same incarnation keeps pins unless the server epoch
changed. A lookup or probe never waits for a reopen and is never resent: on
EPOCH it misses, and the heartbeat thread reopens the session. A lookup with
an unknown result is resent with the same op in the background and its pins
released. Foreground lookups and probes miss while a lookup is unresolved,
the server is down, or the session is reopening or refused.
"""

import dataclasses
import logging
import threading
import time
from collections.abc import Callable

from maru_common.ms_rpc import (
    PLACEHOLDER_OP,
    MsRpcClient,
    OpOrigin,
    RpcConnectionError,
    RpcUnknownError,
)
from maru_common.protocol import (
    LookupAndPinRequest,
    LookupAndPinResponse,
    LookupAnswer,
    MessageType,
    ProbeRequest,
    ProbeResponse,
    UnpinRequest,
    WorkerCloseRequest,
    WorkerHeartbeatRequest,
    WorkerHeartbeatResponse,
    WorkerOpenRequest,
)
from maru_common.storage_types import (
    MAX_BATCH,
    WORKER_OPEN_PROTOCOL,
    ItemOutcome,
    ItemResult,
    Key,
    SessionRole,
    Status,
    StorageUnavailableError,
)

from .storage_conn import AttachRefusedError

logger = logging.getLogger(__name__)

# How long a worker waits quietly for MaruServer to know its node run (until
# a WORKER_OPEN told the session TTL)
NODE_RUN_WARN_S = 30.0
# Heartbeat interval while MaruServer does not answer
DOWN_POLL_S = 0.5
# The heartbeat logs an unexpected error of one type this often at most
LOOP_ERROR_LOG_S = 30.0


@dataclasses.dataclass(frozen=True)
class WorkerIdentity:
    engine_id: str
    dp_index: int
    tp_rank: int
    incarnation: str
    namespace: str


class NodeRunUnknownError(StorageUnavailableError):
    """A new MaruServer does not know the node run this worker is attached
    to yet; the session opens once the node opens its run there."""


class ServerConn:
    def __init__(
        self,
        url: str,
        identity: WorkerIdentity,
        *,
        node_id: str,
        node_epoch: str,
        pid: int,
        pid_start: int,
        timeout_s: float,
        lookup_timeout_s: float = 2.0,
        role: SessionRole = SessionRole.WORKER,
        attached_epoch: Callable[[], str | None] | None = None,
    ):
        self.url = url
        self.identity = identity
        # A probe session (a scheduler) may only PROBE
        self.role = role
        self.node_id = node_id
        self.node_epoch = node_epoch
        self._attached_epoch = attached_epoch if role == SessionRole.WORKER else None
        self.pid = pid
        self.pid_start = pid_start
        self._rpc = MsRpcClient(url, timeout_s=timeout_s, name=f"maru-{role.value}-rpc")
        self._lookup_timeout_s = lookup_timeout_s
        self._lock = threading.RLock()
        # One WORKER_OPEN at a time, from request to applied response; the
        # stale-node callback may reopen from inside one (same thread)
        self._open_lock = threading.RLock()
        self.session: str | None = None
        self.server_epoch: str | None = None
        # The node run the open session is attached to
        self.session_node_epoch: str | None = None
        self.heartbeat_s = 0.0
        self.session_ttl_s = 0.0
        self._origin: OpOrigin | None = None
        # Lookups whose result is unknown: op seq -> request
        self._unresolved: dict[int, LookupAndPinRequest] = {}
        # Pins to unpin that MaruServer has not confirmed yet
        self._unpins: list[tuple[str | None, str]] = []
        self.on_ssd_refusal = lambda: None
        self.ended_epochs = set()
        self.ended_runs = set()
        self.suspect_sessions = set()
        self._frozen = threading.Event()
        self._stop = threading.Event()
        self._beat = threading.Event()  # wakes the heartbeat loop
        self._reopen = False
        # A refused session cannot serve lookups.
        self._refused = False
        # Maru is off on this worker: the session is never opened again
        self._no_reopen = False
        self._opens = 0  # successful WORKER_OPENs
        self._thread: threading.Thread | None = None
        self._resolver: threading.Thread | None = None
        self._wake = threading.Event()
        # Lookups miss while the MaruServer connection is down.
        self._down = False
        self.on_refused: Callable[[AttachRefusedError], None] | None = None
        self.on_server_epoch: list = []
        # Called with the node epoch MaruServer no longer accepts
        self.on_stale_node: list = []
        # Called once MaruServer answered UNPINs
        self.on_unpinned: list = []
        self.late_hits = 0

    # ---------------------------------------------------------------- session

    def open(self, if_session: str | None = None) -> None:
        """WORKER_OPEN; StorageUnavailableError if unreachable or refused
        (NodeRunUnknownError while a new MaruServer does not know the node
        run yet). Opens run one at a time, so a late answer never takes the server
        epoch back. With ``if_session``, only if that is still the session
        once it is this open's turn."""
        with self._open_lock:
            if if_session is not None and self.session != if_session:
                return
            self._open()

    def _open(self) -> None:
        if self._frozen.is_set():
            raise StorageUnavailableError("worker stopped")
        if not self._on_attached_run(self.node_epoch):
            raise StorageUnavailableError("waiting for the attached node run")
        self.prepare_read_thread()
        if self._no_reopen:
            raise StorageUnavailableError("the session is not opened again")
        request = WorkerOpenRequest(
            node_id=self.node_id,
            node_epoch=self.node_epoch,
            engine_id=self.identity.engine_id,
            dp_index=self.identity.dp_index,
            tp_rank=self.identity.tp_rank,
            pid=self.pid,
            pid_start=self.pid_start,
            incarnation=self.identity.incarnation,
            namespace=self.identity.namespace,
            role=self.role,
            protocol=WORKER_OPEN_PROTOCOL,
            capabilities=[],
        )
        try:
            response = self._rpc.call(MessageType.WORKER_OPEN, request)
        except RpcUnknownError as e:
            self._set_down(True, e)
            raise StorageUnavailableError(f"WORKER_OPEN: {e}") from e
        self._set_down(False)
        if response.status != Status.OK:
            old = self.server_epoch
            if old and response.server_epoch and old != response.server_epoch:
                self.ended_epochs.add(old)
                for callback in self.on_server_epoch:
                    callback(old, response.server_epoch)
            elif (
                old and response.status == Status.EPOCH and response.server_epoch == old
            ):
                self.ended_runs.add((old, request.node_epoch))
                self.on_ssd_refusal()
        if response.status == Status.EPOCH:
            # Refused for this node epoch: the stale-node callback may reopen
            # on the run the UDS is attached to
            with self._lock:
                self._reopen = True
                generation = self._opens
            for callback in self.on_stale_node:
                callback(request.node_epoch)
            with self._lock:
                if self._opens != generation:
                    return  # a nested open succeeded
        if response.status != Status.OK:
            with self._lock:
                self._refused = True
                # A MaruServer other than ours, and our node run is still the
                # one attached: the node has not opened its run there yet
                unknown_run = (
                    response.status == Status.EPOCH
                    and bool(response.server_epoch)
                    and response.server_epoch != self.server_epoch
                    and self.node_epoch == request.node_epoch
                )
            reason = f"WORKER_OPEN refused: {response.status} {response.error}"
            # Explicit worker_open refusals carry the server epoch.
            if response.status == Status.REJECTED and response.server_epoch:
                self.stop_reopening()
                refusal = AttachRefusedError(reason)
                if self.on_refused is not None:
                    self.on_refused(refusal)
                raise refusal
            self._poll_soon()
            error = NodeRunUnknownError if unknown_run else StorageUnavailableError
            raise error(reason)
        with self._lock:
            self._reopen = self._refused = False
            self._opens += 1
            old_epoch = self.server_epoch
            self.session = response.worker_session
            self.server_epoch = response.server_epoch
            self.session_node_epoch = request.node_epoch
            self.heartbeat_s = response.heartbeat_s
            self.session_ttl_s = response.session_ttl_s
            if old_epoch != response.server_epoch:
                # A new MaruServer has no record of earlier ops
                self._origin = OpOrigin(self.identity.incarnation)
                self._unresolved.clear()
                self._unpins.clear()
        if old_epoch is not None and old_epoch != response.server_epoch:
            logger.warning(
                "MaruServer restarted (epoch %s -> %s); pins of the old epoch "
                "are gone with it",
                old_epoch,
                response.server_epoch,
            )
            for callback in self.on_server_epoch:
                callback(old_epoch, response.server_epoch)

    def move_to(self, node_epoch: str, pid: int, pid_start: int) -> None:
        """Reopen under a new node epoch (pins move); retried until it works."""
        try:
            with self._open_lock:
                if self.node_epoch == node_epoch:
                    return
                with self._lock:
                    self.node_epoch = node_epoch
                    self.pid, self.pid_start = pid, pid_start
                    self._reopen = True
                self._open()
        except NodeRunUnknownError as e:
            logger.info("the node run is not open at MaruServer yet: %s", e)
        except StorageUnavailableError as e:
            logger.warning("reopening the worker session: %s", e)

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._loop, name="maru-worker-heartbeat", daemon=True
        )
        self._resolver = threading.Thread(
            target=self._resolve_loop, name="maru-worker-resolve", daemon=True
        )
        self._thread.start()
        self._resolver.start()

    def stop_reopening(self) -> None:
        """Never open the session again (Maru is off on this worker);
        heartbeats and UNPINs go on while it lasts."""
        with self._lock:
            self._no_reopen = True
        self._beat.set()

    def freeze(self):
        """Keep pins and stop background ownership changes after CUDA failure."""
        self._frozen.set()
        self._no_reopen = True
        self._stop.set()
        self._wake.set()
        self._beat.set()

    def close(self, goodbye: bool = True) -> bool:
        """Flush UNPINs and stop; with ``goodbye`` also WORKER_CLOSE (only after
        every GPU copy ended). Neither waits on a MaruServer that is down.

        Returns:
            Whether MaruServer holds nothing of the session: WORKER_CLOSE was
            answered OK, or no session was opened.
        """
        if self._frozen.is_set():
            self._rpc.close()
            return False
        self._stop.set()
        self._wake.set()
        self._beat.set()
        for thread in (self._thread, self._resolver):
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=5.0)
        session, epoch = self.session, self.server_epoch
        if self._down:
            self._rpc.close()
            return session is None
        if session is not None:
            self._flush_unpins()
        ended = session is None
        if goodbye and session is not None and epoch is not None:
            try:
                response = self._rpc.call(
                    MessageType.WORKER_CLOSE,
                    WorkerCloseRequest(session=session, server_epoch=epoch),
                )
                ended = response.status == Status.OK
            except RpcUnknownError as e:
                logger.warning("WORKER_CLOSE unanswered: %s", e)
        self._rpc.close()
        return ended

    def _on_attached_run(self, epoch: str | None) -> bool:
        return self._attached_epoch is None or epoch == self._attached_epoch()

    def _reopen_due(self) -> bool:
        return self._reopen and self._on_attached_run(self.node_epoch)

    def _reopen_if_due(self) -> None:
        with self._open_lock:
            if self._reopen_due():
                self._open()

    def _loop(self) -> None:
        """Heartbeat only; lookups and UNPINs are resolved on their own thread.
        Polls faster while MaruServer is down or the session is to reopen."""
        failing = False
        unknown_since: float | None = None  # MaruServer has not known the run since
        warned = False
        last_logged: dict[type, float] = {}
        while True:
            self._beat.wait(
                DOWN_POLL_S
                if self._down or self._reopen_due()
                else self.heartbeat_s or 1.0
            )
            self._beat.clear()
            if self._stop.is_set():
                return
            if self._no_reopen and self._reopen:
                return  # the session is gone and is not opened again
            try:
                self._reopen_if_due()
                failing = False
                unknown_since, warned = None, False
                session, epoch = self._ids()
                try:
                    response = self._rpc.call(
                        MessageType.WORKER_HEARTBEAT,
                        WorkerHeartbeatRequest(session=session, server_epoch=epoch),
                    )
                except RpcUnknownError as e:
                    self._set_down(True, e)
                    continue
                self._set_down(False)
                if response.status == Status.EPOCH:
                    self._reopen_soon(session)
                    self._reopen_if_due()
            except (RpcUnknownError, StorageUnavailableError) as e:
                if isinstance(e, NodeRunUnknownError):
                    now = time.monotonic()
                    if unknown_since is None:
                        unknown_since = now
                        logger.info("waiting for the node run at MaruServer: %s", e)
                    elif not warned and now - unknown_since > (
                        self.session_ttl_s or NODE_RUN_WARN_S
                    ):
                        warned = True
                        logger.warning(
                            "the node run has not opened at MaruServer for %.0f s; "
                            "lookups miss until it does",
                            now - unknown_since,
                        )
                elif not self._down and not failing:
                    logger.warning("worker heartbeat: %s", e)
                failing = True
            except Exception as e:
                # A callback failed: the thread goes on, or lookups would miss
                # for good while the session is to reopen
                now = time.monotonic()
                kind = type(e)
                if now - last_logged.get(kind, -LOOP_ERROR_LOG_S) >= LOOP_ERROR_LOG_S:
                    last_logged[kind] = now
                    logger.exception("worker heartbeat failed")

    def heartbeat_once(self) -> bool:
        """One WORKER_HEARTBEAT; whether it was answered OK."""
        try:
            session, epoch = self._ids()
            response: WorkerHeartbeatResponse = self._rpc.call(
                MessageType.WORKER_HEARTBEAT,
                WorkerHeartbeatRequest(session=session, server_epoch=epoch),
            )
        except RpcUnknownError as e:
            self._set_down(True, e)
            return False
        except StorageUnavailableError:
            return False
        self._set_down(False)
        return response.status == Status.OK

    @property
    def down(self) -> bool:
        """Whether the connection or heartbeat found MaruServer unavailable."""
        return self._down

    def _poll_soon(self) -> None:
        """Cut the heartbeat's long wait short; the loop itself waits briefly
        anyway while down or reopening."""
        if threading.current_thread() is not self._thread:
            self._beat.set()

    def _set_down(self, down: bool, error: Exception | None = None) -> None:
        with self._lock:
            changed, self._down = self._down != down, down
        if changed and down:
            logger.warning(
                "MaruServer does not answer (%s); lookups miss until it does", error
            )
            self._poll_soon()
        elif changed:
            logger.info("MaruServer answers again")
            self._wake.set()  # resolve and unpin what waited

    def _ids(self) -> tuple[str, str]:
        """(session, server_epoch) of the open session."""
        with self._lock:
            session, epoch = self.session, self.server_epoch
        if session is None or epoch is None:
            raise StorageUnavailableError("the worker session is not open")
        return session, epoch

    def _resolve_loop(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self.heartbeat_s or 1.0)
            self._wake.clear()
            if self._stop.is_set():
                return
            if self._down:
                continue  # the heartbeat finds out when to go on
            try:
                self._resolve_lookup()
                self._flush_unpins()
            except Exception:
                logger.exception("resolving lookups failed")

    def _reopen_after_epoch(self, epoch: str, session: str) -> bool:
        """Reopen after EPOCH to a background request of ``epoch`` on
        ``session``, unless the session moved on already; whether the session
        is at that server epoch still."""
        self.open(if_session=session)
        with self._lock:
            return self.server_epoch == epoch

    def _reopen_soon(self, session: str) -> None:
        """Wake the heartbeat for EPOCH on the current session and node run."""
        with self._lock:
            if self.session != session:
                return
            self._reopen = True
            if self._reopen_due():
                self._poll_soon()

    # ----------------------------------------------------------------- lookup

    def prepare_read_thread(self) -> None:
        """Connect the calling thread's PROBE and LOOKUP_AND_PIN socket."""
        try:
            self._rpc.prepare_thread()
        except RpcUnknownError as e:
            raise StorageUnavailableError(f"read socket: {e}") from e

    def lookup_and_pin(self, keys: list[str], *, with_session=False, deadline=None):
        """One LOOKUP_AND_PIN of ``keys`` in this session's namespace: the
        answer, the server epoch whose pins it holds and the node run it was
        answered under; None when unknown or unavailable. One RPC at most:
        never resent, never waits for a reopen.
        """
        if not 0 < len(keys) <= MAX_BATCH:
            raise ValueError(f"{len(keys)} keys; a lookup carries 1..{MAX_BATCH}")
        with self._lock:
            if self._down or self._refused or self._reopen or self._unresolved:
                return None
            origin = self._origin
            if origin is None or self.session is None or self.server_epoch is None:
                return None  # not open
            node_epoch = self.session_node_epoch
            request = origin.stamp(
                LookupAndPinRequest(
                    session=self.session,
                    server_epoch=self.server_epoch,
                    op=PLACEHOLDER_OP,
                    namespace=self.identity.namespace,
                    keys=list(keys),
                )
            )
        result = self._send_lookup(
            origin, request, node_epoch, background=False, deadline=deadline
        )
        return (
            (*result, request.session)
            if with_session and result is not None
            else result
        )

    def _send_lookup(
        self,
        origin: OpOrigin,
        request: LookupAndPinRequest,
        node_epoch: str | None,
        background: bool,
        deadline: float | None = None,
    ) -> tuple[LookupAnswer, str, str | None] | None:
        """Send a lookup; only a ``background`` resend reopens the session on
        EPOCH and sends it again."""
        seq = request.op.seq
        for _ in range(2):
            if self._frozen.is_set():
                return None
            timeout = None if background else self._lookup_timeout_s
            if deadline is not None:
                timeout = min(timeout, deadline - time.monotonic())
                if timeout <= 0:
                    origin.resolved(seq)
                    return None
            try:
                response: LookupAndPinResponse = self._rpc.call(
                    MessageType.LOOKUP_AND_PIN,
                    request,
                    timeout_s=timeout,
                )
            except RpcUnknownError as e:
                logger.warning("LOOKUP_AND_PIN op %d: result unknown (%s)", seq, e)
                with self._lock:
                    if origin is self._origin:
                        self._unresolved[seq] = request
                if isinstance(e, RpcConnectionError):
                    self._set_down(True, e)
                elif not background:
                    self._wake.set()
                return None
            if response.status == Status.EPOCH:
                self.suspect_sessions.add(request.session)
                self.on_ssd_refusal()
            if response.status == Status.EPOCH and not background:
                # Not run, so it holds no pins
                origin.resolved(seq)
                self._reopen_soon(request.session)
                return None
            if response.status == Status.EPOCH:
                try:
                    self._reopen_after_epoch(request.server_epoch, request.session)
                except StorageUnavailableError as e:
                    if isinstance(e, NodeRunUnknownError):
                        logger.debug("reopening the worker session: %s", e)
                    else:
                        logger.warning("reopening the worker session: %s", e)
                    with self._lock:
                        if origin is self._origin:
                            self._unresolved[seq] = request
                    return None
                with self._lock:
                    # Only to the MaruServer and ledger that stamped it
                    same = (
                        origin is self._origin
                        and self.server_epoch == request.server_epoch
                    )
                    session, node_epoch = self.session, self.session_node_epoch
                if not same or session is None:
                    return None  # the op and its pins are gone with the server
                # The digest leaves out the session
                request = dataclasses.replace(request, session=session)
                continue
            if response.status == Status.BUSY:
                with self._lock:
                    if origin is self._origin:
                        self._unresolved[seq] = request
                        if not background:
                            self._wake.set()
                return None
            with self._lock:
                origin.resolved(seq)
                if origin is self._origin:
                    self._unresolved.pop(seq, None)
            answer = response.unpack()
            if response.status != Status.OK or len(answer) != len(request.keys):
                logger.error(
                    "LOOKUP_AND_PIN op %d: %s %s (%d results for %d keys)",
                    seq,
                    response.status,
                    response.error,
                    len(answer),
                    len(request.keys),
                )
                if response.status == Status.OK:
                    self.unpin(answer.pins(), epoch=request.server_epoch)
                return None
            return answer, request.server_epoch, node_epoch
        # EPOCH again after reopening: not run; resent in the background
        with self._lock:
            if origin is self._origin:
                self._unresolved[seq] = request
        return None

    def _resolve_lookup(self) -> None:
        """Replay one lookup so queued UNPINs can go between replays."""
        with self._lock:
            origin = self._origin
            if not self._unresolved or origin is None:
                return
            session, epoch = self._ids()
            node_epoch = self.session_node_epoch
            request = origin.refresh(
                dataclasses.replace(
                    next(iter(self._unresolved.values())),
                    session=session,
                    server_epoch=epoch,
                )
            )
        answered = self._send_lookup(origin, request, node_epoch, background=True)
        if answered is None:
            return  # still no answer; try again next beat
        pins = answered[0].pins(hits_only=True)
        self.late_hits += len(pins)
        if pins:
            self.unpin(pins, epoch=answered[1])
        with self._lock:
            if self._unresolved:
                self._wake.set()

    def unresolved_lookups(self) -> int:
        with self._lock:
            return len(self._unresolved)

    def residency_scope(self) -> str | None:
        """The open session while PROBE can use it; every WORKER_OPEN opens
        a new one. None while MaruServer is down or the session is to reopen
        or refused."""
        with self._lock:
            if (
                self._down
                or self._refused
                or self._reopen
                or not self._on_attached_run(self.session_node_epoch)
            ):
                return None
            return self.session

    def probe(
        self, keys: list[Key], *, with_locations: bool = False
    ) -> list[ItemOutcome] | None:
        """PROBE (no pins); None when unavailable. One RPC at most: never
        resent, never waits for a reopen."""
        if not 0 < len(keys) <= MAX_BATCH:
            raise ValueError(f"{len(keys)} keys; a probe carries 1..{MAX_BATCH}")
        if (
            self._down
            or self._refused
            or self._reopen
            or self._unresolved
            or not self._on_attached_run(self.session_node_epoch)
        ):
            return None
        try:
            session, epoch = self._ids()
            response: ProbeResponse = self._rpc.call(
                MessageType.PROBE,
                ProbeRequest(
                    session=session,
                    server_epoch=epoch,
                    items=list(keys),
                    with_locations=with_locations,
                ),
                timeout_s=self._lookup_timeout_s,
            )
        except RpcConnectionError as e:
            self._set_down(True, e)
            return None
        except RpcUnknownError:
            return None
        except StorageUnavailableError as e:
            logger.warning("PROBE: %s", e)
            return None
        if response.status == Status.EPOCH:
            self.suspect_sessions.add(session)
            self.on_ssd_refusal()
            self._reopen_soon(session)
            return None
        if response.status != Status.OK or len(response.items) != len(keys):
            logger.error("PROBE: %s %s", response.status, response.error)
            return None
        return response.items

    # ------------------------------------------------------------------ unpin

    def unpin(self, pin_ids: list[str], *, epoch=None) -> None:
        """Queue pins for UNPIN; the resolver thread sends them at once, so
        the caller never waits on MaruServer."""
        if pin_ids and not self._frozen.is_set():
            with self._lock:
                epoch = self.server_epoch if epoch is None else epoch
                if epoch != self.server_epoch or epoch in self.ended_epochs:
                    return
                self._unpins.extend((epoch, pin) for pin in pin_ids)
            self._wake.set()

    def _flush_unpins(self) -> bool:
        if self._frozen.is_set():
            return False
        with self._lock:
            session, epoch = self.session, self.server_epoch
            if epoch in self.ended_epochs:
                self._unpins.clear()
            pins = [pin for source, pin in self._unpins if source == epoch]
        if not pins:
            return True
        if session is None or epoch is None:
            return False  # not open: sent once it is
        for i in range(0, len(pins), MAX_BATCH):
            if self._frozen.is_set():
                return False
            batch = pins[i : i + MAX_BATCH]
            try:
                response = self._rpc.call(
                    MessageType.UNPIN,
                    UnpinRequest(session=session, server_epoch=epoch, pin_ids=batch),
                )
            except RpcUnknownError as e:
                logger.warning("UNPIN: %s; sent again later", e)
                return False
            if response.status == Status.EPOCH:
                try:
                    same = self._reopen_after_epoch(epoch, session)
                except StorageUnavailableError:
                    return False
                if not same:
                    return True  # open() dropped them: gone with the old server
                return self._flush_unpins()
            if response.status != Status.OK:
                logger.error("UNPIN refused: %s %s", response.status, response.error)
            else:
                refused = [
                    pin
                    for pin, outcome in zip(batch, response.items, strict=False)
                    if outcome.result != ItemResult.OK
                ]
                if refused:
                    # Not this session's pins: nothing to retry
                    logger.error(
                        "UNPIN refused for %d pins: %s", len(refused), refused[:4]
                    )
            with self._lock:
                done = {(epoch, pin) for pin in batch}
                self._unpins = [p for p in self._unpins if p not in done]
            for callback in self.on_unpinned:
                callback()
        return True

    def pending_unpins(self) -> int:
        with self._lock:
            return len(self._unpins)

    def unpin_pending(self, pin_ids: set[str]) -> set[str]:
        """Those of ``pin_ids`` still queued for UNPIN (not answered yet)."""
        with self._lock:
            return pin_ids.intersection(pin for _, pin in self._unpins)
