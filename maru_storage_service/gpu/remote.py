# SPDX-License-Identifier: Apache-2.0
"""One GPU run's memory-node control stream and worker credit ledger."""

import dataclasses
import errno
import logging
import os
import socket
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import partial

from maru_common.ms_rpc import PLACEHOLDER_OP, OpOrigin, RpcUnknownError
from maru_common.node_protocol import (
    AbortResponse,
    CreditResponse,
    CreditReturnResponse,
    HintResponse,
    Notify,
    PeerClosedError,
    PeerPageResponse,
    Peers,
    ReadJoinResponse,
    WriteDoneResponse,
)
from maru_common.remote_protocol import (
    OP_WINDOW_FULL,
    REMOTE_WIRE_VERSION,
    WRITE_DOMAIN_CLOSED,
    AgentMetadata,
    AgentsRequest,
    CancelRequest,
    FenceDomainRequest,
    FenceResult,
    GrantReady,
    HelloRefusal,
    HelloRequest,
    PingRequest,
    ReaderExitRequest,
    RemoteHintRequest,
    RemoteWriteDoneRequest,
    ReserveRequest,
    TransferEnd,
    UnstageRequest,
    Written,
    peer_origin,
)
from maru_common.remote_protocol import (
    RemoteMessageType as Code,
)
from maru_common.serializer import bounded_page
from maru_common.storage_types import (
    GRANT_PROGRESS_CAPABILITY,
    MAX_BATCH,
    MAX_POOLS_PER_NODE,
    MEMORY_CAPABILITY,
    POOL_GROWTH_CAPABILITY,
    POOL_RECLAIM_CAPABILITY,
    SSD_REMOTE_CAPABILITY,
    STAGED_STORE_CAPABILITY,
    HintAction,
    ItemOutcome,
    ItemResult,
    NotifyKind,
    ReadPeer,
    Status,
)
from maru_handler.hints import MAX_HINT_RANGES, MemoryHints
from maru_remote.auth import load_key
from maru_remote.checked import require_checked_transport

from ..grant_turns import GrantTurns
from ..op_ledger import LedgerEntry
from ..ports import ServerStopped
from ..remote_client import NotSentError, RemoteConnection
from .remote_stage import StageRelay
from .remote_workers import RemoteWorkers
from .workers import WorkerOps

logger = logging.getLogger(__name__)


_RETRY_OPEN_ERRNOS = {
    errno.ECONNABORTED,
    errno.ECONNREFUSED,
    errno.ECONNRESET,
    errno.EPIPE,
    errno.EHOSTDOWN,
    errno.EHOSTUNREACH,
    errno.ENETDOWN,
    errno.ENETUNREACH,
}


class MemoryNodeBusyError(ConnectionError):
    """The memory node cannot accept this run's HELLO yet."""


def _same_or_later(old, new):
    """Whether ``new`` may follow ``old``, a row of the same pool: the same
    row again, a lower registration (never selected), or a higher one on the
    same registered range."""
    if new.pool_registration != old.pool_registration:
        return new.pool_registration < old.pool_registration or (
            new.kind,
            new.base,
            new.metadata,
        ) == (old.kind, old.base, old.metadata)
    return new == old


class LeaseReleases:
    """What ends a read lease and only the GPU service knows: a worker's exit,
    and a READY answer its worker never got. Kept until the memory peer
    acknowledges it. They outlive the run: each new link sends them again."""

    def __init__(self):
        self._lock = threading.Lock()
        # Key -> message code, request and the link it last went out on
        self._pending = {}
        self._link = None

    def link(self, conn, post):
        """Send what is pending on ``conn``; ``post`` runs a send off the
        caller's thread."""
        with self._lock:
            self._link = conn, post
        conn.on_close(partial(self._unlink, conn))
        self._flush()

    def _unlink(self, conn):
        with self._lock:
            if self._link is not None and self._link[0] is conn:
                self._link = None

    def reader_exit(self, incarnation):
        self._add(incarnation, Code.READER_EXIT, ReaderExitRequest(incarnation))

    def not_posted(self, incarnation, items):
        """Return the leases ``items`` name; their numbers are never reused."""
        key = items[0].epoch, items[0].lease
        self._add(key, Code.UNSTAGE, UnstageRequest(incarnation, items))

    def _add(self, key, code, request):
        with self._lock:
            self._pending.setdefault(key, (code, request, None))
        self._flush()

    def _flush(self):
        with self._lock:
            if self._link is None:
                return
            conn, post = self._link
            due = [
                (key, code, request)
                for key, (code, request, sent) in self._pending.items()
                if sent is not conn
            ]
            for key, code, request in due:
                self._pending[key] = code, request, conn
        for item in due:
            try:
                post(self._send, conn, *item)
            except RuntimeError:  # the run is stopping: the next link sends it
                pass

    def _send(self, conn, key, code, request):
        def answered(reply):
            if not isinstance(reply, ConnectionError) and reply.status == Status.OK:
                with self._lock:
                    self._pending.pop(key, None)

        conn.submit(code, request, answered)


class RemoteControl:
    def __init__(self, run, notify):
        self.run, self.notify = run, notify
        self.options = run.config.top.options
        self.writer_setup_timeout_s = max(
            self.options["timeout_s"], self.options["writer_setup_timeout_s"]
        )
        self.origin = OpOrigin(peer_origin(run.config.node_id, run.node_epoch))
        self.relay = None
        self.peers = []
        self.grant_progress = False
        self.staged_store = False
        # The memory node registers a pool again for another page size
        self.pool_reclaim = False
        self.hint_actions = []
        self._wait_retry_at = 0.0
        self.connection = None
        self.lock = threading.RLock()
        self.stopping = threading.Event()
        self.thread = None

    def open(self):
        require_checked_transport(os.environ)
        run = self.run
        request = HelloRequest(
            REMOTE_WIRE_VERSION,
            run.config.node_id,
            run.node_epoch,
            run.server.host_boot_id,
            os.getpid(),
            run.server.server_epoch,
            "",
            b"",
            run.config.page_size,
            1,
            [
                *run.capabilities(),
                STAGED_STORE_CAPABILITY,
                *([POOL_RECLAIM_CAPABILITY] if run.dynamic else []),
            ],
            grant_progress=True,
        )
        conn, hello = RemoteConnection.open(
            self.options["url"],
            load_key(self.options["key_file"]),
            request,
            self.options["timeout_s"],
            interrupted=run._interrupted,
        )
        self.connection = conn
        if hello.status != Status.OK:
            conn.close()
            why = hello.refusal or hello.error or "no reason given"
            if hello.refusal == HelloRefusal.PAGE_SIZE:
                why += f" (this node's page_size is {run.config.page_size})"
            elif hello.refusal == HelloRefusal.DUPLICATE:
                why += f" (memory node {hello.node_id} already serves this run)"
            elif hello.refusal == HelloRefusal.SERVER_EPOCH:
                why += (
                    " (check that both StorageServices use the same MaruServer, "
                    f"GPU uses {run.config.server})"
                )
            reason = f"memory node refused HELLO ({hello.status.value}): {why}"
            if hello.status == Status.BUSY:
                raise MemoryNodeBusyError(reason)
            raise ConnectionError(reason)
        self.dynamic = POOL_GROWTH_CAPABILITY in hello.capabilities
        # The exported location, not a capability bit, picks the read path
        stage = hello.stage
        page = run.config.page_size
        if (
            hello.server_epoch != run.server.server_epoch
            or not hello.node_id
            or not hello.node_epoch
            or MEMORY_CAPABILITY not in hello.capabilities
            or (not stage and run.dynamic != self.dynamic)
            or (not self.dynamic and not hello.pools and not stage)
            or (
                stage
                and (
                    SSD_REMOTE_CAPABILITY not in hello.capabilities
                    or STAGED_STORE_CAPABILITY not in hello.capabilities
                    or self.dynamic
                    or hello.pools
                    or not hello.agent_metadata
                    or not hello.agent_name
                    or not stage.valid(page)
                )
            )
            or not hello.boot
            or any(p.pool_registration <= 0 for p in hello.pools)
        ):
            conn.close()
            raise ConnectionError("memory node HELLO incomplete")
        # Full agent metadata includes every registered pool.
        self.staged_store = STAGED_STORE_CAPABILITY in hello.capabilities
        self.grant_progress = GRANT_PROGRESS_CAPABILITY in hello.capabilities
        self.pool_reclaim = POOL_RECLAIM_CAPABILITY in hello.capabilities
        conn.on_grant_ready = self.notify
        self.hint_actions = hello.hint_actions
        self.peers = [
            ReadPeer(
                hello.node_id,
                hello.node_epoch,
                hello.agent_name,
                hello.agent_metadata
                if self.dynamic or stage
                else (hello.agent_metadata or hello.pools[0].metadata),
                hello.pools,
                hello.boot,
                1,
                True,
                self.dynamic,
                stage,
            )
        ]
        if stage:
            self.relay = StageRelay(conn, self.peers[0], page, run.lease_releases)
            run.local.relay = self.relay
            run.local.transfer_defaults.async_load = True
        if self.dynamic and hello.pool_version:
            self._sync_pools(hello.pool_version)
        run.server.memory_peer = (hello.node_id, hello.node_epoch)
        conn.on_close(self.lost)
        self.thread = threading.Thread(
            target=self._ping, name="maru-remote-ping", daemon=True
        )
        self.thread.start()

    def lost(self):
        self.run.server.memory_peer = None
        with self.lock:
            self.peers = []
        self.staged_store = False
        self.hint_actions = []
        self.notify(Peers([]))
        if not self.stopping.is_set():
            self.run.store.end_run("memory node control connection lost")

    def call(self, code, request, *, op=False):
        if self.connection is None or self.stopping.is_set():
            raise NotSentError("memory node control unavailable")
        if op:
            request = self.origin.stamp(request)
        try:
            timeout = self.options["timeout_s"]
            if code == Code.RESERVE:
                wait = (
                    request.wait_ms / 1000
                    if request.hint == HintAction.WRITE_WAIT
                    else 0
                )
                if request.writer_setup_timeout_s is not None:
                    timeout += request.writer_setup_timeout_s + wait
                elif request.hint == HintAction.WRITE_WAIT:
                    timeout = max(timeout, wait + 3)
            elif code == Code.FENCE_DOMAIN:
                # The memory node defers revocation until registration finishes.
                timeout += self.writer_setup_timeout_s
            deadline = time.monotonic() + timeout
            answer = self.connection.call(code, request, timeout)
        except (ConnectionError, TimeoutError):
            # A lost RESERVE reply never makes its pages available to a worker.
            try:
                if (
                    code == Code.RESERVE
                    and not self.connection.closed
                    and time.monotonic() < deadline
                ):
                    cancel = self.origin.stamp(
                        CancelRequest(
                            PLACEHOLDER_OP,
                            reserve_seq=request.op.seq,
                            domain=request.domain,
                        )
                    )
                    self.connection.submit(
                        Code.CANCEL, cancel, lambda response: None, deadline=deadline
                    )
            finally:
                self.connection.close()
            raise
        if op:
            self.origin.resolved(request.op.seq)
        return answer

    def _ping(self):
        while not self.stopping.wait(min(1.0, self.options["timeout_s"])):
            try:
                if self.dynamic:
                    self._sync_pools()
                elif self.call(Code.PING, PingRequest()).status != Status.OK:
                    self.connection.close()
                    return
            except (ConnectionError, TimeoutError):
                return

    def _sync_pools(self, version=None):
        with self.lock:
            if not self.peers:
                return
            peer = self.peers[0]
            start = cursor = len(peer.pools)
        rows = []
        while True:
            reply = self.call(Code.PING, PingRequest(cursor, version))
            if (
                reply.status != Status.OK
                or reply.cursor != cursor
                or (version is not None and reply.version != version)
                or not cursor <= reply.version <= MAX_POOLS_PER_NODE
                or len(reply.pools) > MAX_BATCH
            ):
                self.connection.close()
                raise ConnectionError("invalid peer pool list")
            version = reply.version
            rows.extend(reply.pools)
            cursor += len(reply.pools)
            if cursor == version:
                break
            if not reply.pools or cursor > version:
                self.connection.close()
                raise ConnectionError("incomplete peer pool list")
        if rows:
            with self.lock:
                if (
                    not self.peers
                    or self.peers[0] is not peer
                    or len(peer.pools) != start
                ):
                    return
                latest = {}
                for pool in (*peer.pools, *rows):
                    old = latest.get(pool.pool_id)
                    if (
                        pool.pool_registration <= 0
                        or pool.page_size <= 0
                        or (old is not None and not _same_or_later(old, pool))
                    ):
                        self.connection.close()
                        raise ConnectionError("invalid pool registration")
                    if old is None or pool.pool_registration > old.pool_registration:
                        latest[pool.pool_id] = pool
                peer.pools.extend(rows)
            self.notify(Peers([], version=version))

    def page(self, req):
        with self.lock:
            if not self.peers or not 0 <= req.cursor <= req.version <= len(
                self.peers[0].pools
            ):
                return PeerPageResponse(Status.REJECTED, "peer list changed")
            peer = self.peers[0]
            snapshot = peer.pools[req.cursor : min(req.version, req.cursor + MAX_BATCH)]
        return bounded_page(
            lambda rows: PeerPageResponse(
                Status.OK,
                cursor=req.cursor,
                version=req.version,
                peers=[dataclasses.replace(peer, pools=rows, agent_metadata=b"")],
            ),
            snapshot,
        )

    def reserve_hint(self):
        if not self.options["write_hints"]:
            return None
        if (
            self.options["write_wait_ms"]
            and "write_wait" in self.hint_actions
            and time.monotonic() >= self._wait_retry_at
        ):
            return HintAction.WRITE_WAIT
        return HintAction.WRITE_HINT if "write_hint" in self.hint_actions else None

    def close(self):
        self.stopping.set()
        if self.connection is not None:
            self.connection.close()
        if self.relay is not None:
            self.relay.close()
        if self.thread is not None:
            self.thread.join(timeout=self.options["timeout_s"] + 1)


class RemoteWorkerOps(WorkerOps):
    def __init__(self, *, run, **kwargs):
        self.remote = RemoteControl(run, self._notify)
        if run.lease_releases is None:
            run.lease_releases = LeaseReleases()
        self._lease_releases = run.lease_releases
        cap = self.remote.options.get("staging_max_bytes")
        self._turns = GrantTurns.for_budget(
            run.config.page_size, run.config.budgets.credit_total_max_bytes
        )
        super().__init__(
            **kwargs,
            registry_factory=partial(
                RemoteWorkers,
                staging_limit=cap,
                node_id=run.config.node_id,
                on_terminal=self._queue_cleanup,
                on_withdraw=self._end_domain_turns,
                on_reader_exit=self._reader_exit,
            ),
        )
        self._hints = MemoryHints(lambda keys: [], self._hint_send)
        self._agent_lock = threading.Lock()
        self._agents = {}
        # Check ownership of each exposed grant on WRITE_DONE and CANCEL.
        self._credits = {}
        self._reserves = {}
        self._ready_writers = set()
        self._reserving = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="maru-reserve"
        )
        self._writes = ThreadPoolExecutor(thread_name_prefix="maru-write-done")
        self._control_tasks = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="maru-remote-control"
        )

    def start_heartbeat(self):
        try:
            self.remote.open()
        except OSError as exc:
            unavailable = isinstance(
                exc, (TimeoutError, PeerClosedError, MemoryNodeBusyError)
            )
            retry_errno = (
                exc.errno == socket.EAI_AGAIN
                if isinstance(exc, socket.gaierror)
                else exc.errno in _RETRY_OPEN_ERRNOS
            )
            if not (unavailable or retry_errno):
                raise
            self.end_run(f"memory node unavailable: {exc}")
            raise ServerStopped(self.ended) from exc
        self._lease_releases.link(self.remote.connection, self._control_tasks.submit)
        for attempt in range(2):
            try:
                response = self.remote.run.server.heartbeat([])
                break
            except RpcUnknownError as exc:
                if attempt:
                    raise ConnectionError(
                        "Catalog did not confirm memory peer"
                    ) from exc
        if self.remote.connection.closed:
            self.end_run("memory node control connection lost")
            raise ServerStopped(self.ended)
        if response.status != Status.OK:
            raise ConnectionError("Catalog refused memory peer")
        self.on_heartbeat(response)
        super().start_heartbeat()

    def hint(self, rec, request):
        if request.action not in (
            HintAction.READ_HINT,
            HintAction.READ_HINT_END,
            HintAction.READ_PROMOTE,
            HintAction.READ_BATCH_HINT,
        ):
            return HintResponse(Status.REJECTED, error="read hints only")
        if not request.request or len(request.ranges) > MAX_HINT_RANGES:
            return HintResponse(Status.REJECTED, error="invalid hint request")
        ranged = (HintAction.READ_HINT, HintAction.READ_BATCH_HINT)
        if request.action not in ranged and request.ranges:
            return HintResponse(Status.REJECTED, error="unexpected hint ranges")
        if (
            request.action == HintAction.READ_BATCH_HINT
            and HintAction.READ_BATCH_HINT not in self.remote.hint_actions
        ):
            # Kept off the relay queue the other hints share
            return HintResponse(Status.REJECTED, error="hint action unsupported")
        engine = rec.ident.engine_id
        token = f"{len(engine)}:{engine}:{rec.ident.dp_index}:{request.request}"
        if request.action == HintAction.READ_HINT:
            self._hints.hint_ranges(token, [("memory", request.ranges)], append=True)
        elif request.action == HintAction.READ_BATCH_HINT:
            self._hints.hint_ranges(token, [("memory", request.ranges)], batch=True)
        elif request.action == HintAction.READ_HINT_END:
            self._hints.end(token)
        else:
            self._hints.promote(token, ["memory"])
        return HintResponse(Status.OK)

    def _hint_send(self, target, message):
        action = message["action"]
        remote = self.remote
        if action not in remote.hint_actions or remote.stopping.is_set():
            return False
        pools = {p.pool_id for peer in remote.peers for p in peer.pools}
        ranges = [r for r in message["ranges"] if r.pool_id in pools]
        if action in ("read_hint", "read_batch_hint") and not ranges:
            return False
        if remote.connection is None:
            return False
        answer = remote.connection.call(
            Code.HINT,
            RemoteHintRequest(HintAction(action), message["request"], ranges),
            remote.options["timeout_s"],
        )
        return answer.status == Status.OK

    def _notify(self, notice):
        if isinstance(notice, GrantReady):
            if notice.fenced:
                with self.remote.lock:
                    self.workers.withdraw(notice.fenced)
                    self._forget_fenced(notice.fenced)
            rec = self.workers.get(notice.worker)
            if rec is not None and notice.error:
                self._turns.cancel(rec.ident.instance, rec.incarnation, seq=notice.seq)
            conn = self.workers.endpoint(notice.worker)
            if conn is not None:
                conn.post_notify(
                    Notify(
                        NotifyKind.GRANT_READY, grant_seq=notice.seq, error=notice.error
                    )
                )
            return
        for conn in self.workers.mapping().values():
            if conn is not None and (notice.version is None or conn.peer_subscribed):
                conn.post_notify(notice)

    def read_join(self, rec, request):
        if (
            request.staging_bytes or GRANT_PROGRESS_CAPABILITY in rec.capabilities
        ) and (
            GRANT_PROGRESS_CAPABILITY not in rec.capabilities
            or not 0
            < request.write_slots
            <= request.staging_bytes // rec.ident.page_size
            or not self.workers.confirm_staging(rec, request.staging_bytes)
        ):
            return ReadJoinResponse(
                Status.REJECTED, error="invalid staging confirmation"
            )
        with self._agent_lock:
            old = self._agents.get(rec.incarnation)

            def register():
                if old not in (None, request.agent_name):
                    return False
                if old is None and request.agent_name in self._agents.values():
                    return False
                self._agents[rec.incarnation] = request.agent_name
                return True

            if not self.workers.while_attached(rec, register):
                return ReadJoinResponse(Status.REJECTED, error="read agent refused")
            try:
                answer = self.remote.call(
                    Code.AGENTS,
                    AgentsRequest(
                        add=[AgentMetadata(request.agent_name, request.agent_metadata)]
                    ),
                )
                if answer.status != Status.OK and old is None:
                    self._agents.pop(rec.incarnation, None)
                if (
                    answer.status == Status.OK
                    and not request.staging_bytes
                    and not self.workers.confirm_staging(rec, rec.staging_bytes)
                ):
                    return ReadJoinResponse(
                        Status.REJECTED, error="invalid staging confirmation"
                    )
                if answer.status == Status.OK and request.staging_bytes:
                    logger.info(
                        "registered worker staging %d bytes, %d write slots for %s",
                        request.staging_bytes,
                        request.write_slots,
                        rec.incarnation,
                    )
                return ReadJoinResponse(
                    answer.status,
                    error=answer.error,
                    staging_bytes=request.staging_bytes,
                    write_slots=request.write_slots,
                )
            except (ConnectionError, TimeoutError):
                # The run ends with its memory node: the worker attaches again
                if rec.conn is not None:
                    rec.conn.close()
                return ReadJoinResponse(
                    Status.REJECTED, error="memory node unavailable"
                )

    def _has_agent(self, rec):
        with self._agent_lock:
            return rec.incarnation in self._agents

    def _acked(self, rec, op):
        for key in list(self._reserves):
            if key[0] == rec.incarnation and key[1] <= op.ack:
                del self._reserves[key]

    def request_credit(self, rec, decoded, reply):
        req = decoded.request
        if req.want_bytes <= 0 or not req.worker_session or "kind" in decoded.payload:
            reply(CreditResponse(Status.REJECTED, error="invalid credit request"))
            return
        entry = self._begin_sync(
            rec,
            req.op,
            decoded,
            CreditResponse,
            lambda: CreditResponse(Status.REJECTED, error="stale op"),
            reply=reply,
        )
        if not isinstance(entry, LedgerEntry):
            if entry is not None:
                reply(entry)
            return
        stride = rec.ident.page_size or self.pools.page_size
        want = min(MAX_BATCH, (req.want_bytes + stride - 1) // stride)
        conn = rec.conn

        def wake(error=None):
            if conn:
                conn.post_notify(
                    Notify(NotifyKind.GRANT_READY, grant_seq=req.op.seq, error=error)
                )

        def grant():
            # Turn, grant and charge run in order with every other RESERVE
            allowed, demand = want, None
            if {STAGED_STORE_CAPABILITY, GRANT_PROGRESS_CAPABILITY} <= rec.capabilities:
                selected = self.workers.while_attached(
                    rec,
                    lambda: self._turns.request(
                        rec.ident.instance,
                        rec.incarnation,
                        stride,
                        want,
                        req.op.seq,
                        wake,
                    ),
                )
                if selected is None:
                    answer = CreditResponse(Status.REJECTED, error="worker has ended")
                    reply(self._finish_op(rec, entry, answer))
                    return
                demand, allowed = selected
                if not allowed:
                    answer = CreditResponse(
                        Status.OK, waiting=True, short_reason="turn"
                    )
                    reply(self._finish_op(rec, entry, answer))
                    return
            answer = self._credit(rec, req, allowed)
            if demand:
                issued = len(answer.credits)
                if issued == allowed < want:
                    answer.short_reason = "turn"
                    answer.waiting = True
                    self._turns.finish(demand, issued, more=True, ready=wake)
                else:
                    self._turns.finish(demand, issued, more=answer.waiting)
            reply(self._finish_op(rec, entry, answer))

        self._reserving.submit(grant)

    def _credit(self, rec, req, pages):
        try:
            with self.remote.lock:
                self._acked(rec, req.op)
            if rec.exited or rec.detached or not self._has_agent(rec):
                answer = CreditResponse(Status.REJECTED, error="worker not ready")
            else:
                rec.worker_session = req.worker_session
                answer = self._reserve(rec, req, pages)
        except (ConnectionError, TimeoutError):
            answer = CreditResponse(
                Status.REJECTED
                if GRANT_PROGRESS_CAPABILITY in rec.capabilities
                else Status.BUSY,
                error="RESERVE result unknown",
                short_reason="unknown",
            )
        except Exception:
            logger.exception("remote credit request failed")
            answer = CreditResponse(Status.REJECTED, error="credit request failed")
        return answer

    def _reserve(self, rec, req, pages):
        seq, unmapped = req.op.seq, req.unmapped_pools
        conn = rec.conn
        domain = self.workers.reserve_domain(
            rec,
            preparing=self.remote.dynamic
            or {GRANT_PROGRESS_CAPABILITY, STAGED_STORE_CAPABILITY} <= rec.capabilities,
        )
        if domain is None:
            return CreditResponse(Status.REJECTED, error="worker has ended")
        # Keep the worker op paired with the RESERVE sequence before sending.
        hint = self.remote.reserve_hint()
        options = self.remote.options
        request = self.remote.origin.stamp(
            ReserveRequest(
                PLACEHOLDER_OP,
                pages,
                unmapped_pools=unmapped,
                stride=rec.ident.page_size if self.remote.dynamic else 0,
                worker=rec.incarnation
                if GRANT_PROGRESS_CAPABILITY in rec.capabilities
                else conn.writer_id
                if self.remote.dynamic
                else "",
                progress_seq=seq
                if GRANT_PROGRESS_CAPABILITY in rec.capabilities
                and STAGED_STORE_CAPABILITY in rec.capabilities
                else 0,
                installed=req.installed if req.installed_domain == domain else 0,
                hint=hint,
                wait_ms=options["write_wait_ms"]
                if hint == HintAction.WRITE_WAIT
                else 0,
                domain=domain,
                writer_setup_timeout_s=self.remote.writer_setup_timeout_s
                if domain not in self._ready_writers
                else None,
            )
        )
        key = (rec.incarnation, seq)
        locations = []
        with self.remote.lock:
            self._reserves[key] = request.op.seq, domain, locations
        started = time.monotonic()
        try:
            got = self.remote.call(Code.RESERVE, request)
        finally:
            if (
                hint == HintAction.WRITE_WAIT
                and request.writer_setup_timeout_s is None
                and time.monotonic() - started >= request.wait_ms / 1000
            ):
                self.remote._wait_retry_at = time.monotonic() + 5.0
        self.remote.origin.resolved(request.op.seq)
        try:
            answer = self._reserve_reply(rec, request, got, key, locations)
        except Exception:
            if got.waiting:
                self._cancel_wait(rec, seq)
            raise
        if got.waiting and (answer.status != Status.OK or not answer.waiting):
            self._cancel_wait(rec, seq)
            answer.waiting = False
        return answer

    def _pools_published(self, credits, offer=None):
        """Whether the peer list workers read covers every credited pool, and
        the READ row of the ``offer``ed registration.

        A pool assigned during the run reaches workers only through that list,
        so its credit is granted after the list is synced; otherwise the first
        read of a key committed there finds no read peer.
        """
        if not self.remote.dynamic:
            return True

        def known():
            with self.remote.lock:
                peers = self.remote.peers
                if not peers:
                    return False
                rows = {(p.pool_id, p.pool_registration) for p in peers[0].pools}
                return {c.pool_id for c in credits} <= {p for p, _ in rows} and (
                    offer is None or (offer.pool_id, offer.pool_registration) in rows
                )

        if known():
            return True
        try:
            self.remote._sync_pools()
        except (ConnectionError, TimeoutError):
            return False
        return known()

    def _reserve_reply(self, rec, request, got, key, locations):
        domain = request.domain
        if got.status == Status.OK and got.credits:
            if (
                got.write_agent is None
                or got.write_agent.domain != domain
                or len(got.credits) > request.pages
                or len(set(got.credits)) != len(got.credits)
            ):
                self.remote.connection.close()
                raise ConnectionError("invalid write grant")
            published = self._pools_published(got.credits)
            with self.remote.lock:
                if self.workers.domains.get(domain.instance) != domain:
                    return CreditResponse(Status.REJECTED, error=WRITE_DOMAIN_CLOSED)
                locations.extend(got.credits)
                self._ready_writers.add(domain)
                self._credits.update(
                    (c, (rec.incarnation, domain)) for c in got.credits
                )
                eligible = published and not any(
                    c.pool_id in request.unmapped_pools for c in got.credits
                )
                if eligible and self.workers.grant(rec, domain):
                    return CreditResponse(
                        Status.OK,
                        credits=got.credits,
                        write_agent=got.write_agent,
                        short_reason=got.short_reason,
                        waiting=got.waiting,
                        space_limited=got.space_limited,
                    )
            self._cancel(rec, got.credits)
            with self.remote.lock:
                if not any(c in self._credits for c in got.credits):
                    self._reserves.pop(key, None)
            if self.workers.withdraw_unissued(domain):
                self._fence(domain)
            if eligible and not (rec.detached or rec.exited):
                return CreditResponse(Status.REJECTED, error=WRITE_DOMAIN_CLOSED)
            return CreditResponse(
                Status.REJECTED, error="write grant no longer eligible"
            )
        write_agent = got.write_agent
        if (
            got.status == Status.OK
            and write_agent is not None
            and write_agent.pools
            and not self._pools_published([], write_agent.pools[0])
        ):
            # Offered only once workers can read the registration it names
            write_agent = None
        with self.remote.lock:
            self._reserves.pop(key, None)
            if got.waiting and (
                rec.detached
                or rec.exited
                or self.workers.domains.get(domain.instance) != domain
            ):
                return CreditResponse(Status.REJECTED, error=WRITE_DOMAIN_CLOSED)
            if got.domain_fenced:
                self.workers.withdraw(domain)
                self._forget_fenced(domain)
        return CreditResponse(
            Status.REJECTED
            if got.status == Status.BUSY and got.error != OP_WINDOW_FULL
            else got.status,
            error=got.error,
            space_limited=got.space_limited,
            short_reason=got.short_reason or (got.limit.value if got.limit else None),
            waiting=got.waiting,
            write_agent=write_agent,
        )

    def _cancel(self, rec, credits):
        if not credits or len(credits) > MAX_BATCH:
            return [ItemOutcome(ItemResult.REJECTED)] * len(credits)
        outcomes = []
        for credit in credits:
            with self.remote.lock:
                owner = self._credits.get(credit)
                if (
                    owner is None
                    or owner[0] != rec.incarnation
                    or self.workers.domains.get(owner[1].instance) != owner[1]
                ):
                    outcomes.append(ItemOutcome(ItemResult.REJECTED))
                    continue
            request = CancelRequest(PLACEHOLDER_OP, locations=[credit], domain=owner[1])
            try:
                # Not taken is sent once more; never taken, the loss cleanup ends it
                for _ in range(2):
                    got = self.remote.call(Code.CANCEL, request, op=True)
                    if got.status != Status.BUSY or got.error != OP_WINDOW_FULL:
                        break
                else:
                    self.remote.connection.close()
                ok = got.status == Status.OK and got.freed == 1
            except (ConnectionError, TimeoutError):
                ok = False
            if ok:
                with self.remote.lock:
                    self.workers.while_current(
                        owner[1], partial(self._credits.pop, credit, None)
                    )
            outcomes.append(ItemOutcome(ItemResult.OK if ok else ItemResult.REJECTED))
        return outcomes

    def _cancel_wait(self, rec, seq=0):
        """End one negotiation's grant wait, or all of the worker's for seq 0.
        Unconfirmed, it closes the memory connection: only the peer's loss
        cleanup ends the wait then."""
        if GRANT_PROGRESS_CAPABILITY not in rec.capabilities:
            return True
        self._turns.cancel(rec.ident.instance, rec.incarnation, seq=seq or None)
        request = CancelRequest(
            PLACEHOLDER_OP, worker=rec.incarnation, progress_seq=seq
        )
        for _ in range(2):
            answer = self.remote.call(Code.CANCEL, request, op=True)
            if answer.status == Status.OK:
                return True
            if answer.status != Status.BUSY or answer.error != OP_WINDOW_FULL:
                break
        self.remote.connection.close()
        return False

    def credit_return(self, rec, req):
        try:
            confirmed = not req.grant_seq or self._cancel_wait(rec, req.grant_seq)
        except (ConnectionError, TimeoutError):
            confirmed = False
        if not confirmed:
            return CreditReturnResponse(
                Status.REJECTED,
                error="grant wait cancel unconfirmed",
                items=self._cancel(rec, req.credits),
            )
        return CreditReturnResponse(Status.OK, items=self._cancel(rec, req.credits))

    def abort(self, rec, decoded):
        req = decoded.request
        entry = self._begin_sync(
            rec,
            req.op,
            decoded,
            AbortResponse,
            lambda: AbortResponse(
                Status.OK, items=[ItemOutcome(ItemResult.STALE)] * len(req.credits)
            ),
        )
        if not isinstance(entry, LedgerEntry):
            return entry
        with self.remote.lock:
            self._acked(rec, req.op)
        answer = AbortResponse(Status.OK, items=self._cancel(rec, req.credits))
        return self._finish_op(rec, entry, answer)

    def write_done(self, rec, decoded, reply, waiter=None):
        # COMMIT may block. The UDS reader remains available for DETACH.
        self._writes.submit(self._write_done, rec, decoded, reply, waiter)

    def _write_done(self, rec, decoded, reply, waiter):
        req = decoded.request
        entry = self._begin_sync(
            rec,
            req.op,
            decoded,
            WriteDoneResponse,
            lambda: WriteDoneResponse(Status.REJECTED, error="stale op"),
        )
        if not isinstance(entry, LedgerEntry):
            reply(entry)
            return
        # The first result answers this request and every replay of it.
        self.ledger.attach(entry, reply, waiter or reply)
        outcomes = [ItemOutcome(ItemResult.REJECTED)] * len(req.items)
        group = []
        try:
            with self.remote.lock:
                self._acked(rec, req.op)
                domain = self.workers.domains.get(rec.ident.instance)
                if domain is not None and 0 < len(req.items) <= MAX_BATCH:
                    counts = Counter(i.credit for i in req.items)
                    for index, item in enumerate(req.items):
                        if (
                            counts[item.credit] == 1
                            and item.domain == domain
                            and self._credits.get(item.credit)
                            == (rec.incarnation, domain)
                        ):
                            group.append((index, item))
            if group and not self._write_group(domain, group, outcomes):
                answer = WriteDoneResponse(Status.BUSY, error=OP_WINDOW_FULL)
            else:
                answer = WriteDoneResponse(Status.OK, items=outcomes)
        except NotSentError:
            # Never sent: the lost memory node took none of it
            answer = WriteDoneResponse(
                Status.REJECTED, error="memory node control unavailable"
            )
        except (ConnectionError, TimeoutError):
            # Its delivery or result stays unknown: a terminal answer.
            answer = WriteDoneResponse(
                Status.UNKNOWN, error="WRITE_DONE result unknown"
            )
        self._finish_op(rec, entry, answer)

    def _write_group(self, domain, group, outcomes):
        got = self.remote.call(
            Code.WRITE_DONE,
            RemoteWriteDoneRequest(
                PLACEHOLDER_OP,
                [Written(i.key, i.credit, i.logical_bytes, i.end) for _, i in group],
                domain,
            ),
            op=True,
        )
        if got.status == Status.BUSY and got.error == OP_WINDOW_FULL:
            return False
        if got.status == Status.BUSY or (
            got.status == Status.OK and len(got.items) != len(group)
        ):
            self.remote.connection.close()
            raise ConnectionError("WRITE_DONE result unknown")
        if got.status == Status.OK:
            consumed = set(got.consumed)
            for (index, _), outcome in zip(group, got.items, strict=True):
                outcomes[index] = outcome

            def settle():
                for pos, (index, item) in enumerate(group):
                    if item.end == TransferEnd.DONE and (
                        pos in consumed
                        or outcomes[index].result
                        in (ItemResult.ADDED, ItemResult.DUPLICATE)
                    ):
                        self._credits.pop(item.credit, None)

            with self.remote.lock:
                self.workers.while_current(domain, settle)
        if any(
            i.end == TransferEnd.UNKNOWN for _, i in group
        ) and self.workers.withdraw(domain):
            try:
                self._fence(domain)
            except (ConnectionError, TimeoutError):
                # WRITE_DONE was answered. Only revocation is unconfirmed.
                pass
        return True

    def _fence(self, domain):
        answer = self.remote.call(
            Code.FENCE_DOMAIN, FenceDomainRequest(PLACEHOLDER_OP, domain), op=True
        )
        if answer.status == Status.BUSY and answer.error == OP_WINDOW_FULL:
            # This domain stays withdrawn with its grants held.
            return
        if answer.status != Status.OK or answer.result != FenceResult.SUCCESS:
            self.remote.connection.close()
            return
        with self.remote.lock:
            self._forget_fenced(domain)

    def _forget_fenced(self, domain):
        self._ready_writers.discard(domain)
        for credit, (_, held_domain) in list(self._credits.items()):
            if held_domain == domain:
                del self._credits[credit]
        for key, (_, held_domain, _) in list(self._reserves.items()):
            if held_domain == domain:
                del self._reserves[key]

    def _end_domain_turns(self, domain):
        for notify in self._turns.cancel(domain.instance):
            notify("domain")

    def _reader_exit(self, incarnation):
        # Every store: a node without read leases answers OK
        self._lease_releases.reader_exit(incarnation)

    def queue_control(self, conn, header, method, rec, request):
        def run():
            try:
                conn.post_response(header, method(rec, request))
            except Exception:
                conn.close()

        self._control_tasks.submit(run)

    def _queue_cleanup(self, rec, domains):
        self._control_tasks.submit(self._end_worker, rec, domains)

    def _end_worker(self, rec, domains):
        try:
            self._cancel_wait(rec)
            for domain in domains:
                self._fence(domain)
            with self._agent_lock:
                name = self._agents.pop(rec.incarnation, None)
                if name is not None:
                    self.remote.call(Code.AGENTS, AgentsRequest(remove=[name]))
        except (ConnectionError, TimeoutError):
            pass
        self._forget_released(rec)

    def _finish_op(self, rec, entry, answer):
        waiting = self.ledger.finish(
            rec.incarnation,
            entry,
            answer,
            retryable=answer.status == Status.BUSY and answer.error == OP_WINDOW_FULL,
        )
        # A later result never replaces the first one
        answer = entry.response
        for reply in waiting:
            reply(answer)
        self._forget_released(rec)
        return answer

    def _forget_released(self, rec):
        if not rec.staging_released or self._has_agent(rec):
            return
        with self.remote.lock:
            if all(
                owner != rec.incarnation for owner, _ in self._credits.values()
            ) and all(owner != rec.incarnation for owner, _ in self._reserves):
                self.workers.forget_released(rec)

    def on_heartbeat(self, response):
        super().on_heartbeat(response)
        self._turns.release_unclaimed(self.remote.options["timeout_s"])

    def end_run(self, reason):
        self._turns.clear()
        super().end_run(reason)

    def stats(self):
        result = super().stats()
        if self.orphans is not None:
            result.update(
                orphan_unwatchable=len(self.orphans.unwatchable),
                orphan_unknown=len(self.orphans.unknown),
                orphan_watched=len(self.orphans.pending),
            )
        if self.remote.relay:
            result["remote_stage"] = dict(self.remote.relay.metrics)
        result["pending_exits"] = self.pending_exits()
        return result

    def stop(self):
        self._turns.clear()
        self.remote.close()
        self._hints.close(timeout_s=1, end_open=False)
        self._reserving.shutdown(wait=True)
        self._writes.shutdown(wait=True)
        self._control_tasks.shutdown(wait=True)
        super().stop()
