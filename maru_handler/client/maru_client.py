# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 XCENA Inc.
"""MaruClient: the storage client behind MaruHandler on maru_node.

A new node run drops old credit and unresolved ops. Local workers can replay
them on the same run. A remote worker loses access after its connection ends
and that run refuses its incarnation.
"""

import collections
import dataclasses
import heapq
import itertools
import logging
import math
import os
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeout
from dataclasses import dataclass, field

from maru_common.config import MaruConfig
from maru_common.ms_rpc import PLACEHOLDER_OP
from maru_common.node_protocol import (
    AbortRequest,
    AttachRequest,
    AttachResponse,
    CreditRequest,
    CreditReturnRequest,
    DetachRequest,
    GroupLayout,
    HintRequest,
    MapAckRequest,
    NodeMessageType,
    Notify,
    PeerPageRequest,
    Peers,
    ReadJoinRequest,
    SsdMapped,
    UnmapAckRequest,
    WriteDoneItem,
    WriteDoneRequest,
    process_start_time,
)
from maru_common.protocol import LOOKUP_HIT, LookupAnswer
from maru_common.remote_protocol import WRITE_DOMAIN_CLOSED, TransferEnd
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
    HintAction,
    ItemOutcome,
    ItemResult,
    Key,
    Location,
    MissReason,
    NotifyKind,
    PoolKind,
    SessionRole,
    Status,
    StorageLocation,
    StorageUnavailableError,
    WaitLevel,
)

from ..storage.cpu import CpuReadLease
from ..storage.lease import RELEASED_VIEW
from ..storage.staging import SharedStaging
from .credit_cache import CreditCache
from .pin_table import PinEntry, PinTable
from .pool_maps import (
    LocationError,
    MappedPool,
    PoolMaps,
    RegionHolder,
    StaleRunError,
)
from .server_conn import ServerConn, WorkerIdentity
from .storage_conn import (
    RECONNECT_S,
    AttachRefusedError,
    NodeNotListeningError,
    OpTracker,
    StorageConn,
    WithdrawnError,
    close_fds,
)
from .worker_rdma import StagingAllocationError, WorkerRdma
from .worker_ssd import WorkerSsd

logger = logging.getLogger(__name__)

REFILL_IDLE_S = 0.2
REFILL_EMPTY_S = 0.05
# A store waiting for its step's CREDIT looks again this often; a step's ask
# not met is asked again until this long after the step began
DEMAND_POLL_S = 0.005
DEMAND_TTL_S = 1.0
# Longest pause between attempts of a background connect
CONNECT_RETRY_MAX_S = 1.0
# Wait for DETACH and the last requests of close()
CLOSE_TIMEOUT_S = 5.0
BUSY_RESEND_S = 0.2
ATTACH_WARN_S = 30.0


class _DeadlineQueue:
    """One process-wide thread for deadlines and delayed retries."""

    def __init__(self):
        self._cv = threading.Condition()
        self._heap = []
        self._seq = itertools.count()
        self.thread = threading.Thread(
            target=self._run, name="maru-client-deadlines", daemon=True
        )
        self.thread.start()

    def schedule(self, deadline, callback):
        task = [deadline, next(self._seq), callback]
        with self._cv:
            heapq.heappush(self._heap, task)
            self._cv.notify()

        def cancel():
            with self._cv:
                task[2] = None
                self._cv.notify()

        return cancel

    def _run(self):
        while True:
            with self._cv:
                while self._heap and self._heap[0][2] is None:
                    heapq.heappop(self._heap)
                if not self._heap:
                    self._cv.wait()
                    continue
                left = self._heap[0][0] - time.monotonic()
                if left > 0:
                    self._cv.wait(left)
                    continue
                _, _, callback = heapq.heappop(self._heap)
            if callback is not None:
                try:
                    callback()
                except Exception:
                    logger.exception("deadline callback failed")


_deadline_lock = threading.Lock()
_deadline_pid = None
_deadline_queue = None


def _reset_deadlines():
    global _deadline_lock, _deadline_pid, _deadline_queue
    _deadline_lock = threading.Lock()
    _deadline_pid = None
    _deadline_queue = None


os.register_at_fork(after_in_child=_reset_deadlines)


def _deadlines():
    global _deadline_pid, _deadline_queue
    with _deadline_lock:
        if _deadline_pid != os.getpid():
            _deadline_pid = os.getpid()
            _deadline_queue = _DeadlineQueue()
        return _deadline_queue


def _miss_counters(prefix: str, outcome: ItemOutcome) -> tuple[str, ...]:
    """Counters of a miss: fetch failures apart from absent and offline keys."""
    result, reason = outcome.result, outcome.reason
    if result == ItemResult.MISS and reason in (
        MissReason.BUSY,
        MissReason.TIMEOUT,
        MissReason.IO_ERROR,
    ):
        return (f"{prefix}_{reason.value}",)
    if result == ItemResult.MISS and reason == MissReason.ABSENT:
        return (f"{prefix}_not_found",)
    if result == ItemResult.MISS and reason == MissReason.OFFLINE:
        return (f"{prefix}_unavailable", f"{prefix}_unavailable_offline")
    return (f"{prefix}_{result.value.lower()}",)


def _miss_label(source: str, outcome: ItemOutcome) -> str:
    """Label one lookup miss."""
    if outcome.result == ItemResult.MISS:
        return f"{source}:{outcome.reason.value if outcome.reason else 'miss'}"
    return f"{source}:{outcome.result.value.lower()}"


class CreditUnavailableError(ValueError):
    """No credit at hand: this store is skipped."""


@dataclass(eq=False)
class CreditHandle:
    """A mapped credit or worker staging slot with ``size`` bytes in ``buf``.

    Create tensors directly from ``buf``. Never call release() on it or
    on a view from another buffer exporter backed by it.
    """

    buf: memoryview
    location: Location | None
    node_epoch: str
    size: int
    # SSD handles enter "sending" once the sender claims their pages.
    state: str = "writing"
    remote: object = None
    grant_deadline: float = 0.0
    # The negotiation whose GRANT_READY this source has not claimed yet
    grant_seq: int = 0
    # Its caller has its answer: skipped, ended or handed to WRITE
    decided: bool = False
    ssd_page: object = None


@dataclass(eq=False)
class PinnedRead(CpuReadLease):
    """Release the lease after the last read or copy.

    Create tensors directly from ``view``. Never call release() on the view
    or on a view from another buffer exporter backed by it.
    """

    key: str = ""
    pin_id: str = ""
    server_epoch: str = ""
    node_epoch: str | None = None
    owner: "MaruClient" = field(kw_only=True)

    def release(self):
        self.owner.release_retrieved([self])


@dataclass(eq=False)
class _ChunkRead:
    """One lookup batch and its pending direct reads."""

    out: list[PinnedRead | None]
    server: ServerConn | None = None
    keys: list[str] = field(default_factory=list)
    answer: LookupAnswer | None = None
    epoch: str = ""
    node_epoch: str | None = None
    remote: dict = field(default_factory=dict)


class PendingRetrieve:
    """Direct reads started by one retrieve; result transfers ownership once."""

    def __init__(self, client):
        self._client = client
        self.misses = collections.Counter()
        self._chunks = []
        self.hint_id = ""
        # Names this retrieve's READ batch hints (read_batch_hints only)
        self.batch_hint_id = ""

    def done(self):
        self._client._check_process()
        return all(r.done() for c in self._chunks for r in c.remote.values())

    def result(self):
        self._client._check_process()
        try:
            return self._client._finish_retrieve(self)
        finally:
            self._end_hints()

    def cancel(self):
        self._client._check_process()
        chunks, self._chunks = self._chunks, []
        try:
            self._client._drop_chunks(chunks)
        finally:
            self._end_hints()

    def _end_hints(self):
        for hint_id in (self.hint_id, self.batch_hint_id):
            if hint_id:
                self._client.end_read_hint(hint_id)


class _Throttle:
    """Log a failure that repeats at most once per ATTACH_WARN_S."""

    def __init__(self) -> None:
        self._since: float | None = None
        self._last = 0.0

    def __call__(self, what: str, error: Exception) -> None:
        now = time.monotonic()
        self._since = self._since or now
        if now - self._last >= ATTACH_WARN_S:
            self._last = now
            logger.warning("%s for %.0f s: %s", what, now - self._since, error)


def probe_node(config: MaruConfig) -> AttachResponse:
    """One probe ATTACH, closed at once: what the node tells its workers
    (node, MaruServer, page size, transfer defaults). Waits up to
    ``node_connect_timeout_s`` for a node that is not listening yet."""
    client = MaruClient(dataclasses.replace(config, metadata_only=True))
    conn, response, fds = client._first_attach()
    close_fds(fds)
    try:
        conn.request(NodeMessageType.DETACH, DetachRequest(), client.rpc_timeout_s)
    except Exception as e:
        logger.debug("DETACH of a node probe: %s", e)
    conn.close()
    return response


class MaruClient:
    def __init__(
        self,
        config: MaruConfig,
        *,
        rpc_timeout_s: float | None = None,
        reconnect_s: float = RECONNECT_S,
    ):
        if not config.maru_node:
            raise ValueError("MaruClient needs maru_node (the StorageService socket)")
        if not config.engine_id or not config.cache_namespace:
            raise ValueError("maru_node needs engine_id and cache_namespace")
        self.config = config
        self._socket_path: str = config.maru_node
        self.role = SessionRole.PROBE if config.metadata_only else SessionRole.WORKER
        # Probes and load-only workers never write
        self._writes = not config.metadata_only and not config.load_only
        # Per client: one process may hold two (TP=1 scheduler and worker)
        self.identity = WorkerIdentity(
            engine_id=config.engine_id,
            dp_index=config.dp_index,
            tp_rank=config.tp_rank,
            incarnation=uuid.uuid4().hex,
            namespace=config.cache_namespace,
        )
        self.rpc_timeout_s = (
            rpc_timeout_s if rpc_timeout_s is not None else config.timeout_ms / 1000
        )
        self.reconnect_s = reconnect_s
        self.pools = PoolMaps(
            pin_pools=config.pin_pools,
            holder=RegionHolder.this_process(self.identity.incarnation),
        )
        self.credits = CreditCache()
        self.pins = PinTable()

        self._lock = threading.RLock()
        self._mapping_lock = threading.Lock()
        self._peer_cursor = 0
        self._peer_target = None
        self._peer_sync = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._storage: StorageConn | None = None
        self._connecting: StorageConn | None = None  # an ATTACH under way
        self._server: ServerConn | None = None
        self._keep_exit_watch = False
        self._ops: OpTracker | None = None
        self.attach_info: AttachResponse | None = None
        self._unmapped_pools: list[str] = []
        self.node_epoch: str | None = None
        self._remote_attach_epoch: str | None = None
        # The run whose pools an ATTACH is installing, not current yet
        self._attaching_epoch: str | None = None
        self._handles: set[CreditHandle] = set()
        self._write_handoff = threading.Lock()
        self._staged = collections.deque()
        self._grant_notice = (0, None)
        self._end_grant_waits = False
        self._reads: set[PinnedRead] = set()
        self._pid = os.getpid()
        self._ssd = None
        self._ssd_drained = False
        self._attach_attempt = threading.Lock()
        self._ssd_mappings = []
        self._uninstalled_ssd = {}
        self._report_seq = 0
        self._staging_id = uuid.uuid4().hex
        self._rdma: WorkerRdma | None = None
        self._stopped = threading.Event()
        self._retrieve_local = threading.local()
        self._returns: list[Location] = []
        self._connected = False
        self._closing = threading.Event()
        self._refill_wake = threading.Event()
        # Set when a WRITE_DONE or ABORT frees credit the node holds for us
        self._credit_freed = threading.Event()
        self._threads: list[threading.Thread] = []
        # Background connect: pools mapped (or refused), and the refusal
        self._connect_thread: threading.Thread | None = None
        self._attached = threading.Event()
        self._ready = threading.Event()  # connected, or refused
        self.refused: AttachRefusedError | None = None
        # A permanent refusal disables the cache in this process.
        self.off: AttachRefusedError | None = None
        # Server epochs that ended; reads of their pins finish, none start
        self._ended_epochs: set[str] = set()
        self._lost = threading.Event()
        self._refill_again = False
        self._batch_remaining = False
        self._local_target = 0
        self._room_version = 0
        self._short_need: int | None = None
        self._credit_paused = False
        self._short_reason: str | None = None
        self._mapped_cursor = 0
        self._credit_op: tuple[OpTracker, int] | None = None
        # The current step's ask (bytes, 0 once answered), its number, and how
        # long the step's stores may still wait for the answer
        self._demand = 0
        self._demand_seq = 0
        self._demand_wait = 0.0
        self._demand_until = 0.0
        # Credit the step took since its ask: the ask shrinks by it
        self._demand_taken = 0
        self._sends: collections.deque = collections.deque()
        self._sends_cv = threading.Condition()
        # INTENTIONAL: _sends_cv serializes queue admission with sender exit
        self._sender_ended = False
        # Outcomes by class: unavailable, not_found and fetch apart
        self.stats: collections.Counter[str] = collections.Counter()
        self._stats_lock = threading.Lock()
        from maru_handler.hints import MemoryHints

        self._hints = MemoryHints(self._hint_locate, self._hint_send)

    def stop(self):
        """Freeze ownership after a CUDA error."""
        self._check_process()
        with self._write_handoff:
            self._stopped.set()
        for ssd in self._ssd_mappings:
            ssd.stop()
        self._closing.set()
        self._refill_wake.set()
        self._lost.set()
        with self._sends_cv:
            self._sends_cv.notify_all()
        with self._cv:
            self._cv.notify_all()
        if self._rdma is not None:
            self._rdma.stop()
        if self._server is not None:
            self._server.freeze()
        self.credits.close()
        if self._storage is not None:
            self._storage.close()

    # ------------------------------------------------------------- lifecycle

    def connect(self) -> bool:
        self._check_process()
        with self._lock:
            if self._closing.is_set():
                raise RuntimeError("Create a fresh handler after close")
            if self._connected:
                return True
        server = None
        try:
            conn, response = self._install_connection(first=True, wait_for_node=True)
            server = ServerConn(
                response.server,
                self.identity,
                node_id=response.node_id,
                node_epoch=response.node_epoch,
                attached_epoch=lambda: self.node_epoch,
                pid=response.pid,
                pid_start=response.pid_start,
                timeout_s=self.rpc_timeout_s,
                lookup_timeout_s=self.config.lookup_timeout_ms / 1000,
                role=self.role,
            )
            server.on_server_epoch.append(self._server_epoch_changed)
            server.on_ssd_refusal = self._ssd_refused
            server.on_stale_node.append(self._stale_node)
            server.open()
            server.on_refused = self._turn_off
            with self._lock:
                if self._closing.is_set():
                    raise StorageUnavailableError("closed while connecting")
                self._server = server
            conn.start_notifications()
            server.start()
            if self._writes and not self._staged_store:
                if self._local_credit:
                    self._initial_credit()
                else:
                    self._refill_once()
            with self._lock:
                self._connected = True
        except BaseException:
            if server is not None and self._server is not server:
                server.close()  # no allocation yet: WORKER_CLOSE is safe
            try:
                self._teardown()
            except Exception:
                logger.exception("cleaning up a failed connect")
            raise
        self._attached.set()
        self._ready.set()
        self._start_thread(self._keep_attached, "maru-storage-keeper")
        self._start_session_threads()
        return True

    def connect_background(self) -> None:
        """Connect on a thread of its own, retrying until close(): attach and
        map the pools once, then open the worker session. ``connected`` turns
        True once both are done; a MaruServer outage never unmaps the pools.
        A permanent ATTACH or WORKER_OPEN refusal stops it."""
        self._check_process()
        with self._lock:
            if self._closing.is_set():
                raise RuntimeError("Create a fresh handler after close")
            if self._connected or self._connect_thread is not None:
                return
            self._connect_thread = threading.Thread(
                target=self._connect_loop, name="maru-connect", daemon=True
            )
            thread = self._connect_thread
        thread.start()

    def stop_credit_waits(self) -> None:
        """End every wait for credit, now and later; allocations go on."""
        with self._cv:
            self._end_grant_waits = True
            self._cv.notify_all()
        self.credits.close()
        if self._rdma is not None:
            self._rdma.stop_slot_waits()

    def wait_attached(self, timeout_s: float | None = None) -> bool:
        """Wait until the pools are mapped (by default up to
        ``node_connect_timeout_s``); whether they are.

        Raises:
            AttachRefusedError: If the node refused this client.
        """
        self._attached.wait(
            self.config.node_connect_timeout_s if timeout_s is None else timeout_s
        )
        if self.refused is not None:
            raise self.refused
        return self._attached.is_set()

    def wait_connected(self, timeout_s: float) -> bool:
        """Wait until connected; whether it is.

        Raises:
            AttachRefusedError: If the node refused this client.
        """
        self._ready.wait(timeout_s)
        if self.refused is not None:
            raise self.refused
        return self.connected

    def _start_thread(self, target: Callable[[], None], name: str) -> None:
        with self._lock:
            if self._closing.is_set():
                return
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)

    def _start_session_threads(self) -> None:
        _deadlines()
        if self.role == SessionRole.WORKER:
            self._start_thread(self._send_loop, "maru-write-done")
        if self._writes:
            self._start_thread(self._refill_loop, "maru-credit-refill")

    def _connect_loop(self) -> None:
        """connect_background's thread."""
        warned = _Throttle()
        pause = 0.05
        while True:
            try:
                conn, response = self._install_connection(first=True)
                break
            except AttachRefusedError as e:
                if e.permanent:
                    self.refused = e
                    logger.error("StorageService attach failed: %s", e)
                    self._attached.set()
                    self._ready.set()
                    return
                # e.g. a run that is ending: the next one takes the ATTACH
                warned("StorageService refused the ATTACH for now", e)
            except Exception as e:
                if self._closing.is_set():
                    return
                warned("cannot attach to the StorageService", e)
            if self._closing.wait(pause):
                return
            pause = min(pause * 2, CONNECT_RETRY_MAX_S)
        self._attached.set()
        with self._lock:
            storage = self._storage
        if storage is not None:
            try:
                storage.start_notifications()
            except RuntimeError:
                pass  # closed meanwhile; the keeper attaches again
        self._start_thread(self._keep_attached, "maru-storage-keeper")
        server = None
        pause = 0.05
        while not self._closing.is_set() and self.off is None:
            with self._lock:
                info = self.attach_info
            if info is not None:
                if server is None:
                    server = ServerConn(
                        info.server,
                        self.identity,
                        node_id=info.node_id,
                        node_epoch=info.node_epoch,
                        attached_epoch=lambda: self.node_epoch,
                        pid=info.pid,
                        pid_start=info.pid_start,
                        timeout_s=self.rpc_timeout_s,
                        lookup_timeout_s=self.config.lookup_timeout_ms / 1000,
                        role=self.role,
                    )
                    server.on_server_epoch.append(self._server_epoch_changed)
                    server.on_ssd_refusal = self._ssd_refused
                else:
                    # The node may have restarted meanwhile
                    server.node_epoch = info.node_epoch
                    server.pid, server.pid_start = info.pid, info.pid_start
                try:
                    server.open()
                    server.on_refused = self._turn_off
                    break
                except AttachRefusedError as e:
                    self._turn_off(e)
                    break
                except StorageUnavailableError as e:
                    warned("cannot open the MaruServer session", e)
            if self._closing.wait(pause):
                break
            pause = min(pause * 2, CONNECT_RETRY_MAX_S)
        with self._lock:
            installed = (
                server is not None and not self._closing.is_set() and self.off is None
            )
            if installed:
                self._server = server
        if not installed:
            if server is not None:
                server.close()  # no allocation yet: WORKER_CLOSE is safe
            return
        assert server is not None
        server.on_stale_node.append(self._stale_node)
        server.start()
        if self._local_credit:
            self._initial_credit()
        with self._lock:
            self._connected = True
        self._start_session_threads()
        self._refill_wake.set()
        self._ready.set()
        logger.info("connected to the StorageService and MaruServer")

    def _attach_request(self) -> AttachRequest:
        self._check_process()
        pid = self._pid
        if self._ssd and self._ssd.conn.closed:
            self._ssd.retire()
        self._ssd_mappings = [s for s in self._ssd_mappings if not s.unmapped.is_set()]
        for ssd in self._ssd_mappings:
            ssd.check_reattach()
        self._report_seq += 1
        objects = self.config.step_objects if self._writes else 0
        total = math.ceil(objects / (1 - self.config.rdma_load_reserve))
        return AttachRequest(
            engine_id=self.identity.engine_id,
            dp_index=self.identity.dp_index,
            tp_rank=self.identity.tp_rank,
            pid=pid,
            pid_start=process_start_time(pid),
            incarnation=self.identity.incarnation,
            namespace=self.identity.namespace,
            groups=[]
            if self.role == SessionRole.PROBE
            else [
                GroupLayout(
                    object_bytes=self.config.chunk_size_bytes,
                    layout=self.config.storage_schema,
                )
            ],
            protocol=MS_PROTOCOL,
            capabilities=[
                WORKER_RDMA_CAPABILITY,
                HINT_CAPABILITY,
                POOL_GROWTH_CAPABILITY,
                STAGED_STORE_CAPABILITY,
                SSD_STAGE_CAPABILITY,
                SSD_REMOTE_CAPABILITY,
                GRANT_PROGRESS_CAPABILITY,
                POOL_RECLAIM_CAPABILITY,
            ]
            + ([LOCAL_CREDIT_CAPABILITY] if self._writes else []),
            ssd_report_seq=self._report_seq,
            ssd_mapped=[
                SsdMapped(s.desc.staging_id, s.desc.size) for s in self._ssd_mappings
            ]
            + [SsdMapped(key, m.nbytes) for key, m in self._uninstalled_ssd.items()],
            instance=self.config.instance_id,
            staging_id=self._staging_id,
            role=self.role,
            step_objects=objects,
            staging_load_slots=total - objects,
            staging_slots=2 * self.config.staging_objects,
            registered_staging=self._rdma.staging.nbytes if self._rdma else 0,
        )

    def _first_attach(self) -> tuple[StorageConn, AttachResponse, list[int]]:
        """ATTACH, waiting up to node_connect_timeout_s for a node that is not
        listening yet (starting or restarting)."""
        deadline = time.monotonic() + self.config.node_connect_timeout_s
        pause = 0.05
        while True:
            try:
                return self._attach(
                    max(deadline - time.monotonic(), self.rpc_timeout_s)
                )
            except NodeNotListeningError as e:
                if time.monotonic() + pause > deadline:
                    raise
                if self._closing.wait(pause):
                    raise StorageUnavailableError(
                        "closed while waiting for the node"
                    ) from e
                pause = min(pause * 2, 0.5)

    def _install_connection(self, *, first, wait_for_node=False):
        with self._attach_attempt:
            if self.storage_connected:
                return self._storage, self.attach_info
            if wait_for_node:
                conn, response, fds = self._first_attach()
            else:
                conn, response, fds = self._attach(
                    max(self.config.node_connect_timeout_s, self.rpc_timeout_s)
                )
            self._take_attach(conn, response, fds, first)
            return conn, response

    def _attach(
        self, timeout_s: float
    ) -> tuple[StorageConn, AttachResponse, list[int]]:
        """One ATTACH within ``timeout_s``; close() cancels it."""
        conn = StorageConn(
            self._socket_path, on_notify=self._on_notify, on_lost=self._on_lost
        )
        with self._lock:
            if self._closing.is_set():
                raise StorageUnavailableError("the client is closed")
            self._connecting = conn
        try:
            response, fds = conn.connect(
                self._attach_request(), timeout_s, prepare=self._prepare_attach
            )
        finally:
            with self._lock:
                self._connecting = None
        return conn, response, fds

    def _prepare_attach(self, conn, response, fds):
        staged = [p for p in response.peers if p.stage]
        if (
            staged
            and not {SSD_REMOTE_CAPABILITY, STAGED_STORE_CAPABILITY}
            <= set(response.capabilities)
            and self.role == SessionRole.WORKER
        ):
            raise AttachRefusedError("invalid remote SSD capability")
        if staged and (
            len(response.peers) != 1
            or response.ssd
            or response.pools
            or staged[0].pools
            or not staged[0].node_epoch
            or not staged[0].boot
            or not staged[0].generation_known
            or not staged[0].agent_metadata
            or not staged[0].stage.valid(response.page_size)
            or not 0 <= response.ssd_frame_items <= staged[0].stage.frame_width(1, 0)
        ):
            raise AttachRefusedError("invalid remote SSD ATTACH")
        desc = response.ssd
        if desc:
            if (
                SSD_STAGE_CAPABILITY not in response.capabilities
                or not desc.staging_id
                or not desc.pool_id
                or desc.pool_generation < 1
                or desc.offset_align < 1
                or response.page_size % desc.offset_align
                or not 0 < desc.timeout_s < float("inf")
                or type(desc.max_frame_items) is not int
                or not 1 <= desc.max_frame_items <= MAX_BATCH
                or self.role != SessionRole.WORKER
                or response.pools
                or response.staging
            ):
                raise AttachRefusedError("invalid SSD ATTACH")
            fd, fds[desc.memfd] = fds[desc.memfd], -1
            conn.ssd_mapping = SharedStaging(fd, desc.size, response.page_size)

    def _take_attach(
        self, conn: StorageConn, response: AttachResponse, fds: list[int], first: bool
    ) -> None:
        """Take in an ATTACH reply (pools, credit and ops of its run); after
        close() nothing is installed (a re-attach close() gave up waiting on)."""
        remote_worker = (
            self.role == SessionRole.WORKER
            and WORKER_RDMA_CAPABILITY in response.capabilities
        )
        self._remote_attach_epoch = response.node_epoch if remote_worker else None
        try:
            with self._mapping_lock:
                self._install_attach(conn, response, fds, first, remote_worker)
        except AttachRefusedError:
            raise
        except Exception as e:
            if not remote_worker or self._closing.is_set():
                raise
            conn.close()
            if not first:
                raise
            raise AttachRefusedError(
                f"remote worker setup failed after ATTACH: {e!r}"
            ) from e

    def _install_attach(
        self,
        conn: StorageConn,
        response: AttachResponse,
        fds: list[int],
        first: bool,
        remote_worker: bool,
    ) -> None:
        added: list[str] = []
        unmapped: list[str] = []
        ssd = None
        try:
            if self._closing.is_set():
                raise StorageUnavailableError("the client is closed")
            if self.role == SessionRole.WORKER:
                if response.page_size < self.config.chunk_size_bytes:
                    raise AttachRefusedError(
                        f"the node page ({response.page_size} bytes) is smaller "
                        f"than an object ({self.config.chunk_size_bytes} bytes)"
                    )
                if response.budgets is None:
                    raise StorageUnavailableError("the ATTACH reply has no budgets")
                if (
                    first
                    and self._writes
                    and STAGED_STORE_CAPABILITY not in response.capabilities
                ):
                    b = response.budgets
                    logger.info(
                        "credit: %d pages at hand, up to %d pages a step asks for",
                        b.credit_refill_high // response.page_size,
                        b.credit_max_bytes // response.page_size,
                    )
                if first and 2 * self.config.chunk_size_bytes <= response.page_size:
                    logger.warning(
                        "objects of %d bytes fill %d%% of the node's %d-byte pages; "
                        "a node page_size near the object size wastes less",
                        self.config.chunk_size_bytes,
                        100 * self.config.chunk_size_bytes // response.page_size,
                        response.page_size,
                    )
            if remote_worker:
                if response.staging is not None:
                    settings = response.staging
                    if self._rdma is not None and (
                        self._rdma.staging.nbytes != settings.size
                        or self.config.rdma_device != settings.rdma_device
                    ):
                        raise AttachRefusedError("worker staging settings changed")
                    self.config.rdma_staging_size = settings.size
                    if (
                        self.config.staging_objects
                        and GRANT_PROGRESS_CAPABILITY in response.capabilities
                    ):
                        self.config.rdma_load_reserve = 0.5
                    self.config.rdma_device = settings.rdma_device
                    self.config.rdma_timeout_s = settings.timeout_s
                if self._rdma is None:
                    while True:
                        try:
                            self._rdma = WorkerRdma(
                                self.config,
                                response.page_size,
                                quarantine_max=response.staging.quarantine_max
                                if response.staging
                                else None,
                                on_lost=self._on_lost,
                            )
                            break
                        except StagingAllocationError:
                            if (
                                GRANT_PROGRESS_CAPABILITY not in response.capabilities
                                or response.staging is None
                            ):
                                raise
                            slots = self.config.rdma_staging_size // response.page_size
                            if slots <= 2:
                                conn.request(
                                    NodeMessageType.DETACH,
                                    DetachRequest(staging_released=True),
                                    self.rpc_timeout_s,
                                )
                                raise
                            self.config.rdma_staging_size = (
                                max(2, slots // 2) * response.page_size
                            )
                            logger.warning(
                                "worker staging registration reduced from %d to %d bytes",
                                slots * response.page_size,
                                self.config.rdma_staging_size,
                            )
                elif self._rdma.staging.slot_bytes != response.page_size:
                    raise AttachRefusedError("RDMA page size changed")
                join = ReadJoinRequest(self._rdma.name, self._rdma.transport.metadata())
                if GRANT_PROGRESS_CAPABILITY in response.capabilities:
                    join.staging_bytes = self._rdma.staging.nbytes
                    join.write_slots = self._rdma.write_slots
                timeout_s = max(self.config.node_connect_timeout_s, self.rpc_timeout_s)
                join_error = AttachRefusedError if first else StorageUnavailableError
                try:
                    deadline = time.monotonic() + timeout_s
                    while True:
                        left = deadline - time.monotonic()
                        if left <= 0:
                            raise TimeoutError
                        try:
                            joined = conn.request(NodeMessageType.READ_JOIN, join, left)
                        except StorageUnavailableError as e:
                            if first and conn.closed:
                                # A lost connection: the next attach may work
                                raise AttachRefusedError(
                                    f"connection lost at READ_JOIN: {e}",
                                    permanent=False,
                                ) from e
                            raise
                        if joined.status != Status.BUSY:
                            break
                        if self._closing.wait(
                            min(BUSY_RESEND_S, deadline - time.monotonic())
                        ):
                            raise StorageUnavailableError("the client is closed")
                except TimeoutError as e:
                    raise join_error(
                        f"READ_JOIN timed out after {timeout_s:g} s"
                    ) from e
                if joined.status != Status.OK:
                    raise join_error(
                        f"READ_JOIN refused: {joined.error or joined.status}"
                    )
                if join.staging_bytes:
                    if (joined.staging_bytes, joined.write_slots) != (
                        join.staging_bytes,
                        join.write_slots,
                    ):
                        raise join_error("worker staging approval changed")
                    settings.size = joined.staging_bytes
                    settings.write_slots = joined.write_slots
                    settings.quarantine_max = min(
                        settings.quarantine_max, settings.size
                    )
                    logger.info(
                        "registered worker staging %d bytes, %d write slots",
                        settings.size,
                        settings.write_slots,
                    )
            same_run = response.node_epoch == self.node_epoch
            with self._lock:
                # Its pools are not old ones while they are installed
                self._attaching_epoch = response.node_epoch
            for descriptor in response.pools:
                mapped = self.pools.get(descriptor.pool.pool_id)
                if same_run and mapped and mapped.node_epoch == response.node_epoch:
                    continue  # still mapped
                if descriptor.dax is not None:
                    try:
                        self.pools.add_dax(descriptor, response.node_epoch)
                    except (OSError, RuntimeError, ValueError) as e:
                        logger.error(
                            "cannot map CXL pool %s: %s", descriptor.pool.pool_id, e
                        )
                        unmapped.append(descriptor.pool.pool_id)
                        continue
                elif descriptor.memfd is not None:
                    # pools.add closes the fd, also on failure
                    fd, fds[descriptor.memfd] = fds[descriptor.memfd], -1
                    self.pools.add(descriptor, fd, response.node_epoch)
                else:
                    continue
                added.append(descriptor.pool.pool_id)
            if response.ssd:
                mapping = conn.ssd_mapping
                mapping.cuda_register()
                ssd = WorkerSsd(
                    self.config,
                    mapping,
                    conn,
                    response.ssd,
                    response.node_epoch,
                    self.identity.incarnation,
                    self._stopped,
                )
            close_fds(fds)  # those of pools still mapped
            if self._rdma is not None:
                self._peer_cursor = 0
                self._rdma.attach_connection(conn, drop_credits=not same_run)
        except BaseException:
            with self._lock:
                self._attaching_epoch = None
            close_fds(fds)
            self._discard_attach(conn, response)
            raise
        old_ops = None
        with self._lock:
            self._attaching_epoch = None
            # close() sets _closing under this lock: it sees what is installed
            closed = self._closing.is_set() or conn.closed
            lost = conn.closed and not self._closing.is_set()
            if not closed:
                if not same_run:
                    self._grant_notice = (0, None)
                    self.credits.reset(response.node_epoch)
                    if self.node_epoch is not None:
                        logger.warning(
                            "the StorageService restarted (node epoch %s -> %s); "
                            "old credit and unresolved writes are dropped",
                            self.node_epoch,
                            response.node_epoch,
                        )
                    self.node_epoch = response.node_epoch
                    old_ops = self._ops
                    self._ops = OpTracker(
                        self.identity.incarnation, response.node_epoch
                    )
                    self._credit_op = None
                    self._returns.clear()
                if (
                    LOCAL_CREDIT_CAPABILITY in response.capabilities
                    and response.budgets
                ):
                    self._local_target = response.budgets.credit_refill_high
                    self._mapped_cursor = 0
                    self._batch_remaining = False
                    self._room_version += 1
                    self._short_need = None
                    if not same_run:
                        self._short_reason = None if self._local_target else "node_cap"
                        self._credit_paused = False
                        self._demand = self._demand_taken = 0
                if ssd:
                    ssd.activate()
                    self._ssd_mappings.append(ssd)
                self._ssd = ssd
                self._ssd_drained = (
                    SSD_STAGE_CAPABILITY in response.capabilities and ssd is None
                )
                self.attach_info = response
                self._unmapped_pools = unmapped
                self._storage = conn
                self._count("attach")
                self._cv.notify_all()
        self._end_unresolved_writes(old_ops)
        if closed:
            self._discard_attach(conn, response)
            for pool_id in added:
                self.pools.remove(pool_id)
            if lost and first and remote_worker:
                # The connection ended, not this setup: the next attach may work
                raise AttachRefusedError(
                    "connection lost during attach", permanent=False
                )
            raise StorageUnavailableError("closed during attach")
        if self._rdma is not None:
            self._rdma.notify_peers(response.peers, conn)
        if not first:
            if same_run:
                self._resend_unresolved()
            elif self._server is not None:
                self._move_session(response)
            conn.start_notifications()
            self._refill_wake.set()
            self._unmap_unused_old_pools()

    def _discard_attach(self, conn, response):
        try:
            mapping = getattr(conn, "ssd_mapping", None)
            if mapping is not None:
                key = response.ssd.staging_id
                self._uninstalled_ssd[key] = mapping
                addr = mapping.take_address()
                if addr is not None:
                    mapping.unmap(addr)
                    del self._uninstalled_ssd[key]
        except Exception:
            logger.exception("closing uninstalled SSD staging failed")
        finally:
            conn.close()

    def close(self) -> None:
        """Return unused credit, WORKER_CLOSE, DETACH and unmap the pools.
        Pools of allocations a copy may still write, and of reads not yet
        released, stay mapped and registered until the process ends, so each
        such close() keeps them."""
        self._check_process()
        if self._stopped.is_set():
            from .worker_rdma import _KEPT_UNTIL_EXIT

            _KEPT_UNTIL_EXIT.append(self)
            return
        with self._lock:
            if self._closing.is_set():
                return
            self._closing.set()
            self._cv.notify_all()
            handles = [h for h in self._handles if h.state == "writing"]
            reads = list(self._reads)
            connecting = self._connecting
            connect_thread = self._connect_thread
        if self._rdma is not None:
            self._rdma.stop_slot_waits()
            self._rdma.advance()
        self._hints.close(timeout_s=1, end_open=True)
        if connecting is not None:
            connecting.close()
        if handles:
            # Copies into them may still run: no DETACH, no WORKER_CLOSE, and
            # their pools stay mapped and registered; the node cleans up when
            # this process ends
            logger.warning(
                "closing with %d allocations not stored or freed; their credit "
                "stays with the StorageService until this process ends",
                len(handles),
            )
        if reads:
            # A copy may still read them: their pins stay until the node
            # reports this process's exit (no WORKER_CLOSE, no DETACH)
            logger.warning(
                "closing with %d pinned reads not released; their pools stay "
                "mapped and their pins held until this process ends",
                len(reads),
            )
        self._refill_wake.set()
        self._credit_freed.set()
        self.credits.close()  # no credit wait outlasts close()
        self._lost.set()
        with self._sends_cv:
            self._sends_cv.notify_all()
        if connect_thread is not None:
            connect_thread.join(timeout=CLOSE_TIMEOUT_S)
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=CLOSE_TIMEOUT_S)
        with self._lock:
            for handle in list(self._handles):
                if self._stopped.is_set():
                    break
                if handle.ssd_page is not None and handle.state == "submitted":
                    self._finish_handle(handle, "freed")
                    self.credits.put([handle.location], handle.node_epoch)
        storage = self._storage
        if storage is not None and not storage.closed:
            if self._local_credit:
                with self._cv:
                    self._cv.wait_for(
                        lambda: self._credit_op is None or storage.closed,
                        CLOSE_TIMEOUT_S,
                    )
            unused = self.credits.take_all()
            try:
                for i in range(0, len(unused), MAX_BATCH):
                    storage.request(
                        NodeMessageType.CREDIT_RETURN,
                        CreditReturnRequest(credits=unused[i : i + MAX_BATCH]),
                        CLOSE_TIMEOUT_S,
                    )
            except Exception as e:
                logger.warning("returning credit before closing failed: %s", e)
        # MaruServer drops our pins on WORKER_CLOSE, or on the WORKER_EXIT the
        # node reports once this process ends. A DETACH makes the node forget
        # us, so it goes only once MaruServer holds nothing of ours.
        staging_released = self._rdma is not None and self._rdma.close()
        ssd_owned = False
        for ssd in self._ssd_mappings:
            ssd.retire()
            ssd_owned |= ssd.has_owners()
        owned = (
            ssd_owned
            or handles
            or reads
            or (self._rdma is not None and self._rdma.has_owners())
        )
        with self._lock:
            server, self._server = self._server, None
            ended = not self._keep_exit_watch
        if server is not None:
            ended = server.close(goodbye=not (owned or self._stopped.is_set()))
        if ended and not owned and not self._stopped.is_set():
            try:
                if storage is not None and not storage.closed:
                    storage.request(
                        NodeMessageType.DETACH,
                        DetachRequest(staging_released, self._ssd_unmapped()),
                        CLOSE_TIMEOUT_S,
                    )
            except Exception as e:
                logger.warning("DETACH before closing failed: %s", e)
        self._teardown(writing=handles, reading=reads)
        reads_seen = {
            name: n
            for name, n in sorted(self._counters().items())
            if name.startswith("retrieve_")
        }
        if reads_seen:
            logger.info(
                "maru_node worker %s reads: %s", self.identity.incarnation, reads_seen
            )

    def _ssd_unmapped(self) -> list[str]:
        """Ids of retired SSD stagings whose mapping is gone, after waiting
        for each that no view exports to unmap."""
        for ssd in self._ssd_mappings:
            if not ssd.staging.has_exports():
                ssd.unmapped.wait(CLOSE_TIMEOUT_S)
        return [s.desc.staging_id for s in self._ssd_mappings if s.unmapped.is_set()]

    def _teardown(
        self,
        goodbye: bool = True,
        writing: list[CreditHandle] | None = None,
        reading: list[PinnedRead] | None = None,
    ) -> None:
        """``writing``: handles a copy may still write, ``reading``: reads it
        may still read; their views and pools are left as they are."""
        kept = set(writing or ())
        with self._lock:
            storage, self._storage = self._storage, None
            if self._ssd:
                self._ssd.retire()
            server, self._server = self._server, None
            self._connected = False
            # A later connect() starts as a new run: its pools get mapped
            self.node_epoch = None
            old_ops, self._ops = self._ops, None
            self.attach_info = None
            for handle in self._handles:
                if handle not in kept:
                    handle.buf = RELEASED_VIEW
            self._handles.clear()
            self._cv.notify_all()
        if self._rdma is not None:
            self._rdma.connection_lost(storage)
        self._end_unresolved_writes(old_ops)
        if storage is not None:
            storage.close()
        if server is not None:
            server.close(goodbye=goodbye)
        self.pools.close(
            keep={h.location.pool_id for h in kept if h.location is not None}
            | {r.location.pool_id for r in reading or ()}
        )

    @property
    def connected(self) -> bool:
        with self._lock:
            return self._connected and not self._closing.is_set()

    @property
    def storage_connected(self) -> bool:
        with self._lock:
            return self._storage is not None and not self._storage.closed

    def _check_process(self):
        if os.getpid() != self._pid:
            raise StorageUnavailableError("create a fresh client after fork")

    def _ensure(self, data: bool = True) -> None:
        self._check_process()
        if self._stopped.is_set() or not self.connected:
            raise StorageUnavailableError("the maru_node client is not connected")

    def healthcheck(self) -> bool:
        """Both connections are up and MaruServer answers a heartbeat."""
        self._check_process()
        server = self._server
        return bool(
            self.connected
            and self.storage_connected
            and server is not None
            and server.heartbeat_once()
        )

    def _count(self, name: str, n: int = 1) -> None:
        with self._stats_lock:
            self.stats[name] += n

    def _count_all(self, counts: collections.Counter[str]) -> None:
        with self._stats_lock:
            self.stats.update(counts)

    def local_stats(self) -> dict:
        """This client's counters and holdings (no MaruServer call)."""
        rdma = self._rdma.snapshot() if self._rdma else None
        with self._lock:
            return {
                "node_epoch": self.node_epoch,
                "storage_connected": self.storage_connected,
                "unused_credit_bytes": self.credits.unused_bytes,
                **(
                    {
                        "credit_target_bytes": self._local_target,
                        "credit_short_reason": self._short_reason,
                    }
                    if self._local_credit
                    else {}
                ),
                "allocations": len(self._handles),
                "pinned_reads": len(self._reads),
                "pools": self.pools.pool_ids(),
                "rdma": rdma,
                "counters": self._counters(),
            }

    def _counters(self) -> dict[str, int]:
        with self._stats_lock:
            return dict(self.stats)

    @property
    def server_conn(self) -> ServerConn | None:
        return self._server

    @property
    def page_size(self) -> int:
        return self.attach_info.page_size if self.attach_info else 0

    def storage_gpu_accessible(self) -> bool:
        """Whether every mapped pool is page-locked for GPU copy kernels."""
        if self._ssd:
            return not self._ssd.closed and self._ssd.staging.cuda_registered
        mapped = (
            self.pools.page_locked()
            if self.pools.pool_ids()
            else self._rdma is not None
        )
        return mapped and (self._rdma is None or self._rdma.staging.cuda_registered)

    # ----------------------------------------------------------------- writes

    @property
    def _staged_store(self):
        return (
            self.attach_info is not None
            and STAGED_STORE_CAPABILITY in self.attach_info.capabilities
        )

    @property
    def grant_progress(self):
        return (
            self._staged_store
            and GRANT_PROGRESS_CAPABILITY in self.attach_info.capabilities
        )

    def record_device_buffer_full(self):
        self._count("store_skipped_device_buffer_full")

    def alloc(
        self,
        size: int,
        route_key: str | None = None,
        wait_s: float | None = 0.0,
        retry_later: bool = False,
        *,
        offthread: bool = False,
    ) -> CreditHandle:
        """Take a mapped page or a remote staging slot. Only a background
        caller supplies a staging wait. Count a retry_later miss as deferred."""
        if self.off is not None:
            self._count("store_skipped_off")
            if self._staged_store:
                raise StorageUnavailableError(str(self.off))
            raise CreditUnavailableError(f"Maru is off on this worker: {self.off}")
        self._ensure()
        if self.role == SessionRole.PROBE:
            raise RuntimeError("A metadata-only handler cannot allocate memory")
        if not self._writes:
            raise CreditUnavailableError("this worker only loads; it holds no credit")
        if type(size) is not int or not 0 < size <= self.config.chunk_size_bytes:
            raise ValueError(
                f"an allocation holds 1..{self.config.chunk_size_bytes} bytes"
            )
        if not self.storage_connected or self._ssd_drained:
            self._count("store_skipped_unavailable")
            if self._staged_store:
                raise StorageUnavailableError("remote worker unavailable")
            raise CreditUnavailableError(
                "the StorageService is unreachable; skipping this store"
            )
        if self._staged_store:
            if wait_s is None and not self.grant_progress:
                wait_s = 0.0
            with self._lock:
                epoch = self.node_epoch
            remote = self._rdma.alloc_write(None, size, wait_s)
            if remote is None:
                if (
                    self.grant_progress
                    and not retry_later
                    and self._rdma.at_write_limit()
                ):
                    self._count("store_skipped_approved_range")
                self._count(
                    "store_deferred_no_staging"
                    if retry_later
                    else "store_skipped_no_staging"
                )
                raise CreditUnavailableError("no remote staging slot")
            handle = CreditHandle(remote.view, None, epoch, size, remote=remote)
            with self._lock:
                if self._stopped.is_set():
                    raise StorageUnavailableError("worker stopped")
                if (
                    self.off is None
                    and not self._closing.is_set()
                    and epoch == self.node_epoch
                ):
                    self._register_handle(handle)
                    return handle
            self._rdma.release_write(remote)
            raise StorageUnavailableError("remote worker unavailable")
        local = self._local_credit
        if local:
            with self._lock:
                taken = self.credits.take()
                if self._credit_paused:
                    self._short_need = None
                    self._credit_paused = False
                if taken is None and self._demand <= self._demand_taken:
                    self._demand = self.attach_info.page_size
                    self._demand_taken = 0
                if taken and self._demand:
                    self._demand_taken += taken[0].length
                reason = self._short_reason or "exhausted"
            self._refill_wake.set()
        else:
            taken = self.credits.take()
        dynamic = (
            self.attach_info and POOL_GROWTH_CAPABILITY in self.attach_info.capabilities
        )
        if dynamic and not local and taken is None and not self._demand:
            self.want_credit(1)
        if (
            taken is None
            and self._ssd is None
            and wait_s is not None
            and wait_s > 0
            and not local
        ):
            self._refill_wake.set()
            taken = self.credits.take(wait_s)
        elif taken is None and self._ssd is None and not dynamic:
            taken = self._wait_step_credit()
        if taken is None:
            self._count(
                "store_deferred_no_credit" if retry_later else "store_skipped_no_credit"
            )
            self._refill_wake.set()
            if local:
                prefix = (
                    "store_deferred_no_credit"
                    if retry_later
                    else "store_skipped_no_credit"
                )
                self._count(f"{prefix}_{reason}")
                raise CreditUnavailableError(f"no credit at hand ({reason})")
            raise CreditUnavailableError("no credit at hand; skipping this store")
        credit, node_epoch = taken
        with self._lock:
            if self._demand and not local:
                self._demand_taken += credit.length
        remote = None
        ssd_page = None
        try:
            if credit.kind == PoolKind.SSD:
                reader = self._ssd
                if reader:
                    ssd_page = reader.alloc_write(
                        credit, node_epoch, offthread=offthread
                    )
                if ssd_page is None:
                    self.credits.put([credit], node_epoch)
                    raise CreditUnavailableError("no SSD staging page")
                view = ssd_page.view[:size]
            elif self._rdma is not None and self._rdma.owns_credit(credit):
                if node_epoch != self.node_epoch:
                    raise StaleRunError("credit run ended")
                remote = self._rdma.alloc_write(credit, size)
                if remote is None:
                    if self._rdma.discard_retired_credit(credit):
                        self.credits.discard(self._rdma.discard_retired_credit)
                        self._refill_wake.set()
                        raise CreditUnavailableError("write domain ended")
                    self.credits.put([credit], node_epoch)
                    raise CreditUnavailableError("no remote staging slot")
                view = remote.view
            else:
                view = self.pools.view(credit, size, node_epoch=node_epoch)
        except LocationError as e:
            with self._lock:
                ended = node_epoch != self.node_epoch
            if ended or isinstance(e, StaleRunError):
                # Of an ended run: not given back to the new one
                self._count("store_skipped_stale_run")
                raise CreditUnavailableError(f"credit of an ended run: {e}") from e
            # Given back: the node may give it to a worker that maps it
            logger.error("a credit outside the mapped pools: %s", e)
            if local:
                self._post(lambda: self._return_credits([credit]))
            else:
                self._return_credits([credit])
            self._count("store_skipped_unmapped")
            raise CreditUnavailableError(f"credit of an unmapped pool: {e}") from e
        handle = CreditHandle(
            buf=view,
            location=credit,
            node_epoch=node_epoch,
            size=size,
            remote=remote,
            ssd_page=ssd_page,
        )
        with self._lock:
            # Against Maru turning off (under this lock), which ends the
            # session once no handle is writing
            off = self.off is not None
            if not off:
                self._register_handle(handle)
            info = self.attach_info
        if off:
            if ssd_page:
                ssd_page.owner.release_write(ssd_page)
            if remote is not None:
                self._rdma.release_write(remote)
            self._return_credits([credit])
            self._count("store_skipped_off")
            raise CreditUnavailableError("Maru is off")
        if (
            info is not None
            and info.budgets is not None
            and not local
            and self.credits.unused_bytes < info.budgets.credit_refill_low
        ):
            self._refill_wake.set()
        if self._stopped.is_set():
            raise StorageUnavailableError("worker stopped")
        return handle

    def _register_handle(self, handle: CreditHandle) -> None:
        """Caller holds the client lock. Order registration with CUDA stop."""
        with self._write_handoff:
            if self._stopped.is_set():
                raise StorageUnavailableError("worker stopped")
            self._handles.add(handle)

    def _own(self, handle) -> CreditHandle:
        with self._lock:
            if not isinstance(handle, CreditHandle) or handle not in self._handles:
                raise ValueError("Allocation does not belong to this maru_node client")
        return handle

    def free(self, handle: CreditHandle) -> None:
        """Give back an unstored allocation; a stored one is left alone."""
        self._check_process()
        if self._stopped.is_set():
            return
        with self._lock:
            if not isinstance(handle, CreditHandle) or handle not in self._handles:
                return
            if handle.state != "writing":
                return
            self._finish_handle(handle, "freed")
            reuse = handle.node_epoch == self.node_epoch
            if reuse and handle.location is not None:
                cached = self.credits.put([handle.location], handle.node_epoch)
                if cached and self._local_credit:
                    self._trim_local()
        if not reuse:
            self._unmap_unused_old_pools()
        elif handle.location is not None and not cached:
            self._return_credits([handle.location])
        if self.off is not None:
            self._end_session_when_off()

    def _finish_handle(self, handle: CreditHandle, state: str) -> None:
        """Caller holds the lock."""
        if self._stopped.is_set():
            return
        handle.state = state
        if handle.ssd_page is not None:
            handle.ssd_page.owner.release_write(
                handle.ssd_page, unknown=state == "unknown"
            )
        if handle.remote is not None:
            self._rdma.release_write(handle.remote)
        handle.buf = RELEASED_VIEW
        self._handles.discard(handle)
        self._cv.notify_all()

    def has_local(self, key: str) -> bool:
        """KV has no owner here."""
        return False

    def batch_store(self, keys: list[str], handles: list[CreditHandle]) -> list[bool]:
        """Publish written allocations; one bool per key. Waits at most
        ``store_timeout_s``: unfinished items are False, their op stays
        tracked and their pages stay with the node. Items the node refuses,
        or that are not sent because the StorageService link is down or the
        client stopped, are False before that."""
        chunks = self._submit_store(keys, handles)
        out = [False] * len(keys)
        deadline = time.monotonic() + self.config.store_timeout_s
        for start, future in chunks:
            try:
                results = future.result(max(0.0, deadline - time.monotonic()))
            except FutureTimeout:
                self._count("store_timeout")
                continue
            out[start : start + len(results)] = results
        return out

    def store_async(self, keys: list[str], handles: list[CreditHandle]) -> Future:
        """batch_store as a future (no timeout); WRITE_DONE goes from the
        sender thread."""
        chunks = self._submit_store(keys, handles)
        future: Future = Future()
        if not chunks:
            future.set_result([])
            return future

        lock = threading.Lock()
        remaining = [len(chunks)]

        def gather(_=None) -> None:
            # Chunks may finish on different threads: the last one answers
            with lock:
                remaining[0] -= 1
                if remaining[0]:
                    return
            out = []
            for _, c in chunks:
                out.extend(c.result())
            future.set_result(out)

        for _, c in chunks:
            c.add_done_callback(gather)
        return future

    def _submit_store(self, keys, handles) -> list[tuple[int, Future]]:
        """Check and mark every handle at once (free() cannot slip between),
        then queue WRITE_DONE in batches."""
        if len(keys) != len(handles):
            raise ValueError("keys and handles must have the same length")
        if len({id(h) for h in handles}) != len(handles):
            raise ValueError("An allocation can only be stored once per batch")
        for key in keys:
            if not isinstance(key, str) or not key or len(key) > 4096:
                raise ValueError("Invalid key")
        with self._lock:
            self._ensure()
            for handle in handles:
                self._own(handle)
                if handle.state != "writing":
                    raise ValueError("The allocation was already submitted")
            if self._closing.is_set() or self.off is not None:
                raise StorageUnavailableError("worker unavailable")
            for handle in handles:
                handle.state = "submitted"
            reader = self._ssd
            if reader is None:
                chunks = []
                for staged, group in itertools.groupby(
                    enumerate(handles), key=lambda item: item[1].location is None
                ):
                    items = list(group)
                    if staged:
                        deadline = time.monotonic() + self.config.store_timeout_s
                        for i, handle in items:
                            handle.grant_deadline = deadline
                            if self.grant_progress:
                                self._rdma.submitting_write(handle.remote)
                            future = Future()
                            self._staged.append((keys[i], handle, future))
                            chunks.append((i, future))
                            _deadlines().schedule(
                                deadline,
                                lambda h=handle, f=future: self._skip_staged(h, f),
                            )
                        self._refill_wake.set()
                    else:
                        start = items[0][0]
                        end = start + len(items)
                        for i in range(start, end, MAX_BATCH):
                            stop = min(i + MAX_BATCH, end)
                            future = Future()
                            chunks.append((i, future))
                            self._queue_store(keys[i:stop], handles[i:stop], future)
                return chunks
        limit = reader.desc.max_frame_items
        chunks = [(i, Future()) for i in range(0, len(keys), limit)]
        frames = iter(
            [
                (keys[i : i + limit], handles[i : i + limit], future)
                for i, future in chunks
            ]
        )

        def queue_frames(_=None):
            for frame_keys, frame_handles, future in frames:
                self._queue_store(frame_keys, frame_handles, future)
                if future is not chunks[-1][1] and not future.done():
                    future.add_done_callback(queue_frames)
                    return

        queue_frames()
        return chunks

    def _queue_store(self, keys, handles, future: Future) -> None:
        def send() -> None:
            try:
                self._send_write_done(keys, handles, future)
            except Exception:
                logger.exception("sending WRITE_DONE failed")
                if not future.done():
                    future.set_result([False] * len(keys))

        if not self._post(send):
            if not self._stopped.is_set():
                with self._lock:
                    unused = [
                        h.location for h in handles if h.node_epoch == self.node_epoch
                    ]
                    for handle in handles:
                        self._finish_handle(handle, "freed")
                self._return_credits(unused)
            future.set_result([False] * len(keys))

    def _post(self, task: Callable[[], object]) -> bool:
        """Run ``task`` on the sender thread (never on the receive thread).
        False once the sender has ended; the task is then not run."""
        with self._sends_cv:
            if self._sender_ended:
                return False
            self._sends.append(task)
            self._sends_cv.notify()
        return True

    def _send_loop(self) -> None:
        while True:
            with self._sends_cv:
                while not self._sends and not self._closing.is_set():
                    self._sends_cv.wait()
                if not self._sends:
                    self._sender_ended = True
                    return
                task = self._sends.popleft()
            # After stop() each task still runs and answers without sending
            try:
                task()
            except Exception:
                logger.exception("a send task failed")

    def _send_write_done(self, keys, handles, future: Future) -> None:
        results = [False] * len(keys)
        if self._stopped.is_set():
            future.set_result(results)
            return
        if any(h.ssd_page is not None for h in handles):
            self._store_ssd(keys, handles, future)
            return
        live = []
        returns: list[Location] = []
        with self._lock:
            storage, ops, epoch = self._storage, self._ops, self.node_epoch
            for i, handle in enumerate(handles):
                if handle.node_epoch != epoch:
                    self._finish_handle(handle, "dropped")
                elif storage is None or storage.closed:
                    self._finish_handle(handle, "freed")
                    self._count("store_skipped_unavailable")
                    if not self._staged_store:
                        if not self.credits.put([handle.location], handle.node_epoch):
                            returns.append(handle.location)
                        elif self._local_credit:
                            self._trim_local()
                else:
                    live.append(i)
        if returns:
            self._return_credits(returns)
        if self.off is not None:
            self._end_session_when_off()
        if len(live) < len(handles):
            self._unmap_unused_old_pools()
        if not live:
            future.set_result(results)
            return
        remote = {i: handles[i].remote for i in live if handles[i].remote is not None}
        ends = {}
        if remote:
            written = self._rdma.write_batch(list(remote.values()))
            if self._stopped.is_set():
                future.set_result(results)
                return
            ends = {i: written[buffer] for i, buffer in remote.items()}
            unposted = [i for i, end in ends.items() if end == TransferEnd.NOT_POSTED]
            unknown = sum(end == TransferEnd.UNKNOWN for end in ends.values())
            if unknown:
                self._count("store_skipped_write_unknown", unknown)
            if unposted:
                self._count("store_skipped_write_not_posted", len(unposted))
                self._abort([handles[i].location for i in unposted])
                with self._lock:
                    for i in unposted:
                        self._finish_handle(handles[i], "freed")
                live = [i for i in live if ends.get(i) != TransferEnd.NOT_POSTED]
        if self._stopped.is_set() or not live:
            future.set_result(results)
            return
        assert ops is not None
        request = ops.origin.stamp(
            WriteDoneRequest(
                op=PLACEHOLDER_OP,
                items=[
                    WriteDoneItem(
                        key=Key(self.identity.namespace, keys[i]),
                        credit=handles[i].location,
                        logical_bytes=handles[i].size,
                        domain=handles[i].remote.agent.domain
                        if handles[i].remote
                        else None,
                        end=ends.get(i, TransferEnd.DONE),
                    )
                    for i in live
                ],
                wait=WaitLevel.PUBLISHED,
            )
        )
        credits = [handles[i].location for i in live]
        abortable = [handles[i].location for i in live if handles[i].remote is None]
        with self._lock:
            for i in live:
                self._finish_handle(handles[i], "done")

        def complete(values=None):
            nonlocal future
            with self._lock:
                target, future = future, None
            if target is None or self._stopped.is_set():
                return
            if values is None:
                self._count("write_done_unknown")
                values = [False] * len(keys)
            target.set_result(values)

        def on_result(response, _storage) -> None:
            # UNKNOWN is terminal: no resend, ABORT or credit return
            if response is None or response.status == Status.UNKNOWN:
                complete()
                return
            if response.status != Status.OK:
                logger.error(
                    "WRITE_DONE refused: %s %s", response.status, response.error
                )
                self._abort(abortable)
                complete(results)
                return
            if len(response.items) != len(live):
                complete()
                return
            rejected = [
                credit
                for credit, outcome in zip(credits, response.items, strict=True)
                if credit in abortable
                and outcome.result not in (ItemResult.ADDED, ItemResult.DUPLICATE)
            ]
            if rejected:
                self._abort(rejected)

            for i, outcome in zip(live, response.items, strict=True):
                results[i] = ends.get(
                    i, TransferEnd.DONE
                ) == TransferEnd.DONE and outcome.result in (
                    ItemResult.ADDED,
                    ItemResult.DUPLICATE,
                )
            complete(results)

        reply = self._send_op(NodeMessageType.WRITE_DONE, request, on_result, ops)
        # The node no longer counts these pages against our credit
        self._credit_freed.set()
        self._credit_room_changed()

        def done(f: Future) -> None:
            try:
                f.result()
            except Exception:
                complete()
                return

        reply.add_done_callback(done)

    def _store_ssd(self, keys, handles, future):
        results = [False] * len(keys)
        items = []
        indices = []
        reader = self._ssd
        with self._lock:
            for i, (key, handle) in enumerate(zip(keys, handles, strict=True)):
                if self._stopped.is_set():
                    future.set_result(results)
                    return
                if handle.state != "submitted":
                    continue
                page = handle.ssd_page
                if not (
                    reader
                    and page
                    and page.owner is reader
                    and not reader.closed
                    and not reader.conn.closed
                ):
                    self._finish_handle(handle, "dropped")
                    self.credits.put([handle.location], handle.node_epoch)
                    continue
                handle.state = "sending"
                items.append((Key(self.identity.namespace, key), handle))
                indices.append(i)

        def complete(sent):
            returns = []
            rejected = []
            try:
                reply = sent.result() if sent else None
                unknown = False
            except Exception:
                reply, unknown = None, True
            with self._lock:
                for j, i in enumerate(indices):
                    if self._stopped.is_set():
                        break
                    handle = handles[i]
                    self._finish_handle(handle, "unknown" if unknown else "done")
                    if handle.node_epoch != self.node_epoch:
                        continue
                    if unknown:
                        returns.append(handle.location)
                    elif reply is None:
                        self.credits.put([handle.location], handle.node_epoch)
                    elif reply.items[j].result in (
                        ItemResult.ADDED,
                        ItemResult.DUPLICATE,
                    ):
                        results[i] = True
                    else:
                        rejected.append(handle.location)
            if returns:
                self._post(lambda: self._return_credits(returns))
            if rejected:
                self._abort(rejected)
            self._refill_wake.set()
            future.set_result(results)

        sent = reader.store(items) if items else None
        if sent is not None:
            sent.add_done_callback(complete)
        else:
            complete(None)

    def _abort(self, credits: list[Location]) -> None:
        """ABORT refused credits (from the sender thread); never written again."""
        self._post(lambda: self._abort_now(credits))

    def _abort_now(self, credits: list[Location]) -> None:
        with self._lock:
            ops = self._ops
        if ops is None or not credits:
            return
        for i in range(0, len(credits), MAX_BATCH):
            request = ops.origin.stamp(
                AbortRequest(op=PLACEHOLDER_OP, credits=credits[i : i + MAX_BATCH])
            )
            self._send_op(NodeMessageType.ABORT, request, lambda _r, _s: None, ops)
        self._credit_freed.set()
        self._credit_room_changed()

    def _send_op(
        self,
        code: NodeMessageType,
        request,
        on_result: Callable,
        ops: OpTracker,
        resend: bool = False,
        *,
        deadline: float | None = None,
        give_up: Callable[[], bool] | None = None,
    ) -> Future:
        """Send an op, tracked until its result is known; on_result runs once.
        Unknown and BUSY stay tracked: resent after a reconnect or a pause.
        Once ``give_up()``, a BUSY answer ends the op: on_result(None, None)."""
        reply: Future = Future()
        if self._stopped.is_set():
            reply.set_exception(StorageUnavailableError("worker stopped"))
            return reply
        with self._lock:
            if ops is not self._ops:
                reply.set_exception(StorageUnavailableError("the run ended"))
                return reply
            if resend:
                if not ops.update(request):
                    reply.set_exception(StorageUnavailableError("already resolved"))
                    return reply
            else:
                ops.track(code, request, on_result)
            storage = self._storage
        if storage is None or storage.closed:
            reply.set_exception(StorageUnavailableError("not connected"))
            return reply
        if resend and give_up is not None:
            # Still wanted once the send lock is held, or it ends unsent
            sent = storage.submit(code, request, wanted=lambda: not give_up())
        else:
            sent = storage.submit(code, request)
        seq = request.op.seq

        def done(f: Future) -> None:
            try:
                response = f.result()
            except WithdrawnError:
                if ops.resolved(seq):
                    on_result(None, None)  # as after BUSY: nothing issued
                return
            except Exception:
                return  # unresolved; resent after reconnecting
            if response.status == Status.BUSY:

                def resend():
                    if give_up is not None and give_up():
                        # BUSY issued nothing: the op ends unanswered
                        if ops.resolved(seq):
                            on_result(None, None)
                        return
                    self._send_op(
                        code,
                        ops.origin.refresh(request),
                        on_result,
                        ops,
                        True,
                        give_up=give_up,
                    )

                _deadlines().schedule(
                    time.monotonic() + BUSY_RESEND_S, lambda: self._post(resend)
                )
                return
            if not ops.resolved(seq):
                return  # another reply of this op was handled already
            try:
                on_result(response, storage)
            except Exception:
                logger.exception("handling the result of 0x%02X failed", code)

        def handled(f: Future) -> None:
            # A waiter on the reply wakes after on_result
            try:
                done(f)
            finally:
                if f.exception() is None:
                    reply.set_result(f.result())
                else:
                    reply.set_exception(f.exception())

        sent.add_done_callback(handled)
        return reply

    def _end_unresolved_writes(self, ops):
        if ops is None or self._stopped.is_set():
            return
        for code, request, on_result in ops.unresolved():
            if code == NodeMessageType.WRITE_DONE and ops.resolved(request.op.seq):
                on_result(None, None)

    def _resend_unresolved(self) -> None:
        with self._lock:
            ops = self._ops
        if ops is None:
            return
        for code, request, on_result in ops.unresolved():
            self._send_op(code, ops.origin.refresh(request), on_result, ops, True)
        with self._lock:
            returns, self._returns = self._returns, []
        if returns:
            self._return_credits(returns)

    # ----------------------------------------------------------------- credit

    @property
    def _local_credit(self):
        return (
            self.attach_info is not None
            and LOCAL_CREDIT_CAPABILITY in self.attach_info.capabilities
        )

    def _credit_room_changed(self):
        with self._lock:
            self._room_version += 1
            self._short_need = None
        self._refill_wake.set()

    def _initial_credit(self):
        with self._cv:
            conn = self._storage
            cursor = self.attach_info.initial_pool_cursor
            self._cv.wait_for(
                lambda: (
                    self._mapped_cursor >= cursor
                    or conn is not self._storage
                    or conn is None
                    or conn.closed
                    or self._closing.is_set()
                ),
                self.config.node_connect_timeout_s,
            )
        while (grant := self._refill_local()) is not None:
            try:
                if not grant.result(self.rpc_timeout_s * 5):
                    break
            except TimeoutError:
                break
        logger.info(
            "initial local credit: %d of %d bytes at hand",
            self.credits.unused_bytes,
            self._local_target,
        )

    def _refill_local(self) -> Future | None:
        """Request the missing inventory. Only a full wire batch needs a continuation."""
        with self._lock:
            conn, ops, info = self._storage, self._ops, self.attach_info
            if (
                not conn
                or conn.closed
                or not ops
                or not self._server
                or not self._server.session
                or self._credit_paused
                or self._closing.is_set()
            ):
                return None
            if self._credit_op:
                self._refill_again = True
                return None
            self._refill_again = False
            unused = self.credits.unused_bytes
            need = max(0, self._demand - self._demand_taken - unused)
            need = min(need, self._local_target or info.page_size)
            if self._short_need is not None and need <= self._short_need:
                return None
            version = self._room_version
            want = self._local_target - unused
            if not self._local_target and need:
                want = info.page_size  # request a share for this active writer
            if want <= 0 or (
                not need
                and unused
                and not self._batch_remaining
                and info.local_refill_low is not None
                and unused >= info.local_refill_low
            ):
                return None
            self._batch_remaining = False
            request = ops.origin.stamp(
                CreditRequest(
                    op=PLACEHOLDER_OP,
                    worker_session=self._server.session,
                    want_bytes=want,
                    store_demand=bool(need),
                    demand_bytes=need,
                )
            )
            self._credit_op = (ops, request.op.seq)
        applied = Future()

        def receive(response, storage):
            more = False
            with self._lock:
                if self._ops is ops and not self._stopped.is_set():
                    self._credit_op = None
                    self._short_reason = (
                        response.short_reason
                        if response.status == Status.OK
                        else "unavailable"
                    )
                    self._cv.notify_all()
                    if response.status == Status.OK:
                        mapped, unmapped = [], []
                        for page in response.credits:
                            (
                                mapped if self.pools.get(page.pool_id) else unmapped
                            ).append(page)
                        if unmapped:
                            self._post(lambda: self._return_credits(unmapped))
                            self._short_reason = "mapping"
                        self.credits.put(mapped, ops.node_epoch)
                        if response.short_reason and version == self._room_version:
                            self._short_need = max(
                                0, need - len(mapped) * info.page_size
                            )
                        more = (
                            len(mapped) == MAX_BATCH
                            and want > len(mapped) * info.page_size
                            and not response.short_reason
                        )
                        self._batch_remaining = more
                        self._trim_local()
                    if more or self._refill_again:
                        self._refill_wake.set()
            applied.set_result(more)

        self._send_op(NodeMessageType.CREDIT, request, receive, ops)
        return applied

    def _trim_local(self):
        """Return unused pages above the current target, including late grants."""
        if self._closing.is_set():
            return
        target = 0 if self._credit_paused else self._local_target
        excess = self.credits.unused_bytes - target
        if excess > 0:
            pages = self.credits.take_bytes(excess)
            if pages:
                self._post(lambda: self._return_credits(pages))

    def _refill_once(self) -> bool:
        """One CREDIT if below the low mark; whether credit came."""
        if not self._writes or self._staged_store:
            return False
        with self._lock:
            storage, ops, server, info = (
                self._storage,
                self._ops,
                self._server,
                self.attach_info,
            )
            unmapped_pools = self._unmapped_pools
        if (
            storage is None
            or storage.closed
            or ops is None
            or server is None
            or not server.session
            or info is None
            or info.budgets is None
        ):
            return False
        with self._lock:
            pending = self._credit_op
        if (
            pending is not None
            and pending[0] is ops
            and pending[1] in ops.origin.outstanding
        ):
            return False  # one CREDIT at a time; that one is resent until known
        budgets = info.budgets
        if self._rdma is not None:
            self.credits.discard(self._rdma.discard_retired_credit)
        unused = self.credits.unused_bytes
        with self._lock:
            if self._demand and time.monotonic() >= self._demand_until:
                self._demand = 0
            demand = max(0, self._demand - self._demand_taken)
            demand_seq = self._demand_seq
        if demand <= unused:
            self._demand_answered(demand_seq)
            demand = 0
        if not demand and unused >= budgets.credit_refill_low and unused > 0:
            return False
        if not demand and POOL_GROWTH_CAPABILITY in info.capabilities:
            return False
        want = (
            demand
            if POOL_GROWTH_CAPABILITY in info.capabilities
            else max(budgets.credit_refill_high, demand)
        ) - unused
        if want <= 0:
            return False
        request = ops.origin.stamp(
            CreditRequest(
                op=PLACEHOLDER_OP,
                worker_session=server.session,
                want_bytes=want,
                store_demand=demand > 0,
                unmapped_pools=unmapped_pools,
            )
        )
        epoch = ops.node_epoch
        got = []
        with self._lock:
            self._credit_op = (ops, request.op.seq)

        def on_result(response, grant_storage) -> None:
            if response.status != Status.OK:
                logger.warning("CREDIT: %s %s", response.status, response.error)
                return
            if not response.credits:
                return
            remote = getattr(response, "write_agent", None)
            remote_credits = []
            if remote is not None and self._rdma is not None:
                remote_credits = [
                    c
                    for c in response.credits
                    if any(p.pool_id == c.pool_id for p in remote.pools)
                ]
                if not self._rdma.bind_credits(
                    remote_credits, remote, info.node_id, epoch, grant_storage
                ):
                    self._count("credit_bad_domain")
                    # A lost connection fences its domain on the service.
                    if not self._stopped.is_set() and not grant_storage.closed:
                        grant_storage.submit(
                            NodeMessageType.CREDIT_RETURN,
                            CreditReturnRequest(credits=response.credits),
                        )
                    return
            mapped = [
                c
                for c in response.credits
                if self.pools.get(c.pool_id)
                or c in remote_credits
                or (
                    info.ssd
                    and c.kind == PoolKind.SSD
                    and c.pool_id == info.ssd.pool_id
                )
            ]
            if len(mapped) < len(response.credits):
                # A pool this worker could not map: given back at once
                self._return_credits([c for c in response.credits if c not in mapped])
                self._count("credit_unmapped")
            if not mapped:
                return
            if self.credits.put(mapped, epoch):
                got.extend(mapped)
            elif remote_credits:
                self._rdma.forget_credits(remote_credits, grant_storage)

        reply = self._send_op(NodeMessageType.CREDIT, request, on_result, ops)
        try:
            reply.result(self.rpc_timeout_s * 5)
        except Exception:
            return False
        if demand:
            if self.credits.unused_bytes >= demand:
                self._demand_answered(demand_seq)
            else:
                # Answered short: the stores stop waiting; the ask goes on
                # in the background while credit frees
                with self._lock:
                    if self._demand_seq == demand_seq:
                        self._demand_wait = 0.0
        return bool(got)

    def want_credit(self, pages: int, *, idle: bool = False) -> None:
        """Report this step's page demand. An idle local writer returns its stock."""
        if self._local_credit:
            with self._lock:
                if self._credit_paused and pages > 0:
                    self._short_need = None
                if pages > 0 or idle:
                    self._credit_paused = idle
                self._demand = max(0, pages) * self.attach_info.page_size
                self._demand_taken = 0
                if self._credit_paused:
                    self._trim_local()
            self._refill_wake.set()
            return
        if pages <= 0 or not self._writes or self.off is not None or self._staged_store:
            return
        info = self.attach_info
        if info is None or info.budgets is None:
            return
        nbytes = min(pages * info.page_size, info.budgets.credit_max_bytes)
        enough = self.credits.unused_bytes >= nbytes
        with self._lock:
            self._demand_seq += 1
            self._demand = 0 if enough else nbytes
            self._demand_wait = 0.0 if enough else self.config.credit_wait_s
            self._demand_until = time.monotonic() + DEMAND_TTL_S
            self._demand_taken = 0
        if not enough:
            self._refill_wake.set()

    def _demand_answered(self, seq: int) -> None:
        with self._lock:
            if self._demand_seq == seq:
                self._demand = 0

    def _demand_unmet(self) -> bool:
        """What the step still needs is not at hand, and its ask is current."""
        with self._lock:
            if self._demand and time.monotonic() >= self._demand_until:
                self._demand = 0
            need = self._demand - self._demand_taken
        return need > self.credits.unused_bytes

    def _wait_step_credit(self) -> tuple[Location, str] | None:
        """Credit while this step's ask is unmet, within the step's
        ``credit_wait_s``; None once met or out of time."""
        while not self._closing.is_set() and not self.credits.closed:
            with self._lock:
                if self._demand <= 0 or self._demand_wait <= 0:
                    return None
                budget = min(self._demand_wait, DEMAND_POLL_S)
            started = time.monotonic()
            taken = self.credits.take(budget)
            with self._lock:
                self._demand_wait -= time.monotonic() - started
            if taken is not None:
                return taken
        return None

    def _finish_staged(self, batch):
        """Release sources whose request is over; one still waiting gets False."""
        unanswered = []
        with self._lock:
            for _, handle, future in batch:
                self._finish_handle(handle, "dropped")
                if not handle.decided:
                    handle.decided = True
                    unanswered.append(future)
        for future in unanswered:
            future.set_result([False])

    def _report_skipped(self, items):
        for _, _, future in items:
            self._count("store_skipped_grant_timeout")
            future.set_result([False])

    def _waiting_staged(self, batch):
        """Sources still waiting; one past its deadline is skipped here, as
        its timer would."""
        late, live = [], []
        with self._lock:
            now = time.monotonic()
            for item in batch:
                if item[1].decided:
                    continue
                if item[1].grant_deadline <= now:
                    item[1].decided = True
                    late.append(item)
                else:
                    live.append(item)
        self._report_skipped(late)
        return live

    def _skip_staged(self, handle, future):
        """At its grant deadline a source stops waiting. Its request still owns
        the slot and any credit that comes later."""
        with self._lock:
            if handle.decided:
                return
            handle.decided = True
            self._cv.notify_all()
        self._count("store_skipped_grant_timeout")
        future.set_result([False])

    def _place_staged(self):
        with self._lock:
            if not self._staged:
                return
            batch = [self._staged.popleft()]
            epoch = batch[0][1].node_epoch
            while (
                self._staged
                and len(batch) < MAX_BATCH
                and self._staged[0][1].node_epoch == epoch
            ):
                batch.append(self._staged.popleft())
            storage, ops, server = self._storage, self._ops, self._server
            info = self.attach_info
            unmapped = self._unmapped_pools
        try:
            if (
                not self._stopped.is_set()
                and storage
                and not storage.closed
                and ops
                and ops.node_epoch == epoch
                and server
                and server.session
            ):
                self._grant_staged(batch, storage, ops, server.session, info, unmapped)
        finally:
            self._finish_staged(batch)
            with self._lock:
                if self._staged:
                    self._refill_wake.set()

    def _grant_staged(self, batch, storage, ops, session, info, unmapped):
        live = self._waiting_staged(batch)
        skipped = [item for item in batch if item not in live]
        batch[:] = live
        if skipped:
            self._finish_staged(skipped)
            if not batch and self.grant_progress:
                # Withdrawn by the negotiation that announced it
                for seq in {h.grant_seq for _, h, _ in skipped} - {0}:
                    self._withdraw_grant(storage, seq)
        if not batch:
            return
        for _, handle, _ in batch:
            handle.grant_seq = 0
        installed_domain, installed = self._rdma.installed
        request = ops.origin.stamp(
            CreditRequest(
                PLACEHOLDER_OP,
                session,
                len(batch) * info.page_size,
                unmapped,
                installed=installed,
                installed_domain=installed_domain,
            )
        )
        granted = Future()
        sources = [handle for _, handle, _ in batch]

        def stopped_waiting():
            with self._lock:
                return all(handle.decided for handle in sources)

        self._send_op(
            NodeMessageType.CREDIT,
            request,
            lambda response, conn: granted.set_result((response, conn)),
            ops,
            give_up=stopped_waiting,
        )
        # The request owns its sources and any credit until it is answered
        while not self._closing.is_set() and not storage.closed and ops is self._ops:
            try:
                response, conn = granted.result(REFILL_IDLE_S)
                break
            except FutureTimeout:
                continue
        else:
            return
        if (
            response is None
            or self._stopped.is_set()
            or storage is not self._storage
            or conn is not storage
        ):
            return
        credits = response.credits
        if response.status == Status.REJECTED and response.error == WRITE_DOMAIN_CLOSED:
            if self.grant_progress:
                self._refused_staged("domain", len(batch))
            else:
                self._retry_staged(batch, wait=True)
            return
        if response.status != Status.OK or (
            not credits and not response.space_limited and not response.waiting
        ):
            self._refused_staged(
                response.short_reason
                or (
                    "unknown"
                    if response.error == "RESERVE result unknown"
                    else "ineligible"
                ),
                len(batch),
            )
            return
        if not self._waiting_staged(batch):
            # Every source has its answer: nothing to install or write
            if credits:
                self._return_credits(credits, storage=storage)
            if response.waiting:
                self._withdraw_grant(storage, request.op.seq)
            return
        if not credits and response.write_agent and response.write_agent.incremental:
            args = ([], response.write_agent, info.node_id, ops.node_epoch, conn)
            if self.grant_progress:
                mapped = Future()

                def install():
                    try:
                        # Installed only while a source still waits for it
                        mapped.set_result(
                            bool(self._waiting_staged(batch))
                            and self._rdma.bind_credits(*args, wait=True)
                        )
                    except Exception as exc:
                        mapped.set_exception(exc)

                prepared = self._post(install) and mapped.result()
                if not self._waiting_staged(batch):
                    if response.waiting:
                        self._withdraw_grant(storage, request.op.seq)
                    return
            else:
                prepared = self._rdma.bind_credits(*args)
            if prepared is False or self.grant_progress and not prepared:
                self._refused_staged("mapping", len(batch))
                return
        if credits:
            agent = response.write_agent
            valid = (
                len(credits) <= len(batch)
                and len(set(credits)) == len(credits)
                and agent is not None
                and all(
                    c.pool_id not in unmapped
                    and c.length >= max(h.size for _, h, _ in batch)
                    for c in credits
                )
            )
            if not valid:
                self._count("credit_bad_domain")
                self._return_credits(
                    credits,
                    grant_seq=request.op.seq if response.waiting else 0,
                    storage=storage,
                )
                self._refused_staged("domain", len(batch))
                return
            # The one decision per source, against the clock: the timer may
            # run late. Only credit given to a source is bound.
            late, pairs = [], []
            with self._lock:
                now = time.monotonic()
                for item in batch:
                    handle = item[1]
                    if handle.decided:
                        continue
                    if handle.grant_deadline <= now:
                        handle.decided = True
                        late.append(item)
                    elif len(pairs) < len(credits):
                        handle.decided = True
                        pairs.append((credits[len(pairs)], item))
            self._report_skipped(late)
            unused = credits[len(pairs) :]
            if unused:
                # Credit of skipped sources goes back, never bound or written
                self._return_credits(unused, storage=storage)
            if pairs:
                given = [credit for credit, _ in pairs]
                bound = self._rdma.bind_credits(
                    given, agent, info.node_id, ops.node_epoch, conn
                )
                if not bound:
                    self._count("credit_bad_domain")
                    self._return_credits(
                        given,
                        grant_seq=request.op.seq if response.waiting else 0,
                        storage=storage,
                    )
                    if not self.grant_progress and self._rdma.domain_retired(
                        agent.domain
                    ):
                        # Asked again under a new domain: nothing was answered
                        with self._lock:
                            for _, (_, handle, _) in pairs:
                                handle.decided = False
                        self._retry_staged(batch, wait=True)
                        return
                    self._refused_staged("domain", len(pairs))
                    for _, (_, _, future) in pairs:
                        future.set_result([False])
                    return
                taken = {id(item) for _, item in pairs}
                batch[:] = [item for item in batch if id(item) not in taken]
                keys, handles, futures = zip(*(item for _, item in pairs), strict=True)
                for (credit, _), handle in zip(pairs, handles, strict=True):
                    handle.location = handle.remote.location = credit
                    handle.remote.agent = bound
                written = Future()

                def complete(f):
                    for future, result in zip(futures, f.result(), strict=True):
                        future.set_result([result])

                written.add_done_callback(complete)
                self._queue_store(keys, handles, written)
        elif batch:
            self._count("store_grant_space_limited")
        if not self.grant_progress:
            self._retry_staged(batch, wait=not credits)
            return
        if response.waiting:
            with self._cv:
                self._cv.wait_for(
                    lambda: (
                        self._grant_notice[0] == request.op.seq
                        or self._closing.is_set()
                        or self._end_grant_waits
                        or self.off
                        or storage is not self._storage
                        or storage.closed
                        or all(handle.decided for _, handle, _ in batch)
                    )
                )
                seq, error = self._grant_notice
                ended = (
                    self._closing.is_set()
                    or self._end_grant_waits
                    or self.off
                    or storage is not self._storage
                    or storage.closed
                    or all(handle.decided for _, handle, _ in batch)
                )
            if ended:
                self._withdraw_grant(storage, request.op.seq)
                return
            if seq != request.op.seq or error:
                self._refused_staged(error or "unavailable", len(batch))
                return
            for _, handle, _ in batch:
                handle.grant_seq = request.op.seq
        elif not batch:
            return
        elif not response.write_agent or (
            credits and response.short_reason not in (None, "mapping", "turn")
        ):
            self._refused_staged(response.short_reason or "space", len(batch))
            return
        self._retry_staged(batch, wait=False)

    def _withdraw_grant(self, storage, seq):
        if seq and not storage.closed and not self._stopped.is_set():
            storage.submit(
                NodeMessageType.CREDIT_RETURN, CreditReturnRequest([], grant_seq=seq)
            )

    def _refused_staged(self, reason, count):
        self._count("store_skipped_grant_refused", count)
        self._count(f"store_skipped_grant_{reason}", count)

    def _retry_staged(self, batch, *, wait):
        if batch and wait:
            remaining = min(h.grant_deadline for _, h, _ in batch) - time.monotonic()
            self._closing.wait(min(REFILL_EMPTY_S, max(0.0, remaining)))
        if batch and not self._closing.is_set():
            with self._lock:
                self._staged.extendleft(reversed(batch))
            batch.clear()

    def _refill_loop(self) -> None:
        while not self._closing.is_set():
            self._refill_wake.wait(
                None if self._local_credit or self.grant_progress else REFILL_IDLE_S
            )
            self._refill_wake.clear()
            if self._closing.is_set() or self.off is not None:
                break
            try:
                if self._local_credit:
                    self._refill_local()
                    continue
                if self._staged_store or self._staged:
                    self._place_staged()
                    continue
                # A CREDIT sent after a WRITE_DONE sees the credit it freed
                self._credit_freed.clear()
                got = self._refill_once()
                if (not got and self.credits.unused_bytes == 0) or self._demand_unmet():
                    # Ask again as soon as a WRITE_DONE frees credit (the
                    # node's commit-pending budget, or credit of its own)
                    self._credit_freed.wait(REFILL_EMPTY_S)
                    self._refill_wake.set()
            except Exception:
                logger.exception("credit refill failed")
        with self._lock:
            remaining = list(self._staged)
            self._staged.clear()
        self._finish_staged(remaining)

    def _return_credits(
        self, credits: list[Location], *, grant_seq=0, storage=None
    ) -> None:
        """``storage``: only that connection; once it closes, its loss
        cleanup settles these credits."""
        if self._stopped.is_set():
            return
        pinned = storage is not None
        if not pinned:
            with self._lock:
                storage = self._storage
        if storage is None or storage.closed:
            if not pinned:
                with self._lock:
                    self._returns.extend(credits)
            return
        for i in range(0, len(credits), MAX_BATCH):
            batch = credits[i : i + MAX_BATCH]
            reply = storage.submit(
                NodeMessageType.CREDIT_RETURN,
                CreditReturnRequest(credits=batch, grant_seq=grant_seq),
            )

            def done(f: Future, batch=batch) -> None:
                try:
                    f.result()
                except Exception:
                    if not pinned:
                        with self._lock:
                            self._returns.extend(batch)  # sent after reconnect
                else:
                    # Returned or refused, these pages are out of the worker cache.
                    if self._rdma is not None:
                        self._rdma.forget_credits(batch, storage)

            reply.add_done_callback(done)

    # ------------------------------------------------------------------ reads

    @property
    def read_hints_enabled(self):
        info = self.attach_info
        return bool(
            self.config.read_hints and info and HINT_CAPABILITY in info.capabilities
        )

    @property
    def batch_hints_enabled(self):
        """Whether this worker sends a ``read_batch_hint`` for each READ batch.

        Only with ``read_batch_hints`` on: the GPU StorageService then passes
        the hints on to a memory node whose region extension lists
        ``read_batch_hint``, and answers the others without queueing them.
        """
        info = self.attach_info
        return bool(
            self.role == SessionRole.WORKER
            and self.config.read_batch_hints
            and info
            and HINT_CAPABILITY in info.capabilities
        )

    def hint_read(self, request_id, keys, route_key=None):
        if self.read_hints_enabled and not self._stopped.is_set():
            self._hints.hint(request_id, keys)

    def end_read_hint(self, request_id):
        if (
            self.config.read_hints or self.config.read_batch_hints
        ) and not self._stopped.is_set():
            self._hints.end(request_id)

    def promote_read(self, request_id, route_key=None):
        if self.config.read_promotes and not self._stopped.is_set():
            self._hints.promote(request_id, ["node"])

    def _hint_locate(self, keys):
        server = self._server
        if server is None or self._stopped.is_set() or not self.storage_connected:
            return []
        ranges = []
        for i in range(0, len(keys), MAX_BATCH):
            outcomes = server.probe(
                [Key(self.identity.namespace, k) for k in keys[i : i + MAX_BATCH]],
                with_locations=True,
            )
            for outcome in outcomes or []:
                if outcome.result != ItemResult.HIT or outcome.location is None:
                    return [("node", ranges)] if ranges else []
                ranges.append(outcome.location)
            if outcomes is None:
                break
        return [("node", ranges)] if ranges else []

    def _hint_send(self, target, message):
        storage, info = self._storage, self.attach_info
        if (
            self._stopped.is_set()
            or storage is None
            or info is None
            or HINT_CAPABILITY not in info.capabilities
        ):
            return False
        reply = storage.submit(
            NodeMessageType.HINT,
            HintRequest(
                HintAction(message["action"]), message["request"], message["ranges"]
            ),
            deadline=time.monotonic() + self.rpc_timeout_s,
        ).result(timeout=self.rpc_timeout_s)
        return reply.status == Status.OK

    def prepare_read_thread(self) -> None:
        server = self._server
        if server is not None:
            server.prepare_read_thread()

    def retrieve_capacity(self, wanted=None, *, offthread=False):
        self._check_process()
        reader = self._ssd or self._rdma
        return reader.capacity(offthread=offthread) if reader is not None else None

    def batch_retrieve(self, keys, route_key=None, *, offthread=False):
        return self.start_retrieve(keys, route_key, offthread=offthread).result()

    def start_retrieve(self, keys, route_key=None, *, offthread=False):
        self._check_process()
        pending = PendingRetrieve(self)
        self._retrieve_local.misses = pending.misses
        ssd = self._ssd
        info = self.attach_info
        staged = self._rdma is not None and info and info.remote_stage
        deadline = None
        if staged:
            if not offthread:
                pending._chunks.append(_ChunkRead([None] * len(keys)))
                pending.misses["sync_unsupported"] += len(keys)
                return pending
            ssd = self._rdma
            load = ssd.stages.current_load
            deadline = (
                load.deadline if load else time.monotonic() + self.config.rdma_timeout_s
            )
        rdma = ssd or self._rdma
        server = self._server
        generation = None
        if (
            self.off is not None
            or self._stopped.is_set()
            or self._ssd_drained
            or (staged and (not info.ssd_frame_items or time.monotonic() >= deadline))
            or (server is not None and server.session_node_epoch != self.node_epoch)
            or (
                rdma is not None
                and (generation := rdma.capture(offthread=offthread)) is None
            )
        ):
            self._count(
                "retrieve_off" if self.off is not None else "retrieve_unavailable",
                len(keys),
            )
            pending._chunks.append(_ChunkRead([None] * len(keys)))
            pending.misses["unavailable"] += len(keys)
            return pending
        self._ensure()
        ssd_flights = []
        try:
            if self.read_hints_enabled and self.role == SessionRole.WORKER:
                pending.hint_id = f"maru-load-{uuid.uuid4().hex}"
                self.hint_read(pending.hint_id, keys)
            if self.batch_hints_enabled and not self._stopped.is_set():
                pending.batch_hint_id = f"maru-batch-{uuid.uuid4().hex}"
            for i in range(0, len(keys), MAX_BATCH):
                pending._chunks.append(
                    self._start_chunk(
                        keys[i : i + MAX_BATCH],
                        generation,
                        ssd,
                        offthread,
                        ssd_flights,
                        pending.batch_hint_id,
                        deadline,
                    )
                )
            if ssd_flights:
                ssd.post_reads(ssd_flights)
        except BaseException:
            try:
                pending.cancel()
            except Exception:
                logger.exception("Failed to clean up a partially started retrieve")
            raise
        return pending

    def _start_chunk(
        self,
        keys,
        generation,
        ssd,
        offthread,
        ssd_flights,
        batch_hint_id="",
        deadline=None,
    ):
        server = self._server
        if not keys or server is None or not self.storage_connected:
            self._count("retrieve_unavailable", len(keys))
            return _ChunkRead([None] * len(keys))
        if deadline is not None:
            if time.monotonic() >= deadline:
                self._note_miss("reader:timeout", len(keys))
                return _ChunkRead([None] * len(keys))
            answered = server.lookup_and_pin(keys, with_session=True, deadline=deadline)
        elif ssd:
            answered = server.lookup_and_pin(keys, with_session=True)
        else:
            answered = server.lookup_and_pin(keys)
        if answered is None:
            self._count("retrieve_unavailable", len(keys))
            self._note_miss("lookup:unavailable", len(keys))
            return _ChunkRead([None] * len(keys))
        answer, epoch, node_epoch, *tokens = answered
        session = tokens[0] if ssd else ""
        chunk = _ChunkRead([None] * len(keys), server, keys, answer, epoch, node_epoch)
        batch = []
        staged = []  # (position, outcome): SSD HITs, read by STAGE
        remote = []  # (position, outcome, generation): reserved together below
        local = []  # positions taken through this process's pool mappings
        taken = False
        # The captured lifetime precedes the LOOKUP.
        stale = node_epoch != self.node_epoch or epoch in self._ended_epochs

        def current():
            return (
                server.server_epoch == epoch
                and self.node_epoch == node_epoch
                and not self._closing.is_set()
                and self.off is None
            )

        try:
            on_ssd = [bool(ssd) and p.kind == PoolKind.SSD for p in answer.pools]
            mapped = [
                self._rdma is None or self.pools.get(pool.pool_id) is not None
                for pool in answer.pools
            ]
            for i, code in enumerate(answer.codes):
                if code == LOOKUP_HIT and on_ssd[answer.pool_indexes[i]]:
                    staged.append((i, answer.outcome(i)))
                elif code == LOOKUP_HIT and not mapped[answer.pool_indexes[i]]:
                    remote.append((i, answer.outcome(i), -1 if stale else generation))
                else:
                    local.append(i)
            reads = self._take_reads(server, keys, answer, local, epoch, node_epoch)
            for i, read in zip(local, reads, strict=True):
                chunk.out[i] = read
            taken = True
            for i, outcome in staged:
                requests = []
                try:
                    ssd.start(
                        outcome,
                        generation,
                        lambda pins: server.unpin(pins, epoch=epoch),
                        key=Key(self.identity.namespace, keys[i]),
                        batch=ssd_flights,
                        deadline=deadline,
                        session=session,
                        offthread=offthread,
                        current=lambda: (
                            server.server_epoch == epoch
                            and epoch not in self._ended_epochs
                            and epoch not in server.ended_epochs
                            and (epoch, node_epoch) not in server.ended_runs
                            and session not in server.suspect_sessions
                            and self.node_epoch == node_epoch
                            and not self._closing.is_set()
                            and self.off is None
                        ),
                        out=requests,
                    )
                finally:
                    # _drop_chunks finishes a created request, reserved or not.
                    if requests:
                        chunk.remote[i] = requests[0]
            if remote:
                requests = []
                try:
                    self._rdma.start_many(
                        [(outcome, gen, current, None) for _, outcome, gen in remote],
                        server.unpin,
                        batch=batch,
                        out=requests,
                    )
                finally:
                    # _drop_chunks finishes every created request, reserved or not.
                    if requests:
                        for (position, _, _), request in zip(
                            remote, requests, strict=True
                        ):
                            chunk.remote[position] = request
            if batch:
                if batch_hint_id:
                    self._hint_batch(batch_hint_id, batch)
                self._rdma.post_reads(batch)
        except BaseException:
            try:
                self._drop_chunks([chunk])
            finally:
                if not self._stopped.is_set():
                    # HITs without a request, and local items not taken.
                    unreserved = [
                        o.pin_id
                        for position, o, *_ in staged + remote
                        if position not in chunk.remote and o.pin_id
                    ]
                    # A pin held by a read stays with that read
                    untaken = [] if taken else [answer.pin_ids[i] for i in local]
                    server.unpin(
                        unreserved
                        + [p for p in untaken if p and not self.pins.holds(p)],
                        epoch=epoch,
                    )
            raise
        return chunk

    def _hint_batch(self, batch_hint_id, batch):
        """Queue a ``read_batch_hint`` with the ranges of the READs ``batch``
        posts, in post order (by peer, as ``post_reads`` posts them).

        The hint thread sends it while the READs are posted, so it may
        reach the extension after they end. A hint that cannot be queued is
        lost; the READs go on.
        """
        by_peer = {}
        for flight in batch:
            by_peer.setdefault(flight.peer.agent_name, []).append(flight.location)
        try:
            self._hints.hint_ranges(
                batch_hint_id,
                [("node", [loc for locs in by_peer.values() for loc in locs])],
                batch=True,
            )
        except Exception:
            logger.debug("READ batch hint not queued", exc_info=True)

    def _finish_retrieve(self, pending):
        self._retrieve_local.misses = misses = pending.misses
        chunks, pending._chunks = pending._chunks, []
        out = []
        try:
            for chunk in chunks:
                for index, request in chunk.remote.items():
                    chunk.out[index] = request.result()
                    if chunk.out[index] is None:
                        self._note_miss(f"reader:{request.reason or 'stopped'}")
                out.extend(chunk.out)
        except BaseException:
            try:
                self._drop_chunks(chunks)
            except Exception:
                logger.exception("Failed to clean up after collecting read results")
            raise
        unknown = sum(read is None for read in out) - sum(misses.values())
        if unknown > 0:
            misses["unknown"] += unknown
        return [None] * len(out) if self._stopped.is_set() else out

    def _drop_chunks(self, chunks):
        errors = []
        for chunk in chunks:
            for index, request in chunk.remote.items():
                if request.decided:
                    # A collected lease in chunk.out still needs to be released.
                    continue
                try:
                    request.cancel()
                except Exception as e:
                    errors.append(e)
                finally:
                    try:
                        # Finish and release every request even if one fails.
                        chunk.out[index] = request.owner.finish(request)
                    except Exception as e:
                        errors.append(e)
            try:
                self.release_retrieved(chunk.out)
            except Exception as e:
                errors.append(e)
        if errors:
            raise errors[0]

    def last_retrieve_misses(self):
        return dict(getattr(self._retrieve_local, "misses", {}))

    def _note_miss(self, what, n=1):
        misses = getattr(self._retrieve_local, "misses", None)
        if misses is not None:
            misses[what] += n

    def _take_reads(
        self,
        server: ServerConn,
        keys: list[str],
        answer: LookupAnswer,
        positions: list[int],
        server_epoch: str,
        node_epoch: str | None = None,
    ) -> list[PinnedRead | None]:
        """Take the directly mapped HITs of ``answer`` at ``positions``, one
        result each. Each lock is taken once for the batch. On an exception
        none of their pins is held or queued for UNPIN."""
        out: list[PinnedRead | None] = [None] * len(positions)
        counts: collections.Counter[str] = collections.Counter()
        unpins: list[str] = []
        hits = []  # (slot, position)
        for slot, i in enumerate(positions):
            pin_id = answer.pin_ids[i]
            if answer.codes[i] != LOOKUP_HIT:
                outcome = answer.outcome(i)
                counts.update(_miss_counters("retrieve", outcome))
                self._note_miss(_miss_label("lookup", outcome))
                if pin_id:
                    unpins.append(pin_id)
            elif not pin_id:
                logger.error("a HIT without a pin for %s", keys[i])
                self._note_miss("lookup:bad_hit")
            else:
                hits.append((slot, i))
        if hits:
            # Only through the mapping of the run the lookup was answered
            # under: a new run released that run's pins
            info = self.attach_info
            growth = info is not None and POOL_GROWTH_CAPABILITY in info.capabilities
            pools = [answer.pools[answer.pool_indexes[i]] for _, i in hits]
            views = self.pools.read_views(
                [
                    (
                        pool.pool_id,
                        pool.kind,
                        answer.offsets[i],
                        answer.lengths[i],
                        pool.registration if growth else None,
                    )
                    for pool, (_, i) in zip(pools, hits, strict=True)
                ],
                node_epoch,
            )
            pins = [
                (
                    answer.pin_ids[i],
                    None
                    if isinstance(view, LocationError)
                    else PinEntry(
                        answer.pin_ids[i],
                        keys[i],
                        StorageLocation(
                            pool.pool_id,
                            answer.allocation_ids[i],
                            answer.generations[i],
                            answer.offsets[i],
                            answer.lengths[i],
                            medium=pool.kind.value,
                        ),
                        server_epoch,
                    ),
                )
                for pool, (_, i), view in zip(pools, hits, views, strict=True)
            ]
            free = self.pins.hold_new(pins)
            held = [
                p for (p, entry), new in zip(pins, free, strict=True) if new and entry
            ]
            try:
                taken = []
                for (slot, i), view, (pin_id, entry), new in zip(
                    hits, views, pins, free, strict=True
                ):
                    if not new:
                        # Never unpin it: it belongs to a read already handed out
                        logger.error("MaruServer gave pin %s twice", pin_id)
                        self._note_miss("lookup:bad_hit")
                    elif entry is None:
                        unpins.append(pin_id)
                        if isinstance(view, StaleRunError):
                            logger.debug(
                                "a lookup of %s from another node run: %s",
                                keys[i],
                                view,
                            )
                            counts["retrieve_unavailable"] += 1
                            self._note_miss("unavailable")
                        elif not self.storage_connected:
                            # unmapped with the connection
                            counts["retrieve_unavailable"] += 1
                            self._note_miss("unavailable")
                        else:
                            # #59: never touch bytes outside a mapped pool
                            logger.error(
                                "MaruServer gave %s for %s: %s",
                                answer.location(i),
                                keys[i],
                                view,
                            )
                            counts["retrieve_bad_location"] += 1
                            self._note_miss("lookup:bad_location")
                    else:
                        read = PinnedRead(
                            view=view,
                            location=entry.location,
                            _release=None,
                            key=keys[i],
                            pin_id=pin_id,
                            server_epoch=server_epoch,
                            owner=self,
                        )
                        taken.append((slot, read))
                reads = [read for _, read in taken]
                with self._lock:
                    # Against a MaruServer restart, whose pins are gone, and
                    # against Maru turning off, whose WORKER_CLOSE may have
                    # released the pins already (both under this lock)
                    off = self.off is not None
                    ended = off or server_epoch in self._ended_epochs
                    if not ended:
                        self._reads.update(reads)
            except BaseException:
                self.pins.release(held, None)
                raise
            if ended:
                # never read, and never unpinned (an ended epoch or the
                # session's end releases the pins)
                self.pins.release(held, None)
                counts["retrieve_off" if off else "retrieve_unavailable"] += len(reads)
                self._note_miss("off" if off else "unavailable", len(reads))
            else:
                counts["retrieve_hit"] += len(reads)
                for slot, read in taken:
                    out[slot] = read
        if counts:
            self._count_all(counts)
        if unpins:
            server.unpin(unpins, epoch=server_epoch)
        return out

    def release_retrieved(self, infos: list) -> None:
        """Return reads after the caller finished every CPU read or GPU copy."""
        self._check_process()
        if self._stopped.is_set():
            return
        reads = []
        for info in infos:
            if isinstance(info, PinnedRead) and not info._released:
                info._released = True
                info.view = RELEASED_VIEW
                reads.append(info)
            elif info is not None and not isinstance(info, PinnedRead):
                info.release()
        self._release_reads(reads)

    def _release_reads(self, reads: list[PinnedRead]) -> None:
        if not reads or self._stopped.is_set():
            return
        with self._lock:
            server = self._server
        epoch = server.server_epoch if server is not None else None
        unpins = self.pins.release([r.pin_id for r in reads], epoch)
        if unpins and server is not None:
            server.unpin(unpins, epoch=epoch)
        with self._lock:
            for read in reads:
                self._reads.discard(read)
            self._cv.notify_all()
        self._unmap_unused_old_pools()
        if self.off is not None:
            self._end_session_when_off()

    def residency_scope(self) -> str | None:
        """While this stays the same, a key PROBE found stays in the Catalog
        unless deleted centrally: the PROBE session, on a node whose store
        keeps its keys. None for a store that evicts (memory nodes) or while
        the node or MaruServer session is down."""
        info, server = self.attach_info, self._server
        if (
            self.off is not None
            or info is None
            or server is None
            or WORKER_RDMA_CAPABILITY in info.capabilities
            or not self.storage_connected
        ):
            return None
        return server.residency_scope()

    def batch_exists(self, keys: list[str], route_key: str | None = None) -> list[bool]:
        """PROBE each key (a hint, no pin)."""
        self._check_process()
        if self.off is not None or self._stopped.is_set():
            return [False] * len(keys)
        self._ensure(data=False)
        out: list[bool] = []
        for i in range(0, len(keys), MAX_BATCH):
            batch = keys[i : i + MAX_BATCH]
            server = self._server
            outcomes = (
                None
                if server is None
                else server.probe([Key(self.identity.namespace, k) for k in batch])
            )
            if outcomes is None:
                self._count("probe_unavailable", len(batch))
                out.extend([False] * len(batch))
                continue
            # Plans are readable only when lease fetches were negotiated.
            for outcome in outcomes:
                if outcome.result == ItemResult.HIT:
                    self._count("probe_hit")
                    out.append(True)
                else:
                    self._count_miss("probe", outcome)
                    out.append(False)
        return out

    def _count_miss(self, prefix: str, outcome: ItemOutcome) -> None:
        for name in _miss_counters(prefix, outcome):
            self._count(name)

    def _ssd_refused(self):
        reader = self._ssd
        if reader:
            reader.invalidate_reads()
        if (
            self._rdma
            and self.attach_info
            and any(p.stage for p in self.attach_info.peers)
        ):
            self._rdma.invalidate_reads()

    def _server_epoch_changed(self, old: str, new: str) -> None:
        with self._lock:
            if old in self._ended_epochs:
                return
            self._ended_epochs.add(old)
            if self._ssd:
                self._ssd.invalidate_reads()
            if self._rdma is not None:
                self._rdma.advance()
        dead = self.pins.drop_epoch(old)
        if dead:
            logger.warning(
                "%d pins of server epoch %s are gone with it; their reads finish "
                "but are not unpinned",
                len(dead),
                old,
            )

    # ------------------------------------------------------- connection loss

    def _on_lost(self, conn: StorageConn) -> None:
        ssd = self._ssd
        if ssd and ssd.conn is conn:
            ssd.retire()
        if self._rdma is not None:
            self._rdma.connection_lost(conn)
        with self._lock:
            if conn is self._storage:
                self._storage = None
                self._refill_wake.set()
                self._cv.notify_all()
        self._lost.set()

    def _keep_attached(self) -> None:
        """Attach again whenever the StorageService connection is gone."""
        failing_since = None
        last_warning = 0.0
        while not self._closing.is_set():
            self._lost.wait(self.reconnect_s)
            self._lost.clear()
            with self._lock:
                storage = self._storage
                server, info = self._server, self.attach_info
            if self._closing.is_set():
                return
            if self.off is not None:
                if self._rdma is None or server is None:
                    return
                self._end_session_when_off()
                continue
            if storage is not None and not storage.closed:
                if self._rdma is not None:
                    target = self._peer_target
                    if target and target[0] is storage:
                        self._receive_peers(*target)
                    self._rdma.refresh_peers()
                if (
                    server is not None
                    and info is not None
                    and server.node_epoch != info.node_epoch
                ):
                    self._move_session(info)
                continue
            if storage is not None:
                self._on_lost(storage)
            self._unmap_on_loss()
            try:
                if self._remote_attach_epoch is not None:
                    probe = probe_node(
                        dataclasses.replace(self.config, node_connect_timeout_s=0)
                    )
                    if probe.node_epoch == self._remote_attach_epoch:
                        continue
                conn, response = self._install_connection(first=False)
            except Exception as e:
                if isinstance(e, AttachRefusedError) and e.permanent:
                    self._turn_off(e)
                    continue
                now = time.monotonic()
                failing_since = failing_since or now
                if now - last_warning >= ATTACH_WARN_S:
                    last_warning = now
                    logger.warning(
                        "cannot attach to the StorageService for %.0f s: %s",
                        now - failing_since,
                        e,
                    )
                continue
            failing_since = None
            logger.info("attached again to node epoch %s", response.node_epoch)

    def _turn_off(self, error: AttachRefusedError) -> None:
        """Disable new loads and stores after a permanent refusal."""
        with self._lock:
            if self.off is not None:
                return
            self.off = error
            self.refused = error
            self._cv.notify_all()
            self._ready.set()
        if self._rdma is not None:
            self._rdma.advance()
        self.credits.close()
        self._refill_wake.set()
        logger.error(
            "Maru session refused (%s); cache disabled until the process restarts",
            error,
        )
        server = self._server
        if server is not None:
            server.stop_reopening()
        self._end_session_when_off()

    def _end_session_when_off(self) -> None:
        """With Maru off, end the MaruServer session once nothing is read
        or written (only then may WORKER_CLOSE go)."""
        if self.off is None or (self._rdma is not None and self._rdma.has_owners()):
            return
        with self._lock:
            if (
                self._server is None
                or self._closing.is_set()
                or self._reads
                or self._stopped.is_set()
                or any(s.has_owners() for s in self._ssd_mappings)
                or any(h.state == "writing" for h in self._handles)
            ):
                return
            server, self._server = self._server, None
            self._keep_exit_watch = True

            def close_session() -> None:
                if server.close():
                    with self._lock:
                        self._keep_exit_watch = False

            self._start_thread(close_session, "maru-off-close")

    def _stale_node(self, node_epoch: str) -> None:
        """WORKER_OPEN was refused for ``node_epoch``. Reopen under the run the
        UDS is attached to if that is newer; never close a healthy UDS (a new
        run breaks it anyway)."""
        server = self._server
        with self._lock:
            info = self.attach_info if self._storage is not None else None
        if server is None or info is None or info.node_epoch == node_epoch:
            return  # MaruServer does not know this run yet: nothing to gain
        logger.warning(
            "worker session on node epoch %s; reopening on %s",
            node_epoch,
            info.node_epoch,
        )
        if self._rdma is not None:
            self._rdma.advance()
        self._move_session(info)

    def _move_session(self, info):
        # Opening on the new run releases the old session's orphan pins.
        if self.pools.has_old_cxl_reads(info.node_epoch) or (
            self._rdma is not None and self._rdma.reading_source()
        ):
            return
        server = self._server
        if server is not None:
            server.move_to(info.node_epoch, info.pid, info.pid_start)

    def _unmap_on_loss(self) -> None:
        """The node connection is gone: every pool is unmapped once unused (a
        view still held keeps its pool until released), so a new run of the
        node may take its memory; a same-run ATTACH maps them again."""
        removed = self.pools.remove_all()
        if removed:
            logger.info(
                "the StorageService connection is gone: unmapping %s once unused",
                removed,
            )

    def _unmap_unused_old_pools(self) -> None:
        """Unmap pools of ended runs once unused."""
        with self._lock:
            current = (self.node_epoch, self._attaching_epoch)
            old = [
                m
                for pool_id in self.pools.pool_ids()
                if (m := self.pools.get(pool_id)) is not None
                and m.node_epoch not in current
            ]
            busy = {
                h.location.pool_id for h in self._handles if h.location is not None
            } | {r.location.pool_id for r in self._reads}
        for m in old:
            pool_id = m.info.pool_id
            if pool_id not in busy and self.pools.remove(
                pool_id, expected=m, defer=True
            ):
                logger.info(
                    "retired mapping %s of an ended StorageService run", pool_id
                )

    # ----------------------------------------------------------------- notify

    def _on_notify(self, notify: Notify, conn: StorageConn, fds=None) -> None:
        """A notice of ``conn``; one that acts on pools or credits counts only
        while ``conn`` is the live connection (a late callback of an ended
        run's connection must not touch the new run's)."""
        if self._stopped.is_set():
            return
        if isinstance(notify, Peers):
            if self._rdma is not None:
                if notify.version is None:
                    self._rdma.notify_peers(notify.peers, conn)
                else:
                    with self._lock:
                        if conn is not self._storage or conn.closed:
                            return
                        if notify.version <= self._peer_cursor:
                            return
                        self._peer_target = conn, notify.version
                    self._lost.set()
            return
        if notify.kind == NotifyKind.GRANT_READY:
            with self._cv:
                if conn is self._storage and notify.grant_seq >= self._grant_notice[0]:
                    self._grant_notice = (notify.grant_seq, notify.error)
                    self._cv.notify_all()
        elif notify.kind == NotifyKind.CREDIT_ROOM:
            with self._lock:
                if conn is self._storage and not conn.closed and self._local_credit:
                    target = notify.bytes or 0
                    if not target and self._local_target:
                        self._credit_paused = True
                        self._demand = self._demand_taken = 0
                        self._short_reason = "node_cap"
                    self._local_target = target
                    self._trim_local()
                    self._credit_room_changed()
        elif notify.kind == NotifyKind.CREDIT_RETURN:
            with self._lock:
                if conn is not self._storage or conn.closed:
                    return
                if self._local_credit:
                    if self._closing.is_set():
                        return
                    self._credit_paused = True
                    self._demand = self._demand_taken = 0
                    self._refill_wake.set()
                credits = self.credits.take_bytes(notify.bytes or 0)
            if credits:
                self._return_credits(credits)
        elif notify.kind == NotifyKind.POOL_REMOVE:
            with self._lock:
                if conn is not self._storage or conn.closed:
                    return
                # What the notice is about, as it arrives: this run, this
                # connection, this mapping (an old run's is left to the
                # old-pool cleanup)
                epoch, storage = self.node_epoch, conn
                mapped = (
                    self.pools.get(notify.pool_id)
                    if notify.pool_id is not None
                    else None
                )
                if mapped is not None and mapped.node_epoch != epoch:
                    mapped = None
            threading.Thread(
                target=self._pool_remove,
                args=(notify, epoch, storage, mapped),
                name="maru-pool-remove",
                daemon=True,
            ).start()
        elif notify.kind == NotifyKind.POOL_ADD:
            with self._mapping_lock:
                self._map_pool(notify, conn, fds)

    def _receive_peers(self, conn, version):
        if (
            conn is not self._storage
            or conn.closed
            or conn.peers_withdrawn
            or version <= self._peer_cursor
        ):
            return
        if not self._peer_sync.acquire(False):
            return
        try:
            self._pull_peers(conn, version)
        except (TimeoutError, StorageUnavailableError):
            pass
        finally:
            self._peer_sync.release()

    def _pull_peers(self, conn, version):
        cursor = self._peer_cursor
        changes = []
        while cursor < version:
            if conn.peers_withdrawn:
                return
            reply = conn.request(
                NodeMessageType.PEERS_PAGE,
                PeerPageRequest(cursor, version),
                self.rpc_timeout_s,
            )
            if (
                reply.status != Status.OK
                or reply.cursor != cursor
                or reply.version != version
                or len(reply.peers) != 1
                or not 0 < len(reply.peers[0].pools) <= min(MAX_BATCH, version - cursor)
            ):
                self._on_lost(conn)
                conn.close()
                return
            changes.extend(reply.peers)
            cursor += len(reply.peers[0].pools)
        if conn is self._storage and not conn.closed and not conn.peers_withdrawn:
            self._rdma.notify_peers(changes, conn, append=True)
            with self._lock:
                if (
                    conn is self._storage
                    and not conn.closed
                    and not conn.peers_withdrawn
                ):
                    self._peer_cursor = cursor
                    if self._peer_target == (conn, version):
                        self._peer_target = None

    def _map_pool(self, notice, conn, fds):
        descriptor = notice.pool
        epoch = notice.node_epoch
        if (
            not descriptor
            or notice.registration <= 0
            or conn is not self._storage
            or conn.closed
            or epoch != self.node_epoch
        ):
            return
        info = descriptor.pool
        ok = False
        try:
            mapped = self.pools.get(info.pool_id)
            if mapped and mapped.node_epoch == epoch:
                ok = mapped.info == info and mapped.registration == notice.registration
            else:
                if descriptor.dax is not None and not fds:
                    mapped = self.pools.add_dax(descriptor, epoch)
                elif descriptor.memfd == 0 and fds:
                    mapped = self.pools.add(descriptor, fds.pop(), epoch)
                else:
                    raise LocationError("invalid pool descriptor")
                mapped.registration = notice.registration
                ok = True
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning("cannot map %s: %s", info.pool_id, exc)
        if conn is self._storage and not conn.closed and not self._stopped.is_set():
            ack = conn.submit(
                NodeMessageType.MAP_ACK,
                MapAckRequest(
                    self.identity.incarnation,
                    epoch,
                    info.pool_id,
                    notice.registration,
                    notice.cursor,
                    ok,
                ),
            )
            if self._local_credit:
                try:
                    accepted = ack.result(self.rpc_timeout_s).status == Status.OK
                except (TimeoutError, StorageUnavailableError):
                    accepted = False
                if not accepted:
                    conn.close()
                    self._on_lost(conn)
                    return
                with self._cv:
                    if conn is self._storage:
                        self._mapped_cursor = notice.cursor
                        self._cv.notify_all()
            self._credit_room_changed()
        elif ok and not self._stopped.is_set():
            self.pools.remove(info.pool_id, expected=mapped, defer=True)

    def _pool_remove(
        self,
        notify: Notify,
        epoch: str | None,
        storage: StorageConn | None,
        mapped: MappedPool | None,
    ) -> None:
        """``epoch``, ``storage`` and ``mapped``: the run, connection and
        mapping the notice arrived for."""
        pool_id, generation = notify.pool_id, notify.pool_generation
        if pool_id is None or generation is None:
            logger.warning("NOTIFY pool_remove without pool_id or generation; ignored")
            return
        if storage is None:
            return

        def cancelled():
            return (
                self._closing.is_set()
                or self._stopped.is_set()
                or self.node_epoch != epoch
                or self._storage is not storage
                or storage.closed
            )

        with self._lock:
            if cancelled():
                return
            # Its credit at hand goes back first: no new write starts in it.
            credits = self.credits.remove_pool(pool_id)
        if credits and not self._stopped.is_set():
            self._return_credits(credits)
        with self._cv:
            self._cv.wait_for(
                lambda: (
                    cancelled()
                    or (
                        not any(
                            h.location and h.location.pool_id == pool_id
                            for h in self._handles
                        )
                        and not any(r.location.pool_id == pool_id for r in self._reads)
                    )
                )
            )
            if cancelled():
                return
            credits = self.credits.remove_pool(pool_id)
            if mapped is not None:
                self.pools.remove(pool_id, expected=mapped, defer=True)
        if credits and not self._stopped.is_set():
            self._return_credits(credits)
        if (
            self.pools.wait_closed(pool_id, CLOSE_TIMEOUT_S, cancelled=cancelled)
            and not cancelled()
        ):
            storage.submit(
                NodeMessageType.UNMAP_ACK,
                UnmapAckRequest(pool_id=pool_id, pool_generation=generation),
            )
