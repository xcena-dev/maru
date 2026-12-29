# SPDX-License-Identifier: Apache-2.0
"""Remote worker connections, staging admissions and write domains."""

from dataclasses import dataclass, field

from maru_common.node_protocol import DetachResponse
from maru_common.storage_types import SessionRole, Status, WriteDomain
from maru_handler.storage.cpu import _available_memory

from .worker_registry import AttachRefusal, WorkerRecord, WorkerRegistry


@dataclass(eq=False)
class RemoteWorker(WorkerRecord):
    issued: set[WriteDomain] = field(default_factory=set)
    preparing: WriteDomain | None = None
    staging_released: bool = False
    staging_bytes: int = 0

    @property
    def staging_key(self):
        i = self.ident
        return i.pid, i.pid_start, i.staging_id or i.incarnation


@dataclass
class StagingAdmission:
    size: int
    confirmed: bool = False
    owners: set[str] = field(default_factory=set)


class RemoteWorkers(WorkerRegistry):
    def __init__(
        self,
        *,
        staging_limit,
        on_terminal,
        on_withdraw,
        node_id,
        on_reader_exit=None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self._staging_limit = staging_limit
        self._host_budget = 0
        self._on_reader_exit = on_reader_exit
        self._on_terminal = on_terminal
        self._on_withdraw = on_withdraw
        self._node_id = node_id
        self._number = 0
        self.domains = {}
        self.admissions = {}

    def attach(self, conn, ident, size, *, resize=False):
        with self._lock:
            if ident.incarnation in self._probes or any(
                ident.incarnation in watch.incarnations
                for watch in self._processes.values()
            ):
                return AttachRefusal(
                    Status.BUSY, "remote incarnation already attached in this run"
                )
            rec = RemoteWorker(ident, conn)
            admission = self.admissions.get(rec.staging_key)
            if admission is not None:
                if size < admission.size or (not resize and size != admission.size):
                    return AttachRefusal(Status.REJECTED, "worker staging size changed")
                size = admission.size
            else:
                available = _available_memory(staging_headroom=True)
                if available is None:
                    return AttachRefusal(Status.BUSY, "host staging budget unknown")
                room = available - sum(
                    a.size for a in self.admissions.values() if not a.confirmed
                )
                if not self.admissions:
                    self._host_budget = available
                limit = self._host_budget
                if self._staging_limit is not None:
                    limit = min(limit, self._staging_limit)
                room = min(room, limit - sum(a.size for a in self.admissions.values()))
                if size > room:
                    if not resize or room < 2 * ident.page_size:
                        return AttachRefusal(
                            Status.BUSY, "worker staging budget exhausted"
                        )
                    size = room // ident.page_size * ident.page_size
            rec.staging_bytes = size
            if not self.watch_process(ident.pid, ident.pid_start, rec):
                return AttachRefusal(Status.BUSY, "the process has ended")
            self.admissions.setdefault(
                rec.staging_key, StagingAdmission(size)
            ).owners.add(rec.incarnation)
            return rec

    def confirm_staging(self, rec, size):
        with self._lock:
            admission = self.admissions.get(rec.staging_key)
            if (
                rec.detached
                or rec.exited
                or admission is None
                or not 2 * rec.ident.page_size <= size <= admission.size
                or size % rec.ident.page_size
                or size != admission.size
                and (admission.confirmed or len(admission.owners) != 1)
            ):
                return False
            admission.size = rec.staging_bytes = size
            admission.confirmed = True
            return True

    def begin_op(self, rec, op, digest):
        return self.while_attached(
            rec, lambda: self._ledger.begin(rec.incarnation, op, digest)
        )

    def reserve_domain(self, rec, *, preparing=False):
        with self._lock:
            if rec.detached or rec.exited:
                return None
            instance = rec.ident.instance
            domain = self.domains.get(instance)
            if domain is None:
                self._number += 1
                domain = WriteDomain(
                    self._node_id, self.node_epoch, instance, self._number
                )
                self.domains[instance] = domain
            if preparing:
                rec.preparing = domain
            return domain

    def grant(self, rec, domain):
        with self._lock:
            if (
                rec.detached
                or rec.exited
                or self.domains.get(domain.instance) != domain
            ):
                return False
            rec.issued.add(domain)
            return True

    def while_current(self, domain, fn):
        with self._lock:
            if self.domains.get(domain.instance) == domain:
                return fn()
            return None

    def withdraw(self, domain):
        with self._lock:
            if self.domains.get(domain.instance) != domain:
                return False
            del self.domains[domain.instance]
            self._on_withdraw(domain)
            return True

    def withdraw_unissued(self, domain):
        with self._lock:
            if any(
                domain in worker.issued or worker.preparing == domain
                for worker in self._workers.values()
            ):
                return False
            return self.withdraw(domain)

    def _terminal(self, rec):
        if rec.detached:
            return
        rec.detached = True
        domains = [domain for domain in rec.issued if self.withdraw(domain)]
        rec.issued.clear()
        prepared, rec.preparing = rec.preparing, None
        if prepared is not None and self.withdraw_unissued(prepared):
            domains.append(prepared)
        self._on_terminal(rec, domains)

    def _release_staging(self, rec):
        admission = self.admissions.get(rec.staging_key)
        if admission is not None:
            admission.owners.discard(rec.incarnation)
            if not admission.owners:
                del self.admissions[rec.staging_key]

    def detach(self, rec, conn, staging_released):
        if rec.role == SessionRole.PROBE:
            return super().detach(rec)
        with self._lock:
            if rec.conn is not conn or rec.detached or rec.exited:
                return DetachResponse(Status.REJECTED, error="worker has ended")
            if staging_released:
                rec.staging_released = True
                self._release_staging(rec)
            self._terminal(rec)
            rec.conn = None
            return DetachResponse(Status.OK)

    def after_detach_reply(self, rec):
        # Remote control cleanup checks the credit ledger before forgetting it.
        pass

    def forget_released(self, rec):
        with self._lock:
            if (
                rec.staging_released
                and self._workers.get(rec.incarnation) is rec
                and not self._ledger.running(rec.incarnation)
            ):
                self._workers.pop(rec.incarnation, None)
                self._ledger.drop(rec.incarnation)

    def connection_lost(self, rec, conn):
        if rec.role == SessionRole.PROBE:
            return super().connection_lost(rec, conn)
        with self._lock:
            if rec.conn is conn:
                self._terminal(rec)
                rec.conn = None

    def _worker_exited(self, incarnation, key=None):
        exited = super()._worker_exited(incarnation, key)
        if key is not None and self._on_reader_exit:
            self._on_reader_exit(incarnation)
        return exited

    def orphan_exited(self, incarnation):
        if self._on_reader_exit:
            self._on_reader_exit(incarnation)

    def _mark_exited(self, rec):
        super()._mark_exited(rec)
        self._release_staging(rec)
        self._terminal(rec)
