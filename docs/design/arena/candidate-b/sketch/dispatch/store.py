"""Postgres access, split by WRITER. Each process constructs only its own writer class,
and each class connects with a DB role that can only UPDATE its own columns (schema.sql).
So "who may write task.phase?" is answered by the type you hold and by the database,
not by convention. Reads are shared.

Driver: asyncpg. All multi-row writes are single transactions.
"""
from __future__ import annotations

from datetime import datetime
from typing import AsyncIterator

from contract.runner_contract import RunnerEvent, RunnerReport
from dispatch.domain import (
    AttemptRef, AttemptRow, Outcome, RunId, SandboxPhase, TaskId, TaskPhase, TaskRow,
    TaskSpec, TenantId, TerminateReason,
)


class Reads:
    async def tenant(self, tenant: TenantId) -> "TenantRow": raise NotImplementedError
    async def task(self, task_id: TaskId) -> TaskRow: raise NotImplementedError
    async def attempts(self, task_id: TaskId) -> list[AttemptRow]: raise NotImplementedError
    async def report(self, ref: AttemptRef) -> RunnerReport | None: raise NotImplementedError
    async def run_tasks(self, run_id: RunId) -> list[TaskRow]: raise NotImplementedError
    async def events_after(self, task_id: TaskId, after: tuple[int, int] | None, limit: int) -> list[RunnerEvent]:
        """Cursor is (attempt_no, seq). Ordered by (attempt_no, seq)."""
        raise NotImplementedError
    async def nonterminal_task_ids(self) -> list[TaskId]: raise NotImplementedError


class TenantRow:  # plain record; fields per schema.sql tenant table
    id: TenantId; kueue_queue: str; sandbox_profile: str; max_tasks_per_run: int; max_timeout_s: int


class ApiWrites:
    async def create_run(
        self, tenant: TenantId, idempotency_key: str, request_sha256: bytes,
        specs: list[TaskSpec], labels: dict[str, str], callback_url: str | None,
    ) -> tuple[RunId, bool]:
        """Returns (run_id, created). One txn: INSERT run ... ON CONFLICT (tenant, key) DO NOTHING;
        if conflict: SELECT existing, compare request_sha256 -> raise IdempotencyMismatch on diff.
        Else INSERT tasks (ULIDs). NOTIFY task_changed per task. Concurrent duplicate POSTs
        serialize on the unique index; the loser sees the winner's row. No 409 window."""
        raise NotImplementedError

    async def request_cancel(self, task_ids: list[TaskId]) -> None:
        """UPDATE task SET cancel_requested_at = COALESCE(cancel_requested_at, now())
        WHERE id = ANY($1) AND terminal_at IS NULL; NOTIFY task_changed. Idempotent."""
        raise NotImplementedError

    async def create_retry(self, task_id: TaskId, idempotency_key: str) -> tuple[RunId, TaskId]:
        """Manual retry of a failed/timed_out/cancelled task = a NEW single-task run whose
        task copies the spec (same key, task.retry_of = old id). Terminal tasks and run
        membership never mutate, so derive_run_phase stays a pure fold. Idempotent via the key."""
        raise NotImplementedError


class ReconcilerWrites:
    async def insert_attempt(self, ref: AttemptRef, backend: str) -> None:
        """INSERT ... ON CONFLICT DO NOTHING (replay-safe)."""
        raise NotImplementedError

    async def record_phase(self, ref: AttemptRef, phase: SandboxPhase, at: datetime) -> None:
        """Also stamps admitted_at / started_at the first time those phases are seen."""
        raise NotImplementedError

    async def mark_terminating(self, ref: AttemptRef, reason: TerminateReason) -> None:
        """Written BEFORE backend.terminate(), so a crash in between still classifies correctly."""
        raise NotImplementedError

    async def finalize(self, ref: AttemptRef, outcome: Outcome) -> None:
        """UPDATE attempt SET outcome=$2, finished_at=now() WHERE ... AND outcome IS NULL. Set-once."""
        raise NotImplementedError

    async def set_task_phase(self, task_id: TaskId, phase: TaskPhase, reason: str) -> None:
        """No-op if task already terminal (terminal is immutable). NOTIFY task_status on change."""
        raise NotImplementedError


class IngestWrites:
    async def append_events(self, ref: AttemptRef, events: list[RunnerEvent]) -> None:
        """INSERT ... ON CONFLICT (task_id, attempt_no, seq) DO NOTHING; NOTIFY task_events."""
        raise NotImplementedError

    async def put_report(self, ref: AttemptRef, report: RunnerReport) -> None:
        """Upsert. Accepted only while the attempt has no outcome OR within 5 min after (late
        delivery after Job completion is normal: the report races the termination)."""
        raise NotImplementedError


async def listen(channel: str) -> AsyncIterator[str]:
    """LISTEN on a dedicated connection; yields payloads (task ids). Reconnects with backoff;
    after a reconnect yields the sentinel '*' meaning 'you may have missed some: resync'."""
    raise NotImplementedError
    yield ""  # pragma: no cover


class IdempotencyMismatch(Exception):
    """Same Idempotency-Key, different body. API maps to 422."""
