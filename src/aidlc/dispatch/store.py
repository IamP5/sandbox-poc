"""Postgres access, split by writer. Each process holds only its own class and connects as its own
role, and db/schema.sql's column grants make every other write fail.

  ApiStore         aidlc_api         runs, tasks, cancel_requested_at, events, reports (ingest)
  ReconcilerStore  aidlc_reconciler  attempts, task.phase / phase_reason / terminal_at
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import asyncpg

from aidlc.contracts import RunnerReport
from aidlc.dispatch.domain import (
    AttemptRef,
    AttemptRow,
    Outcome,
    SandboxPhase,
    TaskPhase,
    TaskRow,
    TaskSpec,
    TerminateReason,
)

log = logging.getLogger(__name__)
_CROCKFORD = "0123456789abcdefghjkmnpqrstvwxyz"


def new_ulid() -> str:
    """Lowercase ULID: 48-bit millisecond time then 80 random bits, Crockford base32."""
    value = (int(time.time() * 1000) << 80) | int.from_bytes(os.urandom(10))
    return "".join(_CROCKFORD[(value >> shift) & 31] for shift in range(125, -1, -5))


async def create_pool(dsn: str, **kwargs: Any) -> asyncpg.Pool:
    async def init(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")

    return await asyncpg.create_pool(dsn, init=init, **kwargs)


async def listen_forever(
    dsn: str, channels: Iterable[str], on_notify: Callable[[str, str], None], on_connect: Callable[[], None]
) -> None:
    """LISTEN on a dedicated connection, reconnecting forever. `on_connect` runs after every (re)connect,
    because notifications sent while disconnected are lost and the caller must resync."""
    while True:
        conn = None
        try:
            conn = await asyncpg.connect(dsn)
            lost = asyncio.Event()
            conn.add_termination_listener(lambda _conn, lost=lost: lost.set())
            for channel in channels:
                await conn.add_listener(channel, lambda _c, _pid, ch, payload: on_notify(ch, payload))
            on_connect()
            while not lost.is_set():
                try:
                    await asyncio.wait_for(lost.wait(), 15)
                except TimeoutError:
                    await conn.execute("SELECT 1")
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            log.warning("listen connection lost: %s", exc)
        finally:
            if conn is not None and not conn.is_closed():
                await conn.close()
        await asyncio.sleep(1)


class IdempotencyMismatch(Exception):
    """Same Idempotency-Key, different body."""


class ReportFrozen(Exception):
    """The attempt already has an outcome and the stored report differs."""


class UnknownTask(Exception):
    pass


@dataclass(frozen=True)
class Tenant:
    id: str
    kueue_queue: str
    max_timeout_s: int


@dataclass(frozen=True)
class TaskRecord:
    """Read-side join of task, its latest attempt and that attempt's report (without the patch)."""

    id: str
    run_id: str
    key: str
    phase: TaskPhase
    phase_reason: str
    cancel_requested_at: datetime | None
    created_at: datetime
    terminal_at: datetime | None
    attempt_no: int | None
    published_sha: str | None
    report: dict | None


@dataclass(frozen=True)
class RunRecord:
    id: str
    labels: dict[str, str]
    created_at: datetime
    tasks: list[TaskRecord]


@dataclass(frozen=True)
class EventRecord:
    id: int
    task_id: str
    attempt_no: int
    seq: int
    ts: datetime
    type: str
    data: dict


_TASK_RECORD_SQL = """
SELECT t.id, t.run_id, t.key, t.phase, t.phase_reason, t.cancel_requested_at, t.created_at, t.terminal_at,
       a.attempt_no, a.published_sha, r.report - 'patch' AS report
FROM task t
LEFT JOIN LATERAL (
  SELECT attempt_no, published_sha FROM attempt WHERE task_id = t.id ORDER BY attempt_no DESC LIMIT 1
) a ON true
LEFT JOIN attempt_report r ON r.task_id = t.id AND r.attempt_no = a.attempt_no
"""


def _task_record(row: asyncpg.Record) -> TaskRecord:
    return TaskRecord(**{**dict(row), "phase": TaskPhase(row["phase"])})


class ApiStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def ping(self) -> None:
        await self.pool.fetchval("SELECT 1")

    async def tenant_by_token_sha256(self, token_sha256: str) -> Tenant | None:
        row = await self.pool.fetchrow(
            "SELECT id, kueue_queue, max_timeout_s FROM tenant WHERE token_sha256 = $1", token_sha256
        )
        return Tenant(**dict(row)) if row else None

    async def existing_run(self, tenant_id: str, idempotency_key: str) -> tuple[str, str] | None:
        row = await self.pool.fetchrow(
            "SELECT id, request_sha256 FROM run WHERE tenant_id = $1 AND idempotency_key = $2",
            tenant_id,
            idempotency_key,
        )
        return (row["id"], row["request_sha256"]) if row else None

    async def create_run(
        self, tenant_id: str, idempotency_key: str, request_sha256: str, labels: dict[str, str], specs: list[TaskSpec]
    ) -> tuple[str, bool]:
        """(run_id, created). Concurrent duplicates serialize on the unique index; the loser reads the winner."""
        async with self.pool.acquire() as conn, conn.transaction():
            run_id = await conn.fetchval(
                """INSERT INTO run (id, tenant_id, idempotency_key, request_sha256, labels) VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING id""",
                new_ulid(),
                tenant_id,
                idempotency_key,
                request_sha256,
                labels,
            )
            if run_id is None:
                existing_id, existing_sha = await conn.fetchrow(
                    "SELECT id, request_sha256 FROM run WHERE tenant_id = $1 AND idempotency_key = $2",
                    tenant_id,
                    idempotency_key,
                )
                if existing_sha != request_sha256:
                    raise IdempotencyMismatch(existing_id)
                return existing_id, False
            task_ids = [new_ulid() for _ in specs]
            await conn.executemany(
                "INSERT INTO task (id, run_id, tenant_id, key, spec) VALUES ($1, $2, $3, $4, $5)",
                [(tid, run_id, tenant_id, s.key, s.model_dump(mode="json")) for tid, s in zip(task_ids, specs)],
            )
            await conn.execute("SELECT pg_notify('task_changed', id) FROM unnest($1::text[]) AS id", task_ids)
            return run_id, True

    async def run(self, tenant_id: str, run_id: str) -> RunRecord | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id, labels, created_at FROM run WHERE id = $1 AND tenant_id = $2", run_id, tenant_id
            )
            if row is None:
                return None
            rows = await conn.fetch(_TASK_RECORD_SQL + "WHERE t.run_id = $1 ORDER BY t.key", run_id)
        return RunRecord(id=row["id"], labels=row["labels"], created_at=row["created_at"], tasks=[_task_record(r) for r in rows])

    async def task(self, tenant_id: str, task_id: str) -> TaskRecord | None:
        row = await self.pool.fetchrow(_TASK_RECORD_SQL + "WHERE t.id = $1 AND t.tenant_id = $2", task_id, tenant_id)
        return _task_record(row) if row else None

    async def request_cancel(self, tenant_id: str, *, task_id: str | None = None, run_id: str | None = None) -> int:
        """Set cancel_requested_at once on every non-terminal matching task. Returns how many changed."""
        rows = await self.pool.fetch(
            """WITH c AS (
                 UPDATE task SET cancel_requested_at = now()
                 WHERE tenant_id = $1 AND (id = $2 OR run_id = $3)
                   AND cancel_requested_at IS NULL AND terminal_at IS NULL
                 RETURNING id)
               SELECT pg_notify('task_changed', id) FROM c""",
            tenant_id,
            task_id,
            run_id,
        )
        return len(rows)

    async def patch(self, tenant_id: str, task_id: str) -> str | None:
        return await self.pool.fetchval(
            """SELECT r.report->>'patch' FROM task t
               JOIN attempt_report r ON r.task_id = t.id
               WHERE t.id = $1 AND t.tenant_id = $2
                 AND r.attempt_no = (SELECT max(attempt_no) FROM attempt WHERE task_id = t.id)""",
            task_id,
            tenant_id,
        )

    async def events_after(self, run_id: str, after_id: int, limit: int = 500) -> list[EventRecord]:
        rows = await self.pool.fetch(
            """SELECT e.id, e.task_id, e.attempt_no, e.seq, e.ts, e.type, e.data
               FROM event e JOIN task t ON t.id = e.task_id
               WHERE t.run_id = $1 AND e.id > $2 ORDER BY e.id LIMIT $3""",
            run_id,
            after_id,
            limit,
        )
        return [EventRecord(**dict(r)) for r in rows]

    async def append_events(self, task_id: str, attempt_no: int, events: list[tuple[int, datetime, str, dict]]) -> int:
        """Insert (seq, ts, type, data) rows; duplicates by seq are ignored. Returns how many were new."""
        async with self.pool.acquire() as conn, conn.transaction():
            run_id = await conn.fetchval("SELECT run_id FROM task WHERE id = $1", task_id)
            if run_id is None:
                raise UnknownTask(task_id)
            # SSE resumes by event.id, so ids must become visible in order within a run. Holding a
            # per-run lock from nextval() to commit guarantees no smaller id commits later.
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", run_id)
            inserted = await conn.fetch(
                """INSERT INTO event (task_id, attempt_no, seq, ts, type, data)
                   SELECT $1, $2, e.seq, e.ts, e.type, e.data
                   FROM unnest($3::int[], $4::timestamptz[], $5::text[], $6::jsonb[]) AS e(seq, ts, type, data)
                   ORDER BY e.seq
                   ON CONFLICT (task_id, attempt_no, seq) DO NOTHING RETURNING id""",
                task_id,
                attempt_no,
                [e[0] for e in events],
                [e[1] for e in events],
                [e[2] for e in events],
                [e[3] for e in events],
            )
            if inserted:
                await conn.execute("SELECT pg_notify('task_events', $1)", task_id)
            return len(inserted)

    async def put_report(self, task_id: str, attempt_no: int, report: RunnerReport) -> None:
        body = report.model_dump(mode="json")
        async with self.pool.acquire() as conn, conn.transaction():
            if await conn.fetchval("SELECT 1 FROM task WHERE id = $1", task_id) is None:
                raise UnknownTask(task_id)
            written = await conn.fetchval(
                """INSERT INTO attempt_report (task_id, attempt_no, report) VALUES ($1, $2, $3)
                   ON CONFLICT (task_id, attempt_no) DO UPDATE SET report = EXCLUDED.report, received_at = now()
                   WHERE NOT EXISTS (SELECT 1 FROM attempt a WHERE a.task_id = $1 AND a.attempt_no = $2
                                     AND a.outcome IS NOT NULL)
                   RETURNING 1""",
                task_id,
                attempt_no,
                body,
            )
            if written is None:
                same = await conn.fetchval(
                    "SELECT report = $3::jsonb FROM attempt_report WHERE task_id = $1 AND attempt_no = $2",
                    task_id,
                    attempt_no,
                    body,
                )
                if not same:
                    raise ReportFrozen(f"{task_id}/{attempt_no}")
                return
            await conn.execute("SELECT pg_notify('task_changed', $1)", task_id)


@dataclass(frozen=True)
class LoadedTask:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]
    report: RunnerReport | None  # for the latest attempt
    queue: str


def _attempt_row(row: asyncpg.Record) -> AttemptRow:
    return AttemptRow(
        ref=AttemptRef(row["task_id"], row["attempt_no"]),
        phase=SandboxPhase(row["phase"]) if row["phase"] else None,
        terminate_reason=TerminateReason(row["terminate_reason"]) if row["terminate_reason"] else None,
        outcome=Outcome.model_validate(row["outcome"]) if row["outcome"] else None,
        published_sha=row["published_sha"],
        created_at=row["created_at"],
    )


class ReconcilerStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def load(self, also_task_ids: Iterable[str] = ()) -> list[LoadedTask]:
        """Every non-terminal task, plus `also_task_ids` (tasks that still have sandboxes) even if terminal."""
        async with self.pool.acquire() as conn:
            tasks = await conn.fetch(
                """SELECT t.id, t.run_id, t.tenant_id, t.spec, t.cancel_requested_at, t.phase, t.phase_reason,
                          tn.kueue_queue
                   FROM task t JOIN tenant tn ON tn.id = t.tenant_id
                   WHERE t.terminal_at IS NULL OR t.id = ANY($1::text[])""",
                list(also_task_ids),
            )
            ids = [t["id"] for t in tasks]
            attempts: dict[str, list[AttemptRow]] = {}
            for row in await conn.fetch(
                "SELECT * FROM attempt WHERE task_id = ANY($1::text[]) ORDER BY task_id, attempt_no", ids
            ):
                attempts.setdefault(row["task_id"], []).append(_attempt_row(row))
            latest = [(tid, rows[-1].ref.attempt_no) for tid, rows in attempts.items()]
            reports = {
                r["task_id"]: RunnerReport.model_validate(r["report"])
                for r in await conn.fetch(
                    """SELECT r.task_id, r.report FROM attempt_report r
                       JOIN unnest($1::text[], $2::int[]) AS l(task_id, attempt_no) USING (task_id, attempt_no)""",
                    [t for t, _ in latest],
                    [n for _, n in latest],
                )
            }
        return [
            LoadedTask(
                task=TaskRow(
                    task_id=t["id"],
                    run_id=t["run_id"],
                    tenant=t["tenant_id"],
                    spec=TaskSpec.model_validate(t["spec"]),
                    cancel_requested_at=t["cancel_requested_at"],
                    phase=TaskPhase(t["phase"]),
                    phase_reason=t["phase_reason"],
                ),
                attempts=tuple(attempts.get(t["id"], ())),
                report=reports.get(t["id"]),
                queue=t["kueue_queue"],
            )
            for t in tasks
        ]

    async def insert_attempt(self, ref: AttemptRef) -> None:
        await self.pool.execute(
            "INSERT INTO attempt (task_id, attempt_no) VALUES ($1, $2) ON CONFLICT DO NOTHING", ref.task_id, ref.attempt_no
        )

    async def record_phase(self, ref: AttemptRef, phase: SandboxPhase) -> None:
        await self.pool.execute(
            "UPDATE attempt SET phase = $3 WHERE task_id = $1 AND attempt_no = $2", ref.task_id, ref.attempt_no, phase.value
        )

    async def set_terminate_reason(self, ref: AttemptRef, reason: TerminateReason) -> None:
        await self.pool.execute(
            """UPDATE attempt SET terminate_reason = $3
               WHERE task_id = $1 AND attempt_no = $2 AND terminate_reason IS NULL""",
            ref.task_id,
            ref.attempt_no,
            reason.value,
        )

    async def finalize(self, ref: AttemptRef, outcome: Outcome) -> None:
        await self.pool.execute(
            """UPDATE attempt SET outcome = $3, finished_at = now()
               WHERE task_id = $1 AND attempt_no = $2 AND outcome IS NULL""",
            ref.task_id,
            ref.attempt_no,
            outcome.model_dump(mode="json"),
        )

    async def set_published(self, ref: AttemptRef, sha: str) -> None:
        await self.pool.execute(
            "UPDATE attempt SET published_sha = $3 WHERE task_id = $1 AND attempt_no = $2 AND published_sha IS NULL",
            ref.task_id,
            ref.attempt_no,
            sha,
        )

    async def set_task_phase(self, task_id: str, phase: TaskPhase, reason: str) -> bool:
        """No-op on a terminal task. NOTIFY task_status when the row changed."""
        rows = await self.pool.fetch(
            """WITH u AS (
                 UPDATE task SET phase = $2, phase_reason = $3, terminal_at = CASE WHEN $4 THEN now() END
                 WHERE id = $1 AND terminal_at IS NULL AND (phase, phase_reason) IS DISTINCT FROM ($2, $3)
                 RETURNING id)
               SELECT pg_notify('task_status', id) FROM u""",
            task_id,
            phase.value,
            reason,
            phase.terminal,
        )
        return bool(rows)
