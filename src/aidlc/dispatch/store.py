"""Postgres access, split by writer. Each process holds only its own class and connects as its own
role, and db/schema.sql's column grants make every other write fail.

  ApiStore         aidlc_api         runs, tasks, turns, cancel/close/resume requests, tickets, tenant switches,
                                     consent, seat status (never a blob), deposit tickets, the revoke, a person's
                                     live commands and the driver lease; ingest: events and the rows they project,
                                     turn runs and reports, final reports, the runner link (heartbeat, signed_in,
                                     link_epoch)
  ReconcilerStore  aidlc_reconciler  attempts, turn.published_sha, task.phase / phase_reason / terminal_at
  AttachStore      aidlc_attach      ticket redemption, the shared PTY, the controller lease, the audit; reads the
                                     driver lease
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import secrets
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import asyncpg

from aidlc.broker.sealing import seat_context
from aidlc.contracts import (
    SUBSCRIPTIONS,
    AgentKind,
    AllowRule,
    Blocker,
    DirectiveSet,
    FinalReport,
    LiveCaps,
    LiveSettings,
    RunnerInput,
    TurnReport,
)
from aidlc.dispatch.domain import (
    DRIVER_LEASE_S,
    Actor,
    AttemptRef,
    AttemptRow,
    AttemptView,
    CloseReason,
    CommandContext,
    Denied,
    DriverLease,
    DropLease,
    Effect,
    EventRow,
    InsertAllowRule,
    InsertAnswer,
    InsertSteer,
    InsertTurn,
    MarkInterrupt,
    OpenRequest,
    Outcome,
    PermissionAnswerRow,
    PermissionRequestRow,
    ResolveRequest,
    RowEffect,
    SandboxPhase,
    SeatKey,
    SetLease,
    SetSettings,
    SettingsApplied,
    SteerDelivered,
    SteerRow,
    TaskPhase,
    TaskRow,
    TaskSpec,
    TerminateReason,
    TurnRow,
    TurnRunRow,
    blocker_of,
    directives_for,
    initial_settings,
    live_policy,
    needs_of,
    plan_command,
)
from aidlc.live_protocol import AnswerRequest, Command, Receipt
from aidlc.seats import SeatState, SeatStatus, TenantSubscription

log = logging.getLogger(__name__)
_CROCKFORD = "0123456789abcdefghjkmnpqrstvwxyz"
TICKET_TTL = timedelta(seconds=60)
DEPOSIT_TICKET_TTL = timedelta(minutes=5)
LEASE_TTL = timedelta(seconds=30)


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
    """The checkpoint is already final and the stored report differs."""


class UnknownTask(Exception):
    pass


class AttemptGone(Exception):
    """The attempt is not the task's live attempt any more (ingest answers 410)."""


class LinkSuperseded(Exception):
    """A newer runner link for the attempt took over (attempt.link_epoch moved on)."""


@dataclass(frozen=True)
class Tenant:
    id: str
    max_concurrent: int
    max_timeout_s: int
    allow_vendor_keys: bool
    terminal_control: bool


@dataclass(frozen=True)
class TurnRecord:
    turn_no: int
    actor: str
    instruction: str
    created_at: datetime
    state: str  # pending | running | <TurnStatus>
    published_sha: str | None
    summary: str
    verification_passed: bool | None


@dataclass(frozen=True)
class TaskRecord:
    """Read side: task, latest attempt, turns and the terminal controller."""

    id: str
    run_id: str
    key: str
    owner: str
    interactive: bool
    phase: TaskPhase
    phase_reason: str
    cancel_requested_at: datetime | None
    close_requested_at: datetime | None
    created_at: datetime
    terminal_at: datetime | None
    attempt_no: int | None
    attempt_live: bool  # bound, no outcome: a terminal can attach
    head_sha: str | None
    turns: list[TurnRecord]
    controller: str | None
    blocker: Blocker | None = None
    needs: Literal["answer"] | None = None  # the agent waits on a person
    live_caps: LiveCaps | None = None  # None = turn by turn, with no live agent


@dataclass(frozen=True)
class RunRecord:
    id: str
    labels: dict[str, str]
    created_at: datetime
    tasks: list[TaskRecord]


@dataclass(frozen=True)
class AuditRecord:
    """One credential_audit row: what happened to a seat, never a value."""

    id: int
    action: str
    task_id: str | None
    attempt_no: int | None
    actor: str | None
    generation: int | None
    detail: dict
    at: datetime


@dataclass(frozen=True)
class Revoked:
    shredded: bool  # a stored credential was destroyed (False: nothing was stored, or it was already revoked)
    cancelled: int  # the owner's live tasks of that agent, now hard-cancelled


@dataclass(frozen=True)
class EventRecord:
    id: int
    task_id: str
    attempt_no: int
    seq: int
    turn_no: int | None
    ts: datetime
    type: str
    data: dict


@dataclass(frozen=True)
class SessionRows:
    """What a live client's snapshot is built from, read in one repeatable-read transaction as of high_water."""

    task: TaskRecord
    settings: LiveSettings
    settings_rev: int
    settings_applied_rev: int  # the latest attempt's; -1 before it applied any
    live_attempt: int | None  # the latest attempt, while it has no outcome
    running_turn: int | None
    requests: tuple[PermissionRequestRow, ...]  # the live attempt's open ones, the latest finished attempt's expired ones
    answers: tuple[PermissionAnswerRow, ...]  # for those
    steers: tuple[SteerRow, ...]  # the undelivered ones
    runs: tuple[TurnRunRow, ...]
    driver: DriverLease | None
    high_water: int


def turn_state(runs: list[dict]) -> tuple[str, dict | None]:
    """A turn's read-side state from its runs (all attempts): the last run decides."""
    if not runs:
        return "pending", None
    last = max(runs, key=lambda r: r["attempt_no"])
    report = last["report"]
    if report is None:
        return "running", None
    if report["status"] == "infra":
        return "pending", report  # the next attempt runs it again
    return report["status"], report


_TASK_SQL = """
SELECT t.id, t.run_id, t.key, t.owner, (t.spec->>'interactive')::bool AS interactive, t.phase, t.phase_reason,
       t.cancel_requested_at, t.close_requested_at, t.created_at, t.terminal_at,
       a.attempt_no, (a.sandbox_id IS NOT NULL AND a.outcome IS NULL) AS attempt_live, a.outcome IS NULL AS attempt_live_any,
       a.final_published_sha, a.close_reason,
       l.actor AS controller, t.spec,
       coalesce((SELECT jsonb_agg(to_jsonb(p)) FROM permission_request p
                 WHERE p.task_id = t.id AND p.attempt_no = a.attempt_no AND p.resolved_at IS NULL), '[]') AS open_requests,
       coalesce((SELECT jsonb_agg(to_jsonb(w)) FROM permission_answer w JOIN permission_request p USING (task_id, request_id)
                 WHERE w.task_id = t.id AND p.attempt_no = a.attempt_no AND p.resolved_at IS NULL), '[]') AS open_answers,
       coalesce((SELECT jsonb_agg(jsonb_build_object(
                   'turn_no', u.turn_no, 'actor', u.actor, 'instruction', u.instruction, 'created_at', u.created_at,
                   'published_sha', u.published_sha,
                   'runs', coalesce((SELECT jsonb_agg(jsonb_build_object('attempt_no', r.attempt_no, 'started_at', r.started_at,
                                                                     'report', r.report - 'patch'))
                                     FROM turn_run r WHERE r.task_id = u.task_id AND r.turn_no = u.turn_no), '[]'))
                   ORDER BY u.turn_no)
                 FROM turn u WHERE u.task_id = t.id), '[]') AS turns
FROM task t
LEFT JOIN LATERAL (
  SELECT attempt_no, sandbox_id, outcome, final_published_sha, close_reason FROM attempt WHERE task_id = t.id
  ORDER BY attempt_no DESC LIMIT 1
) a ON true
LEFT JOIN terminal_lease l ON l.task_id = t.id AND l.lease_until > now()
"""


def _task_record(row: asyncpg.Record) -> TaskRecord:
    spec = _spec(row["spec"])
    turns = []
    runs = [TurnRunRow(turn_no=u["turn_no"], attempt_no=r["attempt_no"], started_at=datetime.fromisoformat(r["started_at"]),
                       report=TurnReport.model_validate(r["report"]) if r["report"] else None)
            for u in row["turns"] for r in u["runs"]]
    for u in row["turns"]:
        state, report = turn_state(u["runs"])
        turns.append(TurnRecord(
            turn_no=u["turn_no"], actor=u["actor"], instruction=u["instruction"],
            created_at=datetime.fromisoformat(u["created_at"]), state=state, published_sha=u["published_sha"],
            summary=(report or {}).get("summary", ""), verification_passed=(report or {}).get("verification_passed"),
        ))
    shas = [t.published_sha for t in turns if t.published_sha] + ([row["final_published_sha"]] if row["final_published_sha"] else [])
    return TaskRecord(
        id=row["id"], run_id=row["run_id"], key=row["key"], owner=row["owner"], interactive=bool(row["interactive"]),
        phase=TaskPhase(row["phase"]), phase_reason=row["phase_reason"],
        cancel_requested_at=row["cancel_requested_at"], close_requested_at=row["close_requested_at"],
        created_at=row["created_at"], terminal_at=row["terminal_at"], attempt_no=row["attempt_no"],
        attempt_live=bool(row["attempt_live"]), head_sha=shas[-1] if shas else None, turns=turns,
        controller=row["controller"],
        blocker=blocker_of(CloseReason(row["close_reason"]) if row["close_reason"] else None, runs),
        needs=needs_of([_request_row(r) for r in row["open_requests"]], [_answer_row(a) for a in row["open_answers"]],
                       row["attempt_no"] if row["attempt_live_any"] else None),
        live_caps=spec.agent.live_caps if live_policy(spec) is not None else None,
    )


def ticket_sha256(ticket: str) -> str:
    return hashlib.sha256(ticket.encode()).hexdigest()


def link_key_sha256(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


async def take_seat_lock(conn: asyncpg.Connection, seat: SeatKey) -> None:
    """The seat's transaction lock. Every credential write takes it first (the broker's calls and revoke), so they
    run one at a time even before the seat has a row."""
    await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", seat_context(seat).decode())


def _spec(raw: dict) -> TaskSpec:
    return TaskSpec.model_validate(raw)


def _tenant_sub(row: asyncpg.Record) -> TenantSubscription:
    return TenantSubscription(tenant=row["tenant_id"], agent=AgentKind(row["agent"]), enabled=row["enabled"],
                              allow_batch=row["allow_batch"], attested_by=row["attested_by"], attested_at=row["attested_at"])


def _attempt_row(row: asyncpg.Record) -> AttemptRow:
    return AttemptRow(
        ref=AttemptRef(row["task_id"], row["attempt_no"]),
        start_sha=row["start_sha"],
        sandbox_id=row["sandbox_id"],
        bound_at=row["bound_at"],
        phase=SandboxPhase(row["phase"]) if row["phase"] else None,
        runner_started_at=row["runner_started_at"],
        runner_exit_code=row["runner_exit_code"],
        runner_ready_at=row["runner_ready_at"],
        runner_seen_at=row["runner_seen_at"],
        close_reason=CloseReason(row["close_reason"]) if row["close_reason"] else None,
        closed_at=row["closed_at"],
        terminate_reason=TerminateReason(row["terminate_reason"]) if row["terminate_reason"] else None,
        outcome=Outcome.model_validate(row["outcome"]) if row["outcome"] else None,
        final_published_sha=row["final_published_sha"],
        created_at=row["created_at"],
        signed_in=row["signed_in"],
        signed_in_changed_at=row["signed_in_changed_at"],
    )


def _turn_row(row: asyncpg.Record) -> TurnRow:
    return TurnRow(turn_no=row["turn_no"], instruction=row["instruction"], actor=row["actor"], interrupt=row["interrupt"],
                   created_at=row["created_at"], published_sha=row["published_sha"],
                   interrupt_requested_at=row["interrupt_requested_at"])


def _run_row(row: asyncpg.Record) -> TurnRunRow:
    return TurnRunRow(turn_no=row["turn_no"], attempt_no=row["attempt_no"], started_at=row["started_at"],
                      report=TurnReport.model_validate(row["report"]) if row["report"] else None,
                      received_at=row["received_at"], tries=row["tries"])


def _request_row(row: asyncpg.Record) -> PermissionRequestRow:
    return PermissionRequestRow(
        attempt_no=row["attempt_no"], request_id=row["request_id"], kind=row["kind"], turn_no=row["turn_no"],
        title=row["title"], tool_call_id=row["tool_call_id"], tool_kind=row["tool_kind"], rule_prefix=row["rule_prefix"],
        options=row["options"], question_schema=row["question_schema"], opened_at=row["opened_at"],
        deadline=row["deadline"], resolved_at=row["resolved_at"], resolution=row["resolution"],
    )


def _answer_row(row: asyncpg.Record) -> PermissionAnswerRow:
    return PermissionAnswerRow(
        attempt_no=row["attempt_no"], request_id=row["request_id"], answer_id=row["answer_id"], decision=row["decision"],
        option_id=row["option_id"], values=row["answer_values"], reason=row["reason"], actor=row["actor"],
        created_at=row["created_at"],
    )


def _steer_row(row: asyncpg.Record) -> SteerRow:
    return SteerRow(steer_id=row["steer_id"], turn_no=row["turn_no"], text=row["text"], actor=row["actor"],
                    created_at=row["created_at"], delivered_at=row["delivered_at"], delivered_attempt=row["delivered_attempt"])


class ApiStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def ping(self) -> None:
        await self.pool.fetchval("SELECT 1")

    async def tenant_by_token_sha256(self, token_sha256: str) -> Tenant | None:
        row = await self.pool.fetchrow(
            """SELECT id, max_concurrent, max_timeout_s, allow_vendor_keys, terminal_control
               FROM tenant WHERE token_sha256 = $1""",
            token_sha256,
        )
        return Tenant(**dict(row)) if row else None

    async def existing_run(self, tenant_id: str, idempotency_key: str) -> tuple[str, str] | None:
        row = await self.pool.fetchrow(
            "SELECT id, request_sha256 FROM run WHERE tenant_id = $1 AND idempotency_key = $2", tenant_id, idempotency_key
        )
        return (row["id"], row["request_sha256"]) if row else None

    async def create_run(
        self, tenant_id: str, idempotency_key: str, request_sha256: str, labels: dict[str, str], specs: list[TaskSpec]
    ) -> tuple[str, bool]:
        """(run_id, created). Concurrent duplicates serialize on the unique index; the loser reads the winner.
        Each work task gets its turn 1 (the instruction, by its owner) in the same transaction; an enrollment none."""
        async with self.pool.acquire() as conn, conn.transaction():
            run_id = await conn.fetchval(
                """INSERT INTO run (id, tenant_id, idempotency_key, request_sha256, labels) VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING id""",
                new_ulid(), tenant_id, idempotency_key, request_sha256, labels,
            )
            if run_id is None:
                existing_id, existing_sha = await conn.fetchrow(
                    "SELECT id, request_sha256 FROM run WHERE tenant_id = $1 AND idempotency_key = $2", tenant_id, idempotency_key
                )
                if existing_sha != request_sha256:
                    raise IdempotencyMismatch(existing_id)
                return existing_id, False
            task_ids = [new_ulid() for _ in specs]
            await conn.executemany(
                "INSERT INTO task (id, run_id, tenant_id, key, spec, settings) VALUES ($1, $2, $3, $4, $5, $6)",
                [(tid, run_id, tenant_id, s.key, s.model_dump(mode="json"), initial_settings(s).model_dump(mode="json"))
                 for tid, s in zip(task_ids, specs)],
            )
            await conn.executemany(
                "INSERT INTO turn (task_id, turn_no, instruction, actor, idempotency_key) VALUES ($1, 1, $2, $3, 'turn-1')",
                [(tid, s.instruction, s.owner) for tid, s in zip(task_ids, specs) if s.instruction is not None],
            )
            await conn.execute("SELECT pg_notify('task_changed', id) FROM unnest($1::text[]) AS id", task_ids)
            return run_id, True

    async def run(self, tenant_id: str, run_id: str) -> RunRecord | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT id, labels, created_at FROM run WHERE id = $1 AND tenant_id = $2", run_id, tenant_id)
            if row is None:
                return None
            rows = await conn.fetch(_TASK_SQL + "WHERE t.run_id = $1 ORDER BY t.key", run_id)
        return RunRecord(id=row["id"], labels=row["labels"], created_at=row["created_at"], tasks=[_task_record(r) for r in rows])

    async def task(self, tenant_id: str, task_id: str) -> TaskRecord | None:
        row = await self.pool.fetchrow(_TASK_SQL + "WHERE t.id = $1 AND t.tenant_id = $2", task_id, tenant_id)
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
            tenant_id, task_id, run_id,
        )
        return len(rows)

    async def request_close(self, tenant_id: str, task_id: str) -> bool:
        rows = await self.pool.fetch(
            """WITH c AS (
                 UPDATE task SET close_requested_at = now()
                 WHERE tenant_id = $1 AND id = $2 AND close_requested_at IS NULL AND terminal_at IS NULL
                 RETURNING id)
               SELECT pg_notify('task_changed', id) FROM c""",
            tenant_id, task_id,
        )
        return bool(rows)

    async def submit(self, tenant_id: str, task_id: str, actor: Actor, client_id: str | None, command_id: str,
                     cmd: Command, now: datetime) -> Receipt:
        """The one path for a person's command, from the client socket, POST /commands and POST /turns.

        Under the task row lock, the same lock ReconcilerStore.request_close takes: a command id resent by the person
        who sent it returns its stored receipt and writes nothing, and anyone else's is refused id_taken. Otherwise load the CommandContext, run plan_command, apply its effects in
        order, and store the receipt, accepted or refused, as the audit. Raises UnknownTask."""
        async with self.pool.acquire() as conn, conn.transaction():
            task = await conn.fetchrow(
                """SELECT spec, phase, cancel_requested_at, close_requested_at, settings, settings_rev FROM task
                   WHERE id = $1 AND tenant_id = $2 FOR UPDATE""",
                task_id, tenant_id,
            )
            if task is None:
                raise UnknownTask(task_id)
            stored = await conn.fetchrow(
                "SELECT actor, receipt FROM live_command WHERE task_id = $1 AND command_id = $2", task_id, command_id
            )
            if stored is not None and stored["actor"] != actor.id:
                return Receipt(id=command_id, ok=False, error="id_taken", detail="another person's command has this id")
            if stored is not None:
                return Receipt.model_validate(stored["receipt"])
            ctx, lease = await _command_context(conn, task_id, task, cmd)
            planned = plan_command(ctx, actor, cmd, now)
            if isinstance(planned, Denied):
                receipt = Receipt(id=command_id, ok=False, error=planned.code, detail=planned.why)
            else:
                turn_no = None
                for effect in planned:
                    turn_no = await _apply(conn, task_id, command_id, actor.id, effect, lease) or turn_no
                receipt = Receipt(id=command_id, ok=True, turn_no=turn_no)
                await conn.execute("SELECT pg_notify('task_changed', $1), pg_notify('attempt_inbox', $1)", task_id)
            await conn.execute(
                """INSERT INTO live_command (task_id, command_id, actor, client_id, kind, receipt)
                   VALUES ($1, $2, $3, $4, $5, $6)""",
                task_id, command_id, actor.id, client_id, cmd.kind, receipt.model_dump(mode="json"),
            )
            return receipt

    async def driver(self, task_id: str) -> DriverLease | None:
        row = await self.pool.fetchrow("SELECT actor, lease_until FROM driver_lease WHERE task_id = $1", task_id)
        return DriverLease(row["actor"], row["lease_until"]) if row else None

    async def renew_driver(self, task_id: str, actor: str) -> None:
        """A live socket of the holder keeps the lease; it never takes a free one, only a command does."""
        await self.pool.execute(
            """UPDATE driver_lease SET lease_until = now() + $3::interval
               WHERE task_id = $1 AND actor = $2 AND lease_until > now()""",
            task_id, actor, timedelta(seconds=DRIVER_LEASE_S),
        )

    async def patch(self, tenant_id: str, task_id: str) -> str | None:
        """The newest checkpoint's cumulative patch: the latest final report, else the latest turn report."""
        return await self.pool.fetchval(
            """SELECT p FROM (
                 SELECT r.report->>'patch' AS p, r.received_at AS at FROM attempt_report r WHERE r.task_id = $1
                 UNION ALL
                 SELECT u.report->>'patch', u.received_at FROM turn_run u WHERE u.task_id = $1 AND u.report IS NOT NULL
               ) c WHERE EXISTS (SELECT 1 FROM task WHERE id = $1 AND tenant_id = $2)
               ORDER BY at DESC LIMIT 1""",
            task_id, tenant_id,
        )

    async def create_live_ticket(self, task_id: str, tenant_id: str, actor: str) -> str:
        """Single use, 60 s, stored hashed, like a terminal ticket. A browser sends it as its socket's first frame."""
        ticket = secrets.token_urlsafe(32)
        await self.pool.execute(
            """INSERT INTO live_ticket (ticket_sha256, task_id, tenant_id, actor, expires_at)
               VALUES ($1, $2, $3, $4, now() + $5::interval)""",
            ticket_sha256(ticket), task_id, tenant_id, actor, TICKET_TTL,
        )
        return ticket

    async def redeem_live_ticket(self, ticket: str, task_id: str) -> tuple[str, str] | None:
        """(tenant_id, actor). The first redemption wins; an expired, reused or other task's ticket gets None."""
        row = await self.pool.fetchrow(
            """UPDATE live_ticket SET used_at = now()
               WHERE ticket_sha256 = $1 AND task_id = $2 AND used_at IS NULL AND expires_at > now()
               RETURNING tenant_id, actor""",
            ticket_sha256(ticket), task_id,
        )
        return (row["tenant_id"], row["actor"]) if row else None

    async def session_rows(self, tenant_id: str, task_id: str) -> SessionRows | None:
        async with self.pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
            row = await conn.fetchrow(_TASK_SQL + "WHERE t.id = $1 AND t.tenant_id = $2", task_id, tenant_id)
            if row is None:
                return None
            high_water = await conn.fetchval("SELECT coalesce(max(id), 0) FROM event WHERE task_id = $1", task_id)
            task = await conn.fetchrow("SELECT settings, settings_rev FROM task WHERE id = $1", task_id)
            latest = await conn.fetchrow(
                """SELECT attempt_no, outcome IS NULL AS live, settings_applied_rev FROM attempt WHERE task_id = $1
                   ORDER BY attempt_no DESC LIMIT 1""",
                task_id,
            )
            live_attempt = latest["attempt_no"] if latest is not None and latest["live"] else None
            running = await conn.fetchval(
                "SELECT turn_no FROM turn_run WHERE task_id = $1 AND attempt_no = $2 AND report IS NULL", task_id, live_attempt
            )
            requests = await conn.fetch(
                """SELECT * FROM permission_request WHERE task_id = $1 AND resolved_at IS NULL
                     AND (attempt_no = $2 OR attempt_no = (SELECT max(attempt_no) FROM attempt
                                                            WHERE task_id = $1 AND outcome IS NOT NULL))
                   ORDER BY opened_at""",
                task_id, live_attempt,
            )
            answers = await conn.fetch(
                "SELECT * FROM permission_answer WHERE task_id = $1 AND request_id = ANY($2::text[])",
                task_id, [r["request_id"] for r in requests],
            )
            steers = await conn.fetch("SELECT * FROM steer WHERE task_id = $1 AND delivered_at IS NULL ORDER BY created_at", task_id)
            runs = await conn.fetch("SELECT * FROM turn_run WHERE task_id = $1 ORDER BY attempt_no, turn_no", task_id)
            lease = await conn.fetchrow("SELECT actor, lease_until FROM driver_lease WHERE task_id = $1", task_id)
        return SessionRows(
            task=_task_record(row), settings=LiveSettings.model_validate(task["settings"]), settings_rev=task["settings_rev"],
            settings_applied_rev=latest["settings_applied_rev"] if latest is not None else -1, live_attempt=live_attempt,
            running_turn=running, requests=tuple(_request_row(r) for r in requests),
            answers=tuple(_answer_row(a) for a in answers), steers=tuple(_steer_row(r) for r in steers),
            runs=tuple(_run_row(r) for r in runs),
            driver=DriverLease(lease["actor"], lease["lease_until"]) if lease else None, high_water=high_water,
        )

    async def count_events(self, task_id: str, after_id: int, upto_id: int) -> int:
        return await self.pool.fetchval(
            "SELECT count(*) FROM event WHERE task_id = $1 AND id > $2 AND id <= $3", task_id, after_id, upto_id
        )

    async def create_ticket(self, task_id: str, tenant_id: str, actor: str, mode: str, takeover: bool) -> str:
        ticket = secrets.token_urlsafe(32)
        await self.pool.execute(
            """INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, takeover, expires_at)
               VALUES ($1, $2, $3, $4, $5, $6, now() + $7::interval)""",
            ticket_sha256(ticket), task_id, tenant_id, actor, mode, takeover, TICKET_TTL,
        )
        return ticket

    async def task_spec(self, tenant_id: str, task_id: str) -> TaskSpec | None:
        raw = await self.pool.fetchval("SELECT spec FROM task WHERE id = $1 AND tenant_id = $2", task_id, tenant_id)
        return _spec(raw) if raw is not None else None

    async def request_resume(self, tenant_id: str, task_id: str) -> bool:
        """The owner's resume: the latest wins, and it re-runs a blocked turn reported before it. False when terminal."""
        rows = await self.pool.fetch(
            """WITH r AS (
                 UPDATE task SET resume_requested_at = now()
                 WHERE tenant_id = $1 AND id = $2 AND terminal_at IS NULL
                 RETURNING id)
               SELECT pg_notify('task_changed', id), pg_notify('attempt_inbox', id) FROM r""",
            tenant_id, task_id,
        )
        return bool(rows)

    # ------------------------------------------------------------------ subscriptions

    async def tenant_subscriptions(self, tenant_id: str) -> dict[AgentKind, TenantSubscription]:
        rows = await self.pool.fetch("SELECT * FROM tenant_subscription WHERE tenant_id = $1", tenant_id)
        return {AgentKind(r["agent"]): _tenant_sub(r) for r in rows}

    async def set_tenant_subscription(self, tenant_id: str, agent: AgentKind, enabled: bool, allow_batch: bool,
                                      attested_by: str | None) -> TenantSubscription:
        """Upsert the admin's switch. An attestation, once recorded, stays until a new one replaces it."""
        # The proposed row carries the kept attestation itself: the CHECK judges it before ON CONFLICT does.
        row = await self.pool.fetchrow(
            """WITH cur AS (SELECT attested_by, attested_at FROM tenant_subscription WHERE tenant_id = $1 AND agent = $2)
               INSERT INTO tenant_subscription (tenant_id, agent, enabled, allow_batch, attested_by, attested_at)
               VALUES ($1, $2, $3, $4, coalesce($5::text, (SELECT attested_by FROM cur)),
                       CASE WHEN $5::text IS NULL THEN (SELECT attested_at FROM cur) ELSE now() END)
               ON CONFLICT (tenant_id, agent) DO UPDATE SET enabled = EXCLUDED.enabled, allow_batch = EXCLUDED.allow_batch,
                 attested_by = EXCLUDED.attested_by, attested_at = EXCLUDED.attested_at
               RETURNING *""",
            tenant_id, agent.value, enabled, allow_batch, attested_by,
        )
        return _tenant_sub(row)

    async def seats(self, tenant_id: str, owner: str) -> dict[AgentKind, SeatStatus]:
        """The owner's seats that have a consent or a stored credential. Reads no blob: this role cannot."""
        async with self.pool.acquire() as conn:
            creds = {r["agent"]: r for r in await conn.fetch(
                """SELECT agent, state, generation, hint, connected_at, last_used_at FROM seat_credential
                   WHERE tenant_id = $1 AND owner = $2""", tenant_id, owner)}
            consents: dict[str, list[str]] = {}
            for r in await conn.fetch(
                "SELECT agent, disclosure_version FROM seat_consent WHERE tenant_id = $1 AND owner = $2 ORDER BY consented_at",
                tenant_id, owner,
            ):
                consents.setdefault(r["agent"], []).append(r["disclosure_version"])
        out: dict[AgentKind, SeatStatus] = {}
        for agent in creds.keys() | consents.keys():
            kind, cred, versions = AgentKind(agent), creds.get(agent), consents.get(agent, [])
            current = SUBSCRIPTIONS[kind].disclosure_version
            out[kind] = SeatStatus(
                key=SeatKey(tenant_id, owner, kind),
                state=SeatState(cred["state"]) if cred else SeatState.NOT_CONNECTED,
                generation=cred["generation"] if cred else 0,
                consent_version=current if current in versions else (versions[-1] if versions else None),
                hint=cred["hint"] if cred else None,
                connected_at=cred["connected_at"] if cred else None,
                last_used_at=cred["last_used_at"] if cred else None,
            )
        return out

    async def consent(self, seat: SeatKey, disclosure_version: str) -> None:
        await self.pool.execute(
            """INSERT INTO seat_consent (tenant_id, owner, agent, disclosure_version) VALUES ($1, $2, $3, $4)
               ON CONFLICT DO NOTHING""",
            seat.tenant, seat.owner, seat.agent.value, disclosure_version,
        )

    async def create_deposit_ticket(self, seat: SeatKey) -> str:
        """Single use, 5 minutes, stored hashed. The browser hands it to the broker with the pasted key."""
        ticket = secrets.token_urlsafe(32)
        await self.pool.execute(
            """INSERT INTO deposit_ticket (ticket_sha256, tenant_id, owner, agent, expires_at)
               VALUES ($1, $2, $3, $4, now() + $5::interval)""",
            ticket_sha256(ticket), seat.tenant, seat.owner, seat.agent.value, DEPOSIT_TICKET_TTL,
        )
        return ticket

    async def revoke_seat(self, seat: SeatKey, actor: str) -> Revoked:
        """One transaction under the broker's seat lock: shred the stored credential (state revoked, generation bumped
        so no earlier check-in can write it back), hard-cancel the owner's live tasks of that agent, and record who asked. A graceful close would
        let a final check-in race the shred. Running it again shreds nothing and cancels nothing new."""
        async with self.pool.acquire() as conn, conn.transaction():
            await take_seat_lock(conn, seat)
            generation = await conn.fetchval(
                """UPDATE seat_credential SET state = 'revoked', generation = generation + 1,
                     sealed = NULL, wrapped_dek = NULL, nonce = NULL, kek_id = NULL
                   WHERE tenant_id = $1 AND owner = $2 AND agent = $3 AND state <> 'revoked'
                   RETURNING generation""",
                seat.tenant, seat.owner, seat.agent.value,
            )
            cancelled = await conn.fetch(
                """WITH c AS (
                     UPDATE task SET cancel_requested_at = now()
                     WHERE tenant_id = $1 AND owner = $2 AND agent = $3 AND auth = 'subscription'
                       AND cancel_requested_at IS NULL AND terminal_at IS NULL
                     RETURNING id)
                   SELECT pg_notify('task_changed', id) FROM c""",
                seat.tenant, seat.owner, seat.agent.value,
            )
            result = Revoked(shredded=generation is not None, cancelled=len(cancelled))
            await conn.execute(
                """INSERT INTO credential_audit (tenant_id, owner, agent, action, actor, generation, detail)
                   VALUES ($1, $2, $3, 'revoked', $4, $5, $6)""",
                seat.tenant, seat.owner, seat.agent.value, actor, generation,
                {"shredded": result.shredded, "cancelled": result.cancelled},
            )
            return result

    async def seat_audit(self, seat: SeatKey, limit: int = 200) -> list[AuditRecord]:
        rows = await self.pool.fetch(
            """SELECT id, action, task_id, attempt_no, actor, generation, detail, at FROM credential_audit
               WHERE tenant_id = $1 AND owner = $2 AND agent = $3 ORDER BY id DESC LIMIT $4""",
            seat.tenant, seat.owner, seat.agent.value, limit,
        )
        return [AuditRecord(**dict(r)) for r in rows]

    async def events_after(self, run_id: str, after_id: int, task_id: str | None = None, limit: int = 500) -> list[EventRecord]:
        rows = await self.pool.fetch(
            """SELECT e.id, e.task_id, e.attempt_no, e.seq, e.turn_no, e.ts, e.type, e.data
               FROM event e JOIN task t ON t.id = e.task_id
               WHERE t.run_id = $1 AND e.id > $2 AND ($3::text IS NULL OR e.task_id = $3) ORDER BY e.id LIMIT $4""",
            run_id, after_id, task_id, limit,
        )
        return [EventRecord(**dict(r)) for r in rows]

    # ------------------------------------------------------------------ ingest

    async def check_live(self, task_id: str, attempt_no: int) -> None:
        """Raise AttemptGone unless (task, attempt) is the task's latest attempt without an outcome."""
        live = await self.pool.fetchval(
            """SELECT a.outcome IS NULL AND a.attempt_no = (SELECT max(attempt_no) FROM attempt WHERE task_id = $1)
               FROM attempt a WHERE a.task_id = $1 AND a.attempt_no = $2""",
            task_id, attempt_no,
        )
        if live is None:
            raise UnknownTask(task_id)
        if not live:
            raise AttemptGone(f"{task_id}/{attempt_no}")

    async def runner_input(self, task_id: str, attempt_no: int) -> RunnerInput:
        row = await self.pool.fetchrow(
            "SELECT t.spec, a.start_sha FROM task t JOIN attempt a ON a.task_id = t.id WHERE t.id = $1 AND a.attempt_no = $2",
            task_id, attempt_no,
        )
        if row is None:
            raise UnknownTask(task_id)
        spec = _spec(row["spec"])
        return RunnerInput(task_id=task_id, attempt_no=attempt_no, purpose=spec.purpose, repo=spec.repo,
                           start_sha=row["start_sha"], context=spec.context, verify_commands=spec.verify_commands,
                           agent=spec.agent, live=live_policy(spec))

    async def link_key_matches(self, task_id: str, attempt_no: int, presented: str) -> bool:
        """The runner's link key, checked against the hash the reconciler stored at StartRunner, in constant time.
        False for an attempt that has none."""
        stored = await self.pool.fetchval(
            "SELECT link_key_sha256 FROM attempt WHERE task_id = $1 AND attempt_no = $2", task_id, attempt_no
        )
        return stored is not None and hmac.compare_digest(link_key_sha256(presented), stored)

    async def open_link(self, task_id: str, attempt_no: int) -> int:
        """A runner link connected: it takes the attempt's next epoch. The NOTIFY wakes an older link of the same
        attempt on any replica, which sees the epoch move on and closes itself."""
        row = await self.pool.fetchrow(
            """WITH u AS (
                 UPDATE attempt SET link_epoch = link_epoch + 1 WHERE task_id = $1 AND attempt_no = $2
                 RETURNING link_epoch)
               SELECT link_epoch, pg_notify('attempt_inbox', $1) FROM u""",
            task_id, attempt_no,
        )
        if row is None:
            raise UnknownTask(task_id)
        return row["link_epoch"]

    async def record_link(self, task_id: str, attempt_no: int, ready: bool, signed_in: bool | None) -> None:
        """What the runner said in Hello or LinkState, and a heartbeat: runner_seen_at, runner_ready_at once,
        signed_in (None = it did not say) with the time it last flipped."""
        row = await self.pool.fetchrow(
            """UPDATE attempt SET runner_seen_at = now(),
                 runner_ready_at = CASE WHEN $3 AND runner_ready_at IS NULL THEN now() ELSE runner_ready_at END,
                 signed_in_changed_at = CASE WHEN $4::bool IS DISTINCT FROM signed_in AND $4::bool IS NOT NULL
                                             THEN now() ELSE signed_in_changed_at END,
                 signed_in = coalesce($4::bool, signed_in)
               WHERE task_id = $1 AND attempt_no = $2
               RETURNING runner_seen_at, runner_ready_at, signed_in_changed_at""",
            task_id, attempt_no, ready, signed_in,
        )
        if row is None:
            raise UnknownTask(task_id)
        if row["runner_seen_at"] in (row["runner_ready_at"], row["signed_in_changed_at"]):  # changed just now
            await self.pool.execute("SELECT pg_notify('task_changed', $1)", task_id)

    async def touch_link(self, task_id: str, attempt_no: int) -> None:
        """The heartbeat while a link stays up."""
        await self.pool.execute(
            "UPDATE attempt SET runner_seen_at = now() WHERE task_id = $1 AND attempt_no = $2", task_id, attempt_no
        )

    async def link_directives(self, task_id: str, attempt_no: int, epoch: int, current: int | None,
                              now: datetime) -> DirectiveSet:
        """The attempt's whole desired state for the link holding `epoch`, with its hand-out recorded. Raises
        AttemptGone when the attempt is no longer live and LinkSuperseded when a newer link took over. Handing a
        blocked turn out again resets its row by compare-and-set on the blocked report; losing that race means
        another link handed it out, so recompute against the winner's row."""
        async with self.pool.acquire() as conn:
            while True:
                async with conn.transaction():
                    arow = await conn.fetchrow(
                        """SELECT a.*, a.attempt_no = (SELECT max(attempt_no) FROM attempt WHERE task_id = $1) AS latest
                           FROM attempt a WHERE a.task_id = $1 AND a.attempt_no = $2""",
                        task_id, attempt_no,
                    )
                    if arow is None:
                        raise UnknownTask(task_id)
                    if arow["outcome"] is not None or not arow["latest"]:
                        raise AttemptGone(f"{task_id}/{attempt_no}")
                    if arow["link_epoch"] != epoch:
                        raise LinkSuperseded(f"{task_id}/{attempt_no}")
                    view = await _attempt_view(conn, task_id, _attempt_row(arow))
                    dset, handed = directives_for(view, current, now=now)
                    if handed is None:
                        return dset
                    if handed.retry:
                        blocked = next(r for r in view.runs if (r.attempt_no, r.turn_no) == (attempt_no, handed.turn_no))
                        reset = await conn.fetchval(
                            """UPDATE turn_run SET report = NULL, received_at = NULL, started_at = now(), tries = tries + 1
                               WHERE task_id = $1 AND turn_no = $2 AND attempt_no = $3
                                 AND report->>'status' = 'blocked' AND received_at = $4
                               RETURNING 1""",
                            task_id, handed.turn_no, attempt_no, blocked.received_at,
                        )
                        if reset is None:
                            continue
                    else:
                        await conn.execute(
                            "INSERT INTO turn_run (task_id, turn_no, attempt_no) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                            task_id, handed.turn_no, attempt_no,
                        )
                    await conn.execute("SELECT pg_notify('task_changed', $1)", task_id)
                    return dset

    async def publish_delta(self, task_id: str, attempt_no: int, frame: str) -> None:
        """A Delta never becomes a row: it rides one NOTIFY to every replica's client sockets."""
        await self.pool.execute("SELECT pg_notify('task_live', $1)", f"{task_id} {attempt_no} {frame}")

    async def put_turn_report(self, task_id: str, attempt_no: int, turn_no: int, report: TurnReport) -> None:
        body = report.model_dump(mode="json")
        async with self.pool.acquire() as conn, conn.transaction():
            # A blocked report stands until poll hands the turn out again and resets the row.
            written = await conn.fetchval(
                """UPDATE turn_run SET report = $4, received_at = now()
                   WHERE task_id = $1 AND attempt_no = $2 AND turn_no = $3
                     AND (report IS NULL OR (report->>'status' <> 'blocked'
                          AND NOT EXISTS (SELECT 1 FROM turn u WHERE u.task_id = $1 AND u.turn_no = $3
                                          AND u.published_sha IS NOT NULL)))
                   RETURNING 1""",
                task_id, attempt_no, turn_no, body,
            )
            if written is None:
                same = await conn.fetchval(
                    "SELECT report = $4::jsonb FROM turn_run WHERE task_id = $1 AND attempt_no = $2 AND turn_no = $3",
                    task_id, attempt_no, turn_no, body,
                )
                if same is None:
                    raise UnknownTask(f"{task_id}/{attempt_no}/turn {turn_no} was never handed out")
                if not same:
                    raise ReportFrozen(f"{task_id}/{attempt_no}/{turn_no}")
                return
            await conn.execute("SELECT pg_notify('task_changed', $1), pg_notify('attempt_inbox', $1)", task_id)

    async def put_final_report(self, task_id: str, attempt_no: int, report: FinalReport) -> None:
        body = report.model_dump(mode="json")
        async with self.pool.acquire() as conn, conn.transaction():
            written = await conn.fetchval(
                """INSERT INTO attempt_report (task_id, attempt_no, report) VALUES ($1, $2, $3)
                   ON CONFLICT (task_id, attempt_no) DO UPDATE SET report = EXCLUDED.report, received_at = now()
                   WHERE NOT EXISTS (SELECT 1 FROM attempt a WHERE a.task_id = $1 AND a.attempt_no = $2
                                     AND a.outcome IS NOT NULL)
                   RETURNING 1""",
                task_id, attempt_no, body,
            )
            if written is None:
                same = await conn.fetchval(
                    "SELECT report = $3::jsonb FROM attempt_report WHERE task_id = $1 AND attempt_no = $2",
                    task_id, attempt_no, body,
                )
                if not same:
                    raise ReportFrozen(f"{task_id}/{attempt_no}")
                return
            await conn.execute("SELECT pg_notify('task_changed', $1)", task_id)

    async def append_events(self, task_id: str, attempt_no: int, events: Sequence[EventRow]) -> int:
        """Insert the rows, duplicates by seq ignored, and apply the rows they project into (EventRow.effects) in
        the same transaction. Every effect is a conditional write, so a replayed batch changes nothing. Returns how
        many events were new."""
        async with self.pool.acquire() as conn, conn.transaction():
            run_id = await conn.fetchval("SELECT run_id FROM task WHERE id = $1", task_id)
            if run_id is None:
                raise UnknownTask(task_id)
            # SSE resumes by event.id, so ids must become visible in order within a run. Holding a
            # per-run lock from nextval() to commit guarantees no smaller id commits later.
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", run_id)
            inserted = await conn.fetch(
                """INSERT INTO event (task_id, attempt_no, seq, ts, type, turn_no, data)
                   SELECT $1, $2, e.seq, e.ts, e.type, e.turn_no, e.data
                   FROM unnest($3::int[], $4::timestamptz[], $5::text[], $6::int[], $7::jsonb[])
                        AS e(seq, ts, type, turn_no, data)
                   ORDER BY e.seq
                   ON CONFLICT (task_id, attempt_no, seq) DO NOTHING RETURNING id""",
                task_id, attempt_no,
                [e.seq for e in events], [e.ts for e in events], [e.type for e in events], [e.turn_no for e in events],
                [e.data for e in events],
            )
            projected = [await _project(conn, task_id, attempt_no, effect) for e in events for effect in e.effects]
            if inserted:
                await conn.execute("SELECT pg_notify('task_events', $1)", task_id)
            if any(projected):
                await conn.execute("SELECT pg_notify('attempt_inbox', $1), pg_notify('task_changed', $1)", task_id)
            return len(inserted)


async def _command_context(conn: asyncpg.Connection, task_id: str, task: asyncpg.Record,
                           cmd: Command) -> tuple[CommandContext, DriverLease | None]:
    latest = await conn.fetchrow(
        "SELECT attempt_no, outcome IS NULL AS live, close_reason FROM attempt WHERE task_id = $1 ORDER BY attempt_no DESC LIMIT 1",
        task_id,
    )
    live_attempt = latest["attempt_no"] if latest is not None and latest["live"] else None
    running = await conn.fetchval(
        "SELECT turn_no FROM turn_run WHERE task_id = $1 AND attempt_no = $2 AND report IS NULL", task_id, live_attempt
    )
    lease_row = await conn.fetchrow("SELECT actor, lease_until FROM driver_lease WHERE task_id = $1", task_id)
    lease = DriverLease(lease_row["actor"], lease_row["lease_until"]) if lease_row else None
    named = cmd.request_id if isinstance(cmd, AnswerRequest) else None
    requests = [_request_row(r) for r in await conn.fetch(
        "SELECT * FROM permission_request WHERE task_id = $1 AND (attempt_no = $2 OR request_id = $3)",
        task_id, live_attempt, named,
    )]
    answers = [_answer_row(r) for r in await conn.fetch(
        "SELECT * FROM permission_answer WHERE task_id = $1 AND request_id = ANY($2::text[])",
        task_id, [r.request_id for r in requests],
    )]
    ctx = CommandContext(
        spec=_spec(task["spec"]), phase=TaskPhase(task["phase"]), cancel_requested=task["cancel_requested_at"] is not None,
        close_requested=task["close_requested_at"] is not None,
        closing=latest is not None and latest["close_reason"] is not None,
        settings=LiveSettings.model_validate(task["settings"]), settings_rev=task["settings_rev"], lease=lease,
        live_attempt=live_attempt, running_turn=running, requests=tuple(requests), answers=tuple(answers),
    )
    return ctx, lease


async def _apply(conn: asyncpg.Connection, task_id: str, command_id: str, actor: str, effect: Effect,
                 lease: DriverLease | None) -> int | None:
    """One planned Effect as SQL. Returns the turn it concerns, for the receipt. The command id is the steer's and
    the answer's id, and, prefixed cmd:, the new turn's idempotency key, which cannot then meet turn 1's turn-1."""
    match effect:
        case SetLease(actor=holder, until=until):
            await conn.execute(
                """INSERT INTO driver_lease (task_id, actor, lease_until) VALUES ($1, $2, $3)
                   ON CONFLICT (task_id) DO UPDATE SET actor = $2, lease_until = $3""",
                task_id, holder, until,
            )
            if lease is None or lease.actor != holder or lease.until <= datetime.now(UTC):
                await conn.execute("SELECT pg_notify('driver_lease', $1)", task_id)
        case DropLease():
            if await conn.fetchval("DELETE FROM driver_lease WHERE task_id = $1 RETURNING 1", task_id):
                await conn.execute("SELECT pg_notify('driver_lease', $1)", task_id)
        case InsertTurn(text=text, interrupt=interrupt):
            return await conn.fetchval(
                """INSERT INTO turn (task_id, turn_no, instruction, actor, interrupt, idempotency_key)
                   SELECT $1, coalesce(max(turn_no), 0) + 1, $2, $3, $4, $5 FROM turn WHERE task_id = $1
                   RETURNING turn_no""",
                task_id, text, actor, interrupt, f"cmd:{command_id}",
            )
        case InsertSteer(turn_no=turn_no, text=text):
            await conn.execute(
                "INSERT INTO steer (task_id, steer_id, turn_no, text, actor) VALUES ($1, $2, $3, $4, $5)",
                task_id, command_id, turn_no, text, actor,
            )
            return turn_no
        case MarkInterrupt(turn_no=turn_no):
            await conn.execute(
                """UPDATE turn SET interrupt_requested_at = now()
                   WHERE task_id = $1 AND turn_no = $2 AND interrupt_requested_at IS NULL""",
                task_id, turn_no,
            )
            return turn_no
        case InsertAnswer():
            await conn.execute(
                """INSERT INTO permission_answer (task_id, request_id, attempt_no, answer_id, decision, option_id,
                     answer_values, reason, actor)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)""",
                task_id, effect.request_id, effect.attempt_no, command_id, effect.decision, effect.option_id,
                effect.values, effect.reason, actor,
            )
        case InsertAllowRule(rule=rule):
            await conn.execute(
                """INSERT INTO allow_rule (task_id, tool_kind, title_prefix, answer_id, actor) VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT DO NOTHING""",
                task_id, rule.tool_kind, rule.title_prefix, command_id, actor,
            )
        case SetSettings(settings=settings, rev=rev):
            if not await conn.fetchval(
                "UPDATE task SET settings = $2, settings_rev = $3 WHERE id = $1 AND settings_rev = $3 - 1 RETURNING 1",
                task_id, settings.model_dump(mode="json"), rev,
            ):
                raise RuntimeError(f"task {task_id}: settings rev {rev - 1} moved under the row lock")
    return None


async def _project(conn: asyncpg.Connection, task_id: str, attempt_no: int, effect: RowEffect) -> bool:
    """One RowEffect as the conditional write its docstring names. True when a row changed."""
    match effect:
        case OpenRequest(row=r):
            changed = await conn.fetchval(
                """INSERT INTO permission_request (task_id, request_id, attempt_no, turn_no, kind, title, tool_call_id,
                     tool_kind, rule_prefix, options, question_schema, opened_at, deadline)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                   ON CONFLICT DO NOTHING RETURNING 1""",
                task_id, r.request_id, r.attempt_no, r.turn_no, r.kind, r.title, r.tool_call_id, r.tool_kind,
                r.rule_prefix, [o.model_dump(mode="json") for o in r.options], r.question_schema, r.opened_at, r.deadline,
            )
        case ResolveRequest(request_id=request_id, resolved_at=at, resolution=resolution):
            changed = await conn.fetchval(
                """UPDATE permission_request SET resolved_at = $3, resolution = $4
                   WHERE task_id = $1 AND request_id = $2 AND resolved_at IS NULL RETURNING 1""",
                task_id, request_id, at, resolution.model_dump(mode="json"),
            )
        case SteerDelivered(steer_id=steer_id, attempt_no=n, at=at):
            changed = await conn.fetchval(
                """UPDATE steer SET delivered_at = $4, delivered_attempt = $3
                   WHERE task_id = $1 AND steer_id = $2 AND (delivered_attempt IS NULL OR delivered_attempt < $3)
                   RETURNING 1""",
                task_id, steer_id, n, at,
            )
        case SettingsApplied(rev=rev):
            changed = await conn.fetchval(
                """UPDATE attempt SET settings_applied_rev = $3
                   WHERE task_id = $1 AND attempt_no = $2 AND settings_applied_rev < $3 RETURNING 1""",
                task_id, attempt_no, rev,
            )
    return changed is not None


async def _attempt_view(conn: asyncpg.Connection, task_id: str, attempt: AttemptRow) -> AttemptView:
    """Everything directives_for reads, inside the caller's transaction. Requests and answers are this attempt's;
    allow rules and steers are the task's."""
    n = attempt.ref.attempt_no
    task = await conn.fetchrow("SELECT spec, resume_requested_at, settings, settings_rev FROM task WHERE id = $1", task_id)
    turns = await conn.fetch("SELECT * FROM turn WHERE task_id = $1 ORDER BY turn_no", task_id)
    runs = await conn.fetch("SELECT * FROM turn_run WHERE task_id = $1 ORDER BY attempt_no, turn_no", task_id)
    rules = await conn.fetch("SELECT tool_kind, title_prefix FROM allow_rule WHERE task_id = $1 ORDER BY created_at", task_id)
    steers = await conn.fetch("SELECT * FROM steer WHERE task_id = $1 ORDER BY created_at", task_id)
    requests = await conn.fetch("SELECT * FROM permission_request WHERE task_id = $1 AND attempt_no = $2", task_id, n)
    answers = await conn.fetch("SELECT * FROM permission_answer WHERE task_id = $1 AND attempt_no = $2", task_id, n)
    return AttemptView(
        spec=_spec(task["spec"]), attempt=attempt, turns=tuple(_turn_row(r) for r in turns),
        runs=tuple(_run_row(r) for r in runs), resume_requested_at=task["resume_requested_at"],
        settings=LiveSettings.model_validate(task["settings"]), settings_rev=task["settings_rev"],
        rules=tuple(AllowRule(tool_kind=r["tool_kind"], title_prefix=r["title_prefix"]) for r in rules),
        steers=tuple(_steer_row(r) for r in steers), requests=tuple(_request_row(r) for r in requests),
        answers=tuple(_answer_row(r) for r in answers),
    )


@dataclass(frozen=True)
class LoadedTask:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]
    turns: tuple[TurnRow, ...]
    turn_runs: tuple[TurnRunRow, ...]
    final_report: FinalReport | None  # for the latest attempt
    tenant_quota: int
    controller_until: datetime | None
    last_command_at: datetime | None = None  # the newest accepted live command
    requests: tuple[PermissionRequestRow, ...] = ()  # the latest attempt's


class ReconcilerStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def load(self, also_task_ids: Iterable[str] = ()) -> list[LoadedTask]:
        """Every non-terminal task, plus `also_task_ids` (tasks that still have sandboxes) even if terminal."""
        async with self.pool.acquire() as conn:
            tasks = await conn.fetch(
                """SELECT t.id, t.run_id, t.tenant_id, t.spec, t.cancel_requested_at, t.close_requested_at, t.phase,
                          t.phase_reason, t.created_at, t.resume_requested_at, tn.max_concurrent, l.lease_until,
                          (SELECT max(c.received_at) FROM live_command c
                           WHERE c.task_id = t.id AND (c.receipt->>'ok')::bool) AS last_command_at
                   FROM task t JOIN tenant tn ON tn.id = t.tenant_id
                   LEFT JOIN terminal_lease l ON l.task_id = t.id
                   WHERE t.terminal_at IS NULL OR t.id = ANY($1::text[])""",
                list(also_task_ids),
            )
            ids = [t["id"] for t in tasks]
            attempts: dict[str, list[AttemptRow]] = {}
            for row in await conn.fetch("SELECT * FROM attempt WHERE task_id = ANY($1::text[]) ORDER BY task_id, attempt_no", ids):
                attempts.setdefault(row["task_id"], []).append(_attempt_row(row))
            turns: dict[str, list[TurnRow]] = {}
            for row in await conn.fetch("SELECT * FROM turn WHERE task_id = ANY($1::text[]) ORDER BY task_id, turn_no", ids):
                turns.setdefault(row["task_id"], []).append(_turn_row(row))
            runs: dict[str, list[TurnRunRow]] = {}
            for row in await conn.fetch(
                "SELECT * FROM turn_run WHERE task_id = ANY($1::text[]) ORDER BY task_id, attempt_no, turn_no", ids
            ):
                runs.setdefault(row["task_id"], []).append(_run_row(row))
            latest = [(tid, rows[-1].ref.attempt_no) for tid, rows in attempts.items()]
            finals = {
                r["task_id"]: FinalReport.model_validate(r["report"])
                for r in await conn.fetch(
                    """SELECT r.task_id, r.report FROM attempt_report r
                       JOIN unnest($1::text[], $2::int[]) AS l(task_id, attempt_no) USING (task_id, attempt_no)""",
                    [t for t, _ in latest], [n for _, n in latest],
                )
            }
            requests: dict[str, list[PermissionRequestRow]] = {}
            for row in await conn.fetch(
                """SELECT p.* FROM permission_request p
                   JOIN unnest($1::text[], $2::int[]) AS l(task_id, attempt_no) USING (task_id, attempt_no)
                   ORDER BY p.task_id, p.opened_at""",
                [t for t, _ in latest], [n for _, n in latest],
            ):
                requests.setdefault(row["task_id"], []).append(_request_row(row))
        return [
            LoadedTask(
                task=TaskRow(
                    task_id=t["id"], run_id=t["run_id"], tenant=t["tenant_id"], spec=_spec(t["spec"]),
                    cancel_requested_at=t["cancel_requested_at"], close_requested_at=t["close_requested_at"],
                    phase=TaskPhase(t["phase"]), phase_reason=t["phase_reason"], created_at=t["created_at"],
                    resume_requested_at=t["resume_requested_at"],
                ),
                attempts=tuple(attempts.get(t["id"], ())),
                turns=tuple(turns.get(t["id"], ())),
                turn_runs=tuple(runs.get(t["id"], ())),
                final_report=finals.get(t["id"]),
                tenant_quota=t["max_concurrent"],
                controller_until=t["lease_until"],
                last_command_at=t["last_command_at"],
                requests=tuple(requests.get(t["id"], ())),
            )
            for t in tasks
        ]

    async def insert_attempt(self, ref: AttemptRef, start_sha: str | None) -> None:
        await self.pool.execute(
            "INSERT INTO attempt (task_id, attempt_no, start_sha) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            ref.task_id, ref.attempt_no, start_sha,
        )

    async def bind(self, ref: AttemptRef, sandbox_id: str) -> bool:
        """Set-once. False when another reconciler (or an earlier tick) bound a different sandbox."""
        bound = await self.pool.fetchval(
            """UPDATE attempt SET sandbox_id = $3, bound_at = now()
               WHERE task_id = $1 AND attempt_no = $2 AND sandbox_id IS NULL RETURNING 1""",
            ref.task_id, ref.attempt_no, sandbox_id,
        )
        return bound is not None

    async def bound_sandbox(self, ref: AttemptRef) -> str | None:
        return await self.pool.fetchval(
            "SELECT sandbox_id FROM attempt WHERE task_id = $1 AND attempt_no = $2", ref.task_id, ref.attempt_no
        )

    async def record_phase(self, ref: AttemptRef, phase: SandboxPhase) -> None:
        await self.pool.execute(
            "UPDATE attempt SET phase = $3 WHERE task_id = $1 AND attempt_no = $2", ref.task_id, ref.attempt_no, phase.value
        )

    async def set_link_key(self, ref: AttemptRef, key_sha256: str) -> None:
        await self.pool.execute(
            "UPDATE attempt SET link_key_sha256 = $3 WHERE task_id = $1 AND attempt_no = $2",
            ref.task_id, ref.attempt_no, key_sha256,
        )

    async def set_runner_started(self, ref: AttemptRef) -> None:
        await self.pool.execute(
            "UPDATE attempt SET runner_started_at = now() WHERE task_id = $1 AND attempt_no = $2 AND runner_started_at IS NULL",
            ref.task_id, ref.attempt_no,
        )

    async def set_runner_exit(self, ref: AttemptRef, code: int) -> None:
        await self.pool.execute(
            "UPDATE attempt SET runner_exit_code = $3 WHERE task_id = $1 AND attempt_no = $2 AND runner_exit_code IS NULL",
            ref.task_id, ref.attempt_no, code,
        )

    async def request_close(self, ref: AttemptRef, reason: CloseReason) -> bool:
        """Set close_reason once, under the task row lock that ApiStore.submit also takes.

        An idle close is refused if a turn arrived that has no done report: the snapshot `decide` saw
        was stale. Other reasons close regardless; the API stops accepting turns once they are set."""
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT 1 FROM task WHERE id = $1 FOR UPDATE", ref.task_id)
            if reason is CloseReason.IDLE:
                undone = await conn.fetchval(
                    """SELECT count(*) FROM turn u WHERE u.task_id = $1 AND NOT EXISTS (
                         SELECT 1 FROM turn_run r WHERE r.task_id = u.task_id AND r.turn_no = u.turn_no
                           AND r.report IS NOT NULL AND r.report->>'status' <> 'infra')""",
                    ref.task_id,
                )
                if undone:
                    return False
            closed = await conn.fetchval(
                """UPDATE attempt SET close_reason = $3, closed_at = now()
                   WHERE task_id = $1 AND attempt_no = $2 AND close_reason IS NULL RETURNING 1""",
                ref.task_id, ref.attempt_no, reason.value,
            )
            if closed:
                await conn.execute("SELECT pg_notify('attempt_inbox', $1)", ref.task_id)
            return closed is not None

    async def set_terminate_reason(self, ref: AttemptRef, reason: TerminateReason) -> None:
        await self.pool.execute(
            "UPDATE attempt SET terminate_reason = $3 WHERE task_id = $1 AND attempt_no = $2 AND terminate_reason IS NULL",
            ref.task_id, ref.attempt_no, reason.value,
        )

    async def finalize(self, ref: AttemptRef, outcome: Outcome) -> None:
        await self.pool.execute(
            "UPDATE attempt SET outcome = $3, finished_at = now() WHERE task_id = $1 AND attempt_no = $2 AND outcome IS NULL",
            ref.task_id, ref.attempt_no, outcome.model_dump(mode="json"),
        )

    async def set_turn_published(self, task_id: str, turn_no: int, sha: str) -> None:
        await self.pool.execute(
            "UPDATE turn SET published_sha = $3 WHERE task_id = $1 AND turn_no = $2 AND published_sha IS NULL",
            task_id, turn_no, sha,
        )

    async def set_final_published(self, ref: AttemptRef, sha: str) -> None:
        await self.pool.execute(
            """UPDATE attempt SET final_published_sha = $3
               WHERE task_id = $1 AND attempt_no = $2 AND final_published_sha IS NULL""",
            ref.task_id, ref.attempt_no, sha,
        )

    async def set_task_phase(self, task_id: str, phase: TaskPhase, reason: str) -> bool:
        """No-op on a terminal task. NOTIFY task_status when the row changed."""
        rows = await self.pool.fetch(
            """WITH u AS (
                 UPDATE task SET phase = $2, phase_reason = $3, terminal_at = CASE WHEN $4 THEN now() END
                 WHERE id = $1 AND terminal_at IS NULL AND (phase, phase_reason) IS DISTINCT FROM ($2, $3)
                 RETURNING id)
               SELECT pg_notify('task_status', id) FROM u""",
            task_id, phase.value, reason, phase.terminal,
        )
        return bool(rows)


@dataclass(frozen=True)
class Ticket:
    task_id: str
    tenant_id: str
    actor: str
    mode: str  # control | view
    takeover: bool


class AttachStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def redeem(self, ticket: str) -> Ticket | None:
        """Single use: the first redemption wins, an expired or reused ticket gets None."""
        row = await self.pool.fetchrow(
            """UPDATE attach_ticket SET used_at = now()
               WHERE ticket_sha256 = $1 AND used_at IS NULL AND expires_at > now()
               RETURNING task_id, tenant_id, actor, mode, takeover""",
            ticket_sha256(ticket),
        )
        return Ticket(**dict(row)) if row else None

    async def task_spec(self, task_id: str) -> TaskSpec:
        return _spec(await self.pool.fetchval("SELECT spec FROM task WHERE id = $1", task_id))

    async def live_attempt(self, task_id: str) -> tuple[int, str] | None:
        """(attempt_no, sandbox_id) of the task's bound attempt without an outcome."""
        row = await self.pool.fetchrow(
            """SELECT attempt_no, sandbox_id FROM attempt
               WHERE task_id = $1 AND sandbox_id IS NOT NULL AND outcome IS NULL""",
            task_id,
        )
        return (row["attempt_no"], row["sandbox_id"]) if row else None

    async def pty_session(self, task_id: str, attempt_no: int) -> str | None:
        return await self.pool.fetchval(
            "SELECT pty_session_id FROM terminal WHERE task_id = $1 AND attempt_no = $2", task_id, attempt_no
        )

    async def save_pty_session(self, task_id: str, attempt_no: int, pty_session_id: str) -> str:
        """First writer wins; returns the session everyone shares. A loser's extra shell dies with the sandbox."""
        await self.pool.execute(
            "INSERT INTO terminal (task_id, attempt_no, pty_session_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            task_id, attempt_no, pty_session_id,
        )
        return await self.pty_session(task_id, attempt_no)  # type: ignore[return-value]

    async def forget_pty_session(self, task_id: str, attempt_no: int, pty_session_id: str) -> None:
        await self.pool.execute(
            "DELETE FROM terminal WHERE task_id = $1 AND attempt_no = $2 AND pty_session_id = $3", task_id, attempt_no, pty_session_id
        )

    async def take_lease(self, task_id: str, conn_id: str, actor: str, takeover: bool) -> tuple[bool, str | None]:
        """(ok, previous holder). Succeeds if the lease is free, expired, ours, or `takeover` is set."""
        async with self.pool.acquire() as conn, conn.transaction():
            prev = await conn.fetchrow(
                "SELECT conn_id, actor, lease_until > now() AS live FROM terminal_lease WHERE task_id = $1 FOR UPDATE",
                task_id,
            )
            if prev is not None and prev["live"] and prev["conn_id"] != conn_id and not takeover:
                return False, prev["actor"]
            await conn.execute(
                """INSERT INTO terminal_lease (task_id, conn_id, actor, lease_until) VALUES ($1, $2, $3, now() + $4::interval)
                   ON CONFLICT (task_id) DO UPDATE SET conn_id = $2, actor = $3, lease_until = now() + $4::interval""",
                task_id, conn_id, actor, LEASE_TTL,
            )
            if prev is not None and prev["live"] and prev["conn_id"] != conn_id:
                await conn.execute("SELECT pg_notify('terminal_lease', $1)", f"{task_id}:{prev['conn_id']}")
                return True, prev["actor"]
            return True, None

    async def renew_lease(self, task_id: str, conn_id: str) -> bool:
        renewed = await self.pool.fetchval(
            """UPDATE terminal_lease SET lease_until = now() + $3::interval
               WHERE task_id = $1 AND conn_id = $2 RETURNING 1""",
            task_id, conn_id, LEASE_TTL,
        )
        return renewed is not None

    async def release_lease(self, task_id: str, conn_id: str) -> None:
        await self.pool.execute("DELETE FROM terminal_lease WHERE task_id = $1 AND conn_id = $2", task_id, conn_id)

    async def driver_lease(self, task_id: str) -> DriverLease | None:
        row = await self.pool.fetchrow("SELECT actor, lease_until FROM driver_lease WHERE task_id = $1", task_id)
        return DriverLease(row["actor"], row["lease_until"]) if row else None

    async def tenant_allows_control(self, tenant_id: str) -> bool:
        return bool(await self.pool.fetchval("SELECT terminal_control FROM tenant WHERE id = $1", tenant_id))

    async def audit(self, task_id: str, attempt_no: int, actor: str, mode: str, action: str, detail: dict | None = None) -> None:
        await self.pool.execute(
            """INSERT INTO terminal_audit (task_id, attempt_no, actor, mode, action, detail)
               VALUES ($1, $2, $3, $4, $5, $6)""",
            task_id, attempt_no, actor, mode, action, detail or {},
        )
