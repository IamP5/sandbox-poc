"""ApiStore's live-session SQL, as role aidlc_api like the rest of ApiStore: a person's commands (submit) and the
driver lease, the session snapshot, live tickets, and ingest's side of the runner link (the link key, link_epoch,
the heartbeat, the DirectiveSet hand-out, deltas and event batches with their projection). The rules they apply are
in live_domain.py.
"""
from __future__ import annotations

import hmac
import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

import asyncpg

from aidlc.contracts import AllowRule, DirectiveSet, LiveSettings
from aidlc.dispatch.domain import (
    DRIVER_LEASE_S,
    Actor,
    AttemptRow,
    AttemptView,
    Denied,
    DriverLease,
    PermissionAnswerRow,
    PermissionRequestRow,
    SteerRow,
    TaskPhase,
    TurnRunRow,
    directives_for,
)
from aidlc.dispatch.live_domain import (
    CommandContext,
    DropLease,
    Effect,
    EventRow,
    InsertAllowRule,
    InsertAnswer,
    InsertSteer,
    InsertTurn,
    MarkInterrupt,
    OpenRequest,
    ResolveRequest,
    RowEffect,
    SetLease,
    SetSettings,
    SettingsApplied,
    SteerDelivered,
    plan_command,
)
from aidlc.dispatch.store import (
    _TASK_SQL,
    TICKET_TTL,
    ApiStore,
    AttemptGone,
    LinkSuperseded,
    TaskRecord,
    UnknownTask,
    _answer_row,
    _attempt_row,
    _request_row,
    _run_row,
    _spec,
    _steer_row,
    _task_record,
    _turn_row,
    link_key_sha256,
    ticket_sha256,
)
from aidlc.live_protocol import AnswerRequest, Command, Receipt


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


class LiveStore(ApiStore):
    """dispatch-api's store: ApiStore and the live session's SQL."""

    async def submit(self, tenant_id: str, task_id: str, actor: Actor, client_id: str | None, command_id: str,
                     cmd: Command, now: datetime) -> Receipt:
        """The one path for a person's command, from the client socket, POST /commands and POST /turns.

        Under the task row lock, the same lock ReconcilerStore.request_close takes: a command id resent by the person
        who sent it returns its stored receipt and writes nothing, and anyone else's is refused id_taken. Otherwise
        load the CommandContext, run plan_command, apply its effects in order, and store the receipt, accepted or
        refused, as the audit. Raises UnknownTask."""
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
            ctx = await _command_context(conn, task_id, task, cmd)
            planned = plan_command(ctx, actor, cmd, now)
            if isinstance(planned, Denied):
                receipt = Receipt(id=command_id, ok=False, error=planned.code, detail=planned.why)
            else:
                turn_no = None
                for effect in planned:
                    turn_no = await _apply(conn, task_id, command_id, actor.id, effect) or turn_no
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
            task=_task_record(row), settings=LiveSettings.model_validate(row["settings"]), settings_rev=row["settings_rev"],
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
                           cmd: Command) -> CommandContext:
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
    return CommandContext(
        spec=_spec(task["spec"]), phase=TaskPhase(task["phase"]), cancel_requested=task["cancel_requested_at"] is not None,
        close_requested=task["close_requested_at"] is not None,
        closing=latest is not None and latest["close_reason"] is not None,
        settings=LiveSettings.model_validate(task["settings"]), settings_rev=task["settings_rev"], lease=lease,
        live_attempt=live_attempt, running_turn=running, requests=tuple(requests), answers=tuple(answers),
    )


async def _apply(conn: asyncpg.Connection, task_id: str, command_id: str, actor: str, effect: Effect) -> int | None:
    """One planned Effect as SQL. Returns the turn it concerns, for the receipt. The command id is the steer's and
    the answer's id, and, prefixed cmd:, the new turn's idempotency key, which cannot then meet turn 1's turn-1."""
    match effect:
        case SetLease(actor=holder, until=until, changed_hands=changed_hands):
            await conn.execute(
                """INSERT INTO driver_lease (task_id, actor, lease_until) VALUES ($1, $2, $3)
                   ON CONFLICT (task_id) DO UPDATE SET actor = $2, lease_until = $3""",
                task_id, holder, until,
            )
            if changed_hands:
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
