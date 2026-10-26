"""The live session's pure rules: what a person's command writes (plan_command and its Effects), what a batch of
runner events stores and projects (ingest_rows and its RowEffects), and the derived fates of requests and steers.
No I/O, no SQL: dispatch/live_store.py applies them. The task's lifecycle (decide) and the desired state handed to
the runner (directives_for) stay in domain.py, whose turn rules they share.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Literal

from aidlc.contracts import (
    AllowRule,
    Decision,
    LiveSettings,
    OptionKind,
    RequestOpened,
    RequestResolved,
    RunnerEvent,
    SessionSettingsApplied,
    UserMessage,
)
from aidlc.dispatch.domain import (
    DRIVER_LEASE_S,
    Act,
    Actor,
    Denied,
    DriverLease,
    PermissionAnswerRow,
    PermissionRequestRow,
    SteerRow,
    TaskPhase,
    TaskSpec,
    TurnRunRow,
    accepts_follow_up,
    authorize,
    finishes,
    live_policy,
)
from aidlc.live_protocol import (
    AnswerRequest,
    Command,
    Configure,
    InterruptTurn,
    Release,
    RequestFate,
    Send,
    TakeControl,
)

def request_fate(req: PermissionRequestRow, answer: PermissionAnswerRow | None, attempt_live: bool) -> RequestFate:
    """pending -> answered -> resolved, and pending or answered -> expired. Derived, never written: `expired` means
    its attempt ended with the request open, so the agent that asked is gone and nothing can answer it. If the
    re-run asks again, that is a new request with a new id."""
    if req.resolved_at is not None:
        return "resolved"
    if not attempt_live:
        return "expired"
    return "pending" if answer is None else "answered"


SteerFate = Literal["pending", "delivered", "missed"]


def steer_fate(steer: SteerRow, runs: Iterable[TurnRunRow]) -> SteerFate:
    """missed = its turn finished before the agent heard it. The client offers to send it as the next turn."""
    if steer.delivered_at is not None:
        return "delivered"
    return "missed" if any(r.turn_no == steer.turn_no and finishes(r) for r in runs) else "pending"


def needs_of(requests: Iterable[PermissionRequestRow], answers: Iterable[PermissionAnswerRow],
             live_attempt: int | None) -> Literal["answer"] | None:
    """The task view's `needs`: the agent waits on a person, so a task list can show it with no live socket."""
    by_request = {a.request_id: a for a in answers}
    fates = (request_fate(r, by_request.get(r.request_id), r.attempt_no == live_attempt) for r in requests)
    return "answer" if "pending" in fates else None


def allow_rule_for(req: PermissionRequestRow) -> AllowRule | None:
    """What an "allow always" answer to this request remembers. None = the runner named no rule for it."""
    if req.tool_kind is None or req.rule_prefix is None:
        return None
    return AllowRule(tool_kind=req.tool_kind, title_prefix=req.rule_prefix)


def terminal_control_allowed(driver: DriverLease | None, actor: Actor, now: datetime) -> bool:
    """Control of the shared terminal follows the driver: dispatch-attach asks this at redeem. Viewers are never
    affected."""
    return driver is None or driver.until <= now or driver.actor == actor.id


def acts_for(cmd: Command) -> tuple[Act, ...]:
    """What `authorize` must allow for a command. Every command but release drives the agent."""
    match cmd:
        case Send(dispatch="interrupt") | InterruptTurn():
            return (Act.DRIVE, Act.INTERRUPT)
        case Send():
            return (Act.DRIVE, Act.FOLLOW_UP)
        case AnswerRequest():
            return (Act.DRIVE, Act.ANSWER)
        case Configure():
            return (Act.DRIVE, Act.CONFIGURE)
        case TakeControl():
            return (Act.DRIVE, Act.TAKEOVER)
        case Release():
            return ()


# What a command writes. The store applies them in order, in the transaction that inserts the receipt.


@dataclass(frozen=True)
class SetLease:
    """Take or renew the driver lease. changed_hands: the lease was free, lapsed or someone else's as of the plan's
    `now`, so the store NOTIFYs driver_lease and every watcher's UI hears of it."""

    actor: str
    until: datetime
    changed_hands: bool


@dataclass(frozen=True)
class DropLease:
    pass


@dataclass(frozen=True)
class InsertTurn:
    text: str
    interrupt: bool


@dataclass(frozen=True)
class InsertSteer:
    turn_no: int
    text: str


@dataclass(frozen=True)
class MarkInterrupt:
    """Set turn.interrupt_requested_at once."""

    turn_no: int


@dataclass(frozen=True)
class InsertAnswer:
    attempt_no: int
    request_id: str
    decision: Decision
    option_id: str | None
    values: dict | None
    reason: str


@dataclass(frozen=True)
class InsertAllowRule:
    rule: AllowRule


@dataclass(frozen=True)
class SetSettings:
    """task.settings and settings_rev, compare-and-set on rev - 1."""

    settings: LiveSettings
    rev: int


Effect = SetLease | DropLease | InsertTurn | InsertSteer | MarkInterrupt | InsertAnswer | InsertAllowRule | SetSettings


@dataclass(frozen=True)
class CommandContext:
    """What plan_command reads, under the task row lock, so two commands never plan against the same state."""

    spec: TaskSpec
    phase: TaskPhase
    cancel_requested: bool
    close_requested: bool
    closing: bool  # the live attempt has a close reason
    settings: LiveSettings
    settings_rev: int
    lease: DriverLease | None
    live_attempt: int | None  # the attempt without an outcome
    running_turn: int | None  # the live attempt's outstanding turn
    requests: tuple[PermissionRequestRow, ...] = ()  # at least the live attempt's, and the one an answer names
    answers: tuple[PermissionAnswerRow, ...] = ()  # for those requests


def plan_command(ctx: CommandContext, actor: Actor, cmd: Command, now: datetime) -> tuple[Effect, ...] | Denied:
    """What a person's command writes, or why it is refused, the way `decide` says what the reconciler does.

    Owner rules first, then the driver lease: a free or expired lease goes to the sender, the holder renews it, and
    anyone else is not_driver unless they take control (TAKEOVER). A refused command writes nothing, the lease
    included. Release drops the lease if the sender holds it, and is otherwise a no-op.
    """
    for act in acts_for(cmd):
        if (denied := authorize(ctx.spec, actor, act)) is not None:
            return denied
    held = ctx.lease is not None and ctx.lease.until > now
    mine = held and ctx.lease.actor == actor.id
    if isinstance(cmd, Release):
        return (DropLease(),) if mine else ()
    if not ctx.spec.interactive:
        return Denied("batch", "a batch task has nobody to drive it; watch it instead")
    if ctx.phase.terminal:
        return Denied("refused", f"task is {ctx.phase.value}")
    if held and not mine and not isinstance(cmd, TakeControl):
        return Denied("not_driver", f"{ctx.lease.actor} is driving; take control first")
    planned = _plan(ctx, cmd)
    if isinstance(planned, Denied):
        return planned
    return (SetLease(actor.id, now + timedelta(seconds=DRIVER_LEASE_S), changed_hands=not mine), *planned)


def _plan(ctx: CommandContext, cmd: Command) -> tuple[Effect, ...] | Denied:
    refusal = accepts_follow_up(ctx.spec, ctx.phase, ctx.cancel_requested, ctx.close_requested, ctx.closing)
    live = live_policy(ctx.spec) is not None
    match cmd:
        case Send(dispatch="steer"):
            if ctx.running_turn is None:
                return Denied("not_running", "nothing is running; send it as the next turn")
            if not live or not ctx.spec.agent.live_caps.steer:
                return Denied("steer_unsupported", f"{ctx.spec.agent.kind.value} cannot join a running turn here")
            if refusal is not None:
                return Denied("refused", refusal)
            return (InsertSteer(ctx.running_turn, cmd.text),)
        case Send():
            if refusal is not None:
                return Denied("refused", refusal)
            return (InsertTurn(cmd.text, interrupt=cmd.dispatch == "interrupt"),)
        case InterruptTurn():
            if ctx.running_turn is None or cmd.turn_no not in (None, ctx.running_turn):
                return Denied("not_running", f"turn {cmd.turn_no} is not running" if cmd.turn_no else "nothing is running")
            return (MarkInterrupt(ctx.running_turn),)
        case AnswerRequest():
            return _plan_answer(ctx, cmd)
        case Configure():
            caps = ctx.spec.agent.live_caps
            if not live or caps is None:
                return Denied("unsupported", "this session runs turn by turn: it has no live agent to configure")
            if cmd.mode is not None and cmd.mode not in caps.modes:
                return Denied("unsupported", f"{ctx.spec.agent.kind.value} has no {cmd.mode} mode")
            if cmd.model is not None and not caps.model_switch:
                return Denied("unsupported", f"{ctx.spec.agent.kind.value} cannot switch models")
            want = LiveSettings(mode=cmd.mode or ctx.settings.mode, model=cmd.model or ctx.settings.model)
            return () if want == ctx.settings else (SetSettings(want, ctx.settings_rev + 1),)
        case TakeControl():
            return ()


_DECISION_OF: Mapping[OptionKind, Decision] = MappingProxyType({
    "allow_once": "allow_once", "allow_always": "allow_always", "reject_once": "deny", "reject_always": "deny",
})
_OPTIONS_FOR: Mapping[Decision, tuple[OptionKind, ...]] = MappingProxyType({
    "allow_once": ("allow_once",), "allow_always": ("allow_always",), "deny": ("reject_once", "reject_always"),
})


def _plan_answer(ctx: CommandContext, cmd: AnswerRequest) -> tuple[Effect, ...] | Denied:
    req = next((r for r in ctx.requests if r.request_id == cmd.request_id), None)
    if req is None:
        return Denied("unknown_request", f"no request {cmd.request_id}")
    answer = next((a for a in ctx.answers if a.request_id == req.request_id), None)
    fate = request_fate(req, answer, req.attempt_no == ctx.live_attempt)
    if fate == "expired":
        return Denied("expired", "the agent that asked is gone; the turn runs again in the next attempt")
    if fate != "pending":
        by = f" by {req.resolution.by}" if req.resolution is not None else ""
        return Denied("already_answered", f"{req.request_id} was already answered{by}")
    if req.kind == "question":
        if cmd.decision not in ("answer", "deny"):
            return Denied("bad_answer", "a question takes an answer or a deny")
        decision, option_id = cmd.decision, None
    elif cmd.option_id is not None:
        option = next((o for o in req.options if o.option_id == cmd.option_id), None)
        if option is None:
            return Denied("bad_answer", f"{req.request_id} offers no option {cmd.option_id!r}")
        decision, option_id = _DECISION_OF[option.kind], option.option_id
    elif cmd.decision == "answer":
        return Denied("bad_answer", "a permission prompt takes an option, not an answer")
    else:
        decision = cmd.decision
        option = next((o for kind in _OPTIONS_FOR[decision] for o in req.options if o.kind == kind), None)
        if option is None and decision != "deny":
            return Denied("bad_answer", f"{req.request_id} offers no {decision} option")
        option_id = option.option_id if option is not None else None
    effects: list[Effect] = [InsertAnswer(req.attempt_no, req.request_id, decision, option_id, cmd.values, cmd.reason)]
    if decision == "allow_always" and (rule := allow_rule_for(req)) is not None:
        effects.append(InsertAllowRule(rule))
    return tuple(effects)


# What ingest writes beside the event rows, in the same transaction, so the projection never drifts from the log.


@dataclass(frozen=True)
class OpenRequest:
    """INSERT .. ON CONFLICT DO NOTHING."""

    row: PermissionRequestRow


@dataclass(frozen=True)
class ResolveRequest:
    """UPDATE .. WHERE resolved_at IS NULL."""

    request_id: str
    resolved_at: datetime
    resolution: RequestResolved


@dataclass(frozen=True)
class SteerDelivered:
    """UPDATE .. WHERE delivered_attempt IS NULL OR delivered_attempt < attempt_no."""

    steer_id: str
    attempt_no: int
    at: datetime


@dataclass(frozen=True)
class SettingsApplied:
    """attempt.settings_applied_rev = GREATEST(settings_applied_rev, rev)."""

    rev: int


RowEffect = OpenRequest | ResolveRequest | SteerDelivered | SettingsApplied


EVENTS_PER_BATCH_MAX = 500  # ingest stores at most this many events of one batch; the runner sends at most 100


@dataclass(frozen=True)
class EventRow:
    """One event row as ingest stores it, with the rows it projects into, written in the same transaction."""

    seq: int
    ts: datetime
    type: str
    turn_no: int | None
    data: dict
    effects: tuple[RowEffect, ...] = ()


def refused_row(seq: int, type_: str, turn_no: int | None, reason: str, now: datetime) -> EventRow:
    """What ingest stores at the seq of an event it refuses: a runner.error naming the seq and why, so the loss is
    in the log, and a resend of the same event is deduped against it."""
    data = {"source": "ingest", "seq": seq, "type": type_, "reason": f"refused event {seq} ({type_}): {reason}"[:500]}
    return EventRow(seq, now, "runner.error", turn_no, data)


def ingest_rows(attempt_no: int, events: Sequence[RunnerEvent], now: datetime) -> list[EventRow]:
    """A batch of runner events as rows, judged one event at a time: a bad event (a ts without a UTC offset, a live
    payload that does not parse, one past EVENTS_PER_BATCH_MAX) becomes a refused_row and the rest are stored.
    Every effect is a conditional write, so a replayed batch changes nothing. Times are ingest's clock (`now`), the
    clock the turn_run rows use."""
    rows = []
    for i, e in enumerate(events):
        if i >= EVENTS_PER_BATCH_MAX:
            rows.append(refused_row(e.seq, e.type, e.turn_no, f"past the first {EVENTS_PER_BATCH_MAX} of its batch", now))
            continue
        try:
            ts = datetime.fromisoformat(e.ts)
            if ts.tzinfo is None:
                raise ValueError("its ts needs a UTC offset")
            effects = _effects_of(attempt_no, e, now)
        except ValueError as exc:  # pydantic's ValidationError included
            rows.append(refused_row(e.seq, e.type, e.turn_no, str(exc), now))
        else:
            rows.append(EventRow(e.seq, ts, e.type, e.turn_no, e.data, effects))
    return rows


def _effects_of(attempt_no: int, e: RunnerEvent, now: datetime) -> tuple[RowEffect, ...]:
    match e.type:
        case "request.opened":
            if e.turn_no is None:
                raise ValueError("request.opened needs a turn_no")
            p = RequestOpened.model_validate(e.data)
            deadline = now + timedelta(seconds=p.timeout_s) if p.timeout_s is not None else None
            return (OpenRequest(PermissionRequestRow(
                attempt_no=attempt_no, request_id=p.request_id, kind=p.kind, turn_no=e.turn_no, title=p.title,
                tool_call_id=p.tool_call_id, tool_kind=p.tool_kind, rule_prefix=p.rule_prefix, options=p.options,
                question_schema=p.question_schema, opened_at=now, deadline=deadline)),)
        case "request.resolved":
            r = RequestResolved.model_validate(e.data)
            return (ResolveRequest(r.request_id, now, r),)
        case "user.message":
            m = UserMessage.model_validate(e.data)
            return (SteerDelivered(m.steer_id, attempt_no, now),) if m.steer_id is not None else ()
        case "session.settings":
            applied = SessionSettingsApplied.model_validate(e.data)
            return (SettingsApplied(applied.rev),) if applied.applied else ()
    return ()
