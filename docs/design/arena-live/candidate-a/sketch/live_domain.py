"""Live-session additions to aidlc.dispatch.domain. Pure: no I/O, no SQL, no wire types.

What is new, and who owns it (the only writer):

  Thing                 Row                         Writer   What it is
  queued message        turn                        API      unchanged: a turn not yet handed out IS the queue
  interrupt             turn.interrupt_requested_at API      set once on the running turn; bare interrupt now exists
  steer                 steer                       API      a message for the running turn; ingest stamps delivery
  pending request       permission_request          ingest   projected from the runner's request.opened events
  answer                permission_answer           API      one per request, first writer wins (PK request_id)
  settings              task.settings, settings_rev API      desired mode/model; attempt.settings_applied_rev: ingest
  driver                driver_lease                API      one person at a time sends, answers, configures
  command receipt       live_command                API      idempotency for every command, and the audit trail

`decide` gains no rule. It still owns the lifecycle; the only change is that the idle clock counts the driver
lease next to the terminal lease (controller_until). `directives_for` replaces `directive_for`: it returns the
whole desired state for the attempt as a set instead of one directive per poll. `plan_command` is the one function
that says what a person's command does, the way `decide` says what the reconciler does.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentKind
from aidlc.dispatch.domain import (
    Act,
    Actor,
    AttemptRow,
    Denied,
    Handout,
    TaskPhase,
    TaskSpec,
    TurnRow,
    TurnRunRow,
    Who,
)
from live_contracts import AgentCaps, DirectiveSet, LivePolicy, Mode, RequestOption, SessionSettings

DRIVER_LEASE_S = 30  # renewed every 10 s by any live connection of the holder, and by each of its commands

# --------------------------------------------------------------------------- who may do what

# New acts. FOLLOW_UP, INTERRUPT, TAKEOVER and READ already exist and keep their meaning.
ANSWER = "answer"  # answer a permission prompt or a question
CONFIGURE = "configure"  # switch mode or model
DRIVE = "drive"  # hold the driver lease
LIVE_ACTS: dict[str, Who] = {ANSWER: Who.OWNER, CONFIGURE: Who.OWNER, DRIVE: Who.OWNER}
"""Merged into Act and SUBSCRIPTION_RULES. On a subscription every act that drives the agent is the owner's alone,
as FOLLOW_UP and INTERRUPT already are. Watching is READ, tenant-wide, as the SSE stream already is."""


# --------------------------------------------------------------------------- rows


class TaskLive(BaseModel):
    """The task row's live columns (API)."""

    settings: SessionSettings
    settings_rev: int = 0  # bumped by every Configure; 0 = the spec's initial settings


class AttemptLive(BaseModel):
    """The attempt row's live columns (ingest)."""

    settings_applied_rev: int = -1  # from session.settings events; -1 = nothing applied yet


class TurnLive(BaseModel):
    """The turn row's live column (API)."""

    turn_no: int
    interrupt_requested_at: datetime | None = None


class SteerRow(BaseModel):
    """API inserts; ingest sets delivered_at from the runner's user.message{source: steer}."""

    steer_id: str
    turn_no: int  # the turn that was running when the API accepted it
    text: str
    actor: str
    created_at: datetime
    delivered_at: datetime | None = None
    delivered_attempt: int | None = None


class PermissionRequestRow(BaseModel):
    """Ingest: one per request.opened, closed by request.resolved. Never written by the API."""

    attempt_no: int
    request_id: str
    kind: Literal["permission", "question"]
    turn_no: int
    title: str
    options: tuple[RequestOption, ...]
    question_schema: dict | None
    opened_at: datetime
    deadline: datetime | None
    resolved_at: datetime | None = None
    resolution: dict | None = None  # RequestResolved


class PermissionAnswerRow(BaseModel):
    """API: the person's answer. PK (task, attempt, request_id), so a second answer loses at insert."""

    attempt_no: int
    request_id: str
    answer_id: str  # the command id
    decision: Literal["allow_once", "allow_always", "deny", "answer"]
    reason: str
    values: dict | None
    actor: str
    created_at: datetime


class DriverLease(BaseModel):
    actor: str
    until: datetime


RequestFate = Literal["pending", "answered", "resolved", "expired"]


def request_fate(req: PermissionRequestRow, answer: PermissionAnswerRow | None, attempt_live: bool) -> RequestFate:
    """Derived, never stored. `expired` = its attempt ended with the request open (runner or sandbox lost): the
    agent that asked is gone, so nothing can answer it, and no writer has to remember that. The turn re-runs in the
    next attempt, and if the agent asks again that is a new request with a new id."""
    if req.resolved_at is not None:
        return "resolved"
    if not attempt_live:
        return "expired"
    return "answered" if answer is not None else "pending"


# --------------------------------------------------------------------------- the attempt's view


@dataclass(frozen=True)
class AttemptView:
    """Everything directives_for reads, loaded in one transaction by the link handler."""

    spec: TaskSpec
    task_live: TaskLive
    attempt: AttemptRow
    attempt_live: AttemptLive
    turns: tuple[TurnRow, ...]
    turns_live: tuple[TurnLive, ...]
    runs: tuple[TurnRunRow, ...]  # every attempt's
    steers: tuple[SteerRow, ...]
    requests: tuple[PermissionRequestRow, ...]  # this attempt's
    answers: tuple[PermissionAnswerRow, ...]  # this attempt's
    resume_requested_at: datetime | None


def initial_settings(spec: TaskSpec, live: LivePolicy) -> SessionSettings:
    """What the task row starts with. Batch is auto, always; TaskSpec's validator refuses anything else."""
    raise NotImplementedError
    # mode = live.mode or ("ask" if spec.interactive else "auto")
    # return SessionSettings(mode=mode, model=spec.agent.model)


def directives_for(view: AttemptView, current: int | None, *, now: datetime) -> tuple[DirectiveSet, Handout | None]:
    """The attempt's whole desired state, and the hand-out ingest must record (if any). Pure, like directive_for.

    Items, in apply order:
      1. ApplySettings(rev, settings)       if attempt_live.settings_applied_rev < task_live.settings_rev
      2. Answer(...) per answer             whose request is still open in this attempt (fate "answered")
      3. Steer(...) per steer               whose turn is the attempt's running turn and that has no delivery
      4. Interrupt(turn_no)                 if the running turn has interrupt_requested_at, or a later turn has
                                            interrupt=True, or close_reason is DEADLINE (today's rules)
      5. RunTurn(...)                       today's directive_for answer when it is a RunTurn (with its Handout):
                                            the next turn, a re-hand on `current` mismatch, an unblocked turn
      6. Close(reason)                      today's rule: close_reason set and nothing running

    The empty set is today's Wait. Re-sending a set is harmless: the runner keys every item by its id. A steer whose
    turn ended undelivered is "missed" (derived for the snapshot, never projected again). A steer for turn N that
    was never delivered because the sandbox died is projected again when attempt n+1 runs turn N, so the re-run
    hears it too.
    """
    raise NotImplementedError


# --------------------------------------------------------------------------- commands (a person's intent)


class Send(BaseModel):
    kind: Literal["send"] = "send"
    text: str = Field(min_length=1, max_length=50_000)
    dispatch: Literal["queue", "steer", "interrupt"] = "queue"
    # queue     a new turn after the ones ahead of it (today's follow-up)
    # steer     join the running turn; refused when nothing runs or caps.steer is false
    # interrupt stop the running turn, then run this as the next turn (today's interrupt=true)


class InterruptTurn(BaseModel):
    """Bare interrupt: stop the running turn and keep the session. The queue behind it then runs, as locally."""

    kind: Literal["interrupt"] = "interrupt"
    turn_no: int | None = None  # None = whatever runs now; a number guards against interrupting the next turn


class AnswerRequest(BaseModel):
    kind: Literal["answer"] = "answer"
    request_id: str
    decision: Literal["allow_once", "allow_always", "deny", "answer"]
    reason: str = Field("", max_length=2000)
    values: dict | None = None


class Configure(BaseModel):
    kind: Literal["configure"] = "configure"
    mode: Mode | None = None
    model: str | None = None


class TakeControl(BaseModel):
    kind: Literal["take_control"] = "take_control"


class ReleaseControl(BaseModel):
    kind: Literal["release_control"] = "release_control"


Command = Annotated[Send | InterruptTurn | AnswerRequest | Configure | TakeControl | ReleaseControl,
                    Field(discriminator="kind")]


def acts_for(cmd: Command) -> tuple[Act | str, ...]:
    """What `authorize` must allow. Every command but release also needs DRIVE.
    send queue/steer -> FOLLOW_UP; send interrupt and InterruptTurn -> INTERRUPT; AnswerRequest -> ANSWER;
    Configure -> CONFIGURE; TakeControl -> DRIVE + TAKEOVER."""
    raise NotImplementedError


# What a command writes. The store applies exactly one, in the transaction that inserts the receipt.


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
    turn_no: int


@dataclass(frozen=True)
class InsertAnswer:
    attempt_no: int
    request_id: str


@dataclass(frozen=True)
class SetSettings:
    settings: SessionSettings  # rev = current + 1


@dataclass(frozen=True)
class SetLease:
    actor: str | None  # None = release


Effect = InsertTurn | InsertSteer | MarkInterrupt | InsertAnswer | SetSettings | SetLease


@dataclass(frozen=True)
class CommandContext:
    """Read under the task row lock (FOR UPDATE), so two commands never plan against the same state."""

    spec: TaskSpec
    phase: TaskPhase
    closing: bool  # close or cancel requested, or close_reason set
    caps: AgentCaps
    task_live: TaskLive
    lease: DriverLease | None
    running_turn: int | None  # the live attempt's outstanding turn
    live_attempt: int | None
    open_requests: tuple[PermissionRequestRow, ...]  # the live attempt's, fate "pending"


def plan_command(ctx: CommandContext, actor: Actor, cmd: Command, now: datetime) -> tuple[list[Effect], Denied | None]:
    """The one function that says what a command does. Pure. The lease rule first, then the command's own rule.

    Lease: no lease or an expired one -> the command takes it (SetLease(actor) first in the effects);
    held by this actor -> renewed; held by another person -> Denied("not_driver", holder). TakeControl skips this
    check (TAKEOVER was authorized) and replaces the holder; the store NOTIFYs driver_lease so the old holder's
    sockets get a control frame and dispatch-attach evicts that person's terminal controller (4410).

    Then:
      Send queue      accepts_follow_up(...) as today, else Denied("refused", why)  -> InsertTurn(text, False)
      Send interrupt  same, plus something running                                 -> InsertTurn(text, True)
      Send steer      running_turn set, caps.steer                                 -> InsertSteer(running_turn, text)
                      else Denied("not_running") or Denied("steer_unsupported"); the client may resend as queue
      InterruptTurn   running_turn set and equal to turn_no when given             -> MarkInterrupt(running_turn)
      AnswerRequest   request open and pending in the live attempt, decision fits its kind
                      (permission: allow_once | allow_always | deny; question: answer | deny), "allow_always"
                      only if the request offers an allow_always option                -> InsertAnswer
                      a request already answered -> Denied("already_answered"); expired -> Denied("expired")
      Configure       mode in caps.modes, model only if caps.model_switch, batch never -> SetSettings(merged)
      ReleaseControl  -> SetLease(None) if the actor holds it, else nothing
    Batch tasks refuse every command (they have nobody to drive them); they are watched only.
    """
    raise NotImplementedError


def controller_until(terminal_lease_until: datetime | None, driver: DriverLease | None) -> datetime | None:
    """TaskSnapshot.controller_until for the idle clock: a live driver counts as activity, like a terminal
    controller. The only change `decide` sees."""
    raise NotImplementedError


def terminal_control_allowed(driver: DriverLease | None, actor: Actor, now: datetime) -> bool:
    """dispatch-attach asks this at redeem: control of the shared PTY follows the driver. Free lease or held by
    the same person -> allowed. Viewers are never affected."""
    raise NotImplementedError


# --------------------------------------------------------------------------- ingest's projection of events


@dataclass(frozen=True)
class OpenRequest:
    row: PermissionRequestRow


@dataclass(frozen=True)
class ResolveRequest:
    request_id: str
    resolution: dict


@dataclass(frozen=True)
class SteerDelivered:
    steer_id: str


@dataclass(frozen=True)
class SettingsApplied:
    rev: int


RowEffect = OpenRequest | ResolveRequest | SteerDelivered | SettingsApplied


def ingest_effects(attempt_no: int, events: list[tuple[str, dict]]) -> list[RowEffect]:
    """Rows ingest writes in the same transaction as the event rows, so the projection never drifts from the
    log: request.opened -> OpenRequest; request.resolved -> ResolveRequest; user.message{source: steer} ->
    SteerDelivered; session.settings{applied: true} -> SettingsApplied(rev). Each write is conditional
    (INSERT .. ON CONFLICT DO NOTHING, UPDATE .. WHERE resolved_at IS NULL, GREATEST(rev)), so a replayed batch
    changes nothing."""
    raise NotImplementedError


def caps_for(kind: AgentKind) -> AgentCaps:
    raise NotImplementedError  # LIVE_CAPS[kind]
