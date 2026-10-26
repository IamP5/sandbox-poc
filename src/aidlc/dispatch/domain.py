"""Domain core: types and pure functions. No I/O, no OpenSandbox, no SQL.

  Task       the session a person starts, follows, steers and closes. Owns the branch aidlc/<task_id>.
  Turn       one instruction to the agent. Turn 1 is the task's instruction; follow-ups are 2..n.
             API-owned rows, run strictly in order, one at a time.
  Attempt    one sandbox incarnation running one runner daemon. Retrying an infra failure is attempt
             n+1, which clones the published head, so finished turns survive the sandbox.
  Checkpoint a turn report or an attempt's final report: a cumulative patch the publisher turns into
             one deterministic commit on aidlc/<task_id>. The branch is the durable state.

Batch is not a second lifecycle: it is a task with interactive=False, whose policy is "close as soon
as turn 1 is done, publish only if it succeeded". `decide` holds every rule the reconciler applies,
`directives_for` the whole desired state ingest pushes to the runner, `plan_command` what a person's
command writes, and `admit` the cross-task rules.

A live session adds rows with one writer each, and no second lifecycle: the live features project from rows.

  Thing            Row                          Writer   Notes
  queued message   turn                         API      a turn not yet handed out is the queue
  interrupt        turn.interrupt_requested_at  API      bare interrupt: the session survives, the queue runs on
  steer            steer; delivered_*           API; ingest  joins the running turn and its commit
  pending request  permission_request           ingest   projected from request.opened / request.resolved
  answer           permission_answer            API      one per request; the runner decides the outcome
  allow rule       allow_rule                   API      a person's "allow always", kept across attempts
  settings         task.settings, settings_rev  API      desired; attempt.settings_applied_rev (ingest) is applied
  driver           driver_lease                 API      one person at a time sends, answers and configures
  command receipt  live_command                 API      idempotency for every command, and the audit

Subscription mode (AgentSpec.auth) adds an owner, and `authorize` is the only function that says who may
do what to the task. Its runner reports `signed_in`; while that is false no turn is handed out. A turn
can end `blocked` (a limit, an expired sign-in): it is neither done nor an infra retry, and the same turn
is handed out again at `resets_at` or on the owner's resume, in the same attempt. Enrollment is the same
task with Purpose.ENROLL: no repo, no turn, only the sign-in gate.

The reconciler gathers a TaskSnapshot, calls `decide`, and applies the actions in order. Every crash
point between two actions is a snapshot `decide` already handles, so running it again converges.
"""
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from aidlc.contracts import (
    AgentKind,
    AgentSpec,
    AllowRule,
    Answer,
    ApplySettings,
    AuthMode,
    Blocker,
    Checkpoint,
    Close,
    Connect,
    ContextFile,
    Decision,
    DirectiveSet,
    FinalReport,
    Interrupt,
    LivePolicy,
    LiveSettings,
    OptionKind,
    Purpose,
    RepoRef,
    RequestOpened,
    RequestOption,
    RequestResolved,
    RunnerEvent,
    RunTurn,
    SessionSettingsApplied,
    Steer,
    Storage,
    ToolKind,
    TurnBrief,
    TurnDirective,
    TurnReport,
    UserMessage,
)
from aidlc.live_protocol import (
    AnswerRequest,
    Command,
    Configure,
    DenialCode,
    InterruptTurn,
    Release,
    RequestFate,
    Send,
    TakeControl,
)

_ATTEMPT_NAME = re.compile(r"^t-([0-9a-z]{26})-a([1-9][0-9]?)$")

HEARTBEAT_STALE = timedelta(seconds=60)  # ingest moves runner_seen_at every 20 s while the runner sends frames
LIST_LAG_GRACE = timedelta(seconds=15)  # a just-bound sandbox may be missing from the server's list
TURN_GRACE = timedelta(seconds=60)  # soft turn deadline, then a hard Terminate
CLOSE_GRACE = timedelta(seconds=120)  # Close sent, then a hard Terminate if no FinalReport arrives
DRIVER_LEASE_S = 30  # renewed by each of the driver's commands, and every 10 s by their live sockets
APP_ACTOR = "app"  # a service run with no person behind it, so never a subscription

# --------------------------------------------------------------------------- identity


@dataclass(frozen=True, order=True)
class AttemptRef:
    """(task, attempt_no). `name` is the OpenSandbox metadata value `aidlc.io/attempt` and the event key.
    It is not the sandbox id: OpenSandbox generates that, and the reconciler binds it once."""

    task_id: str  # 26-char lowercase ULID
    attempt_no: int

    @property
    def name(self) -> str:
        return f"t-{self.task_id}-a{self.attempt_no}"

    @classmethod
    def parse(cls, name: str) -> AttemptRef:
        match = _ATTEMPT_NAME.match(name)
        if match is None:
            raise ValueError(f"not an attempt name: {name!r}")
        return cls(match.group(1), int(match.group(2)))


def work_branch(task_id: str) -> str:
    return f"aidlc/{task_id}"


# --------------------------------------------------------------------------- task spec (immutable)


class Limits(BaseModel):
    model_config = ConfigDict(frozen=True)
    turn_timeout_s: int = Field(1800, ge=30, le=8 * 3600)  # runner soft deadline per turn
    session_timeout_s: int = Field(4 * 3600, ge=60, le=24 * 3600)  # absolute, from task creation
    idle_timeout_s: int = Field(1800, ge=30, le=24 * 3600)  # interactive only: no turn and no controller
    queue_timeout_s: int = Field(1800, ge=10, le=86_400)  # waiting for admission or a pool pod
    signin_timeout_s: int = Field(900, ge=60, le=3600)  # subscription: waiting for the owner to sign in


class TaskSpec(BaseModel):
    """Written by the API once, at run creation. Immutable. `owner` is the verified actor who created the
    task, stamped by the API (never read from a body) and kept across retries."""

    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")  # caller's id within the run, e.g. the AIDLC Unit
    owner: str = Field(APP_ACTOR, min_length=1, max_length=200)
    purpose: Purpose = Purpose.WORK
    repo: RepoRef | None = None  # required for work; an enrollment has none
    instruction: str | None = Field(None, min_length=1, max_length=50_000)  # becomes turn 1; an enrollment has none
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    interactive: bool = False  # False = batch: close after turn 1, publish only if it succeeded
    limits: Limits = Limits()
    max_attempts: int | None = Field(None, ge=1, le=5)  # sandboxes per task; None = see attempts_allowed
    live: LivePolicy = LivePolicy()

    @model_validator(mode="after")
    def _subscription_rules(self) -> TaskSpec:
        if self.purpose is Purpose.WORK and (self.repo is None or self.instruction is None):
            raise ValueError("a work task needs a repo and an instruction")
        if self.purpose is Purpose.ENROLL and (self.repo is not None or self.instruction is not None):
            raise ValueError("an enrollment has no repo and no instruction: it takes no turn")
        sub = self.agent.subscription
        if sub is None:
            if self.purpose is Purpose.ENROLL:
                raise ValueError("only a subscription is enrolled")
            return self
        kind = self.agent.kind.value
        if self.owner == APP_ACTOR:
            raise ValueError("subscription_needs_user: a subscription runs for a person, not the app")
        if self.purpose is Purpose.ENROLL and (sub.connect is not Connect.ENROLL or not self.interactive):
            raise ValueError(f"{kind} is connected by {sub.connect.value}, not by an interactive enrollment")
        if not self.interactive and not sub.batch_allowed:
            raise ValueError(f"{kind} on a subscription is interactive only: nothing is stored to run unattended")
        if sub.storage is Storage.NONE and self.max_attempts not in (None, 1):
            raise ValueError(f"{kind} on a subscription runs one attempt: a retry would need a new sign-in")
        return self

    @model_validator(mode="after")
    def _live_rules(self) -> TaskSpec:
        mode = self.live.mode
        if mode is None:
            return self
        if not self.interactive and mode != "auto":
            raise ValueError("a batch task runs auto: nobody is there to answer")
        caps = self.agent.live_caps
        if caps is None:
            raise ValueError(f"{self.agent.kind.value} on a subscription runs turn by turn: it has no live mode")
        if mode not in caps.modes:
            raise ValueError(f"{self.agent.kind.value} has no {mode} mode")
        return self

    @property
    def attempts_allowed(self) -> int:
        """What `decide` compares attempt_no with. An unstored sign-in dies with its sandbox, so one."""
        sub = self.agent.subscription
        if sub is not None and sub.storage is Storage.NONE:
            return 1
        return self.max_attempts or 2


# --------------------------------------------------------------------------- states


class TaskPhase(StrEnum):
    QUEUED = "queued"  # no sandbox bound yet (tenant quota, seat, pool growing, or a retry pending)
    STARTING = "starting"  # sandbox bound; runner launching or cloning
    AWAITING_CREDENTIAL = "awaiting_credential"  # subscription: runner ready, no usable sign-in; no turn is handed out
    WORKING = "working"  # a turn is running or waiting to be handed out
    BLOCKED = "blocked"  # the current turn is blocked; it runs again at resets_at or on the owner's resume
    IDLE = "idle"  # interactive: waiting for a follow-up or a person in the terminal
    CLOSING = "closing"  # close decided, or checkpoints still publishing
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in TERMINAL_PHASES


TERMINAL_PHASES = frozenset({TaskPhase.SUCCEEDED, TaskPhase.FAILED, TaskPhase.TIMED_OUT, TaskPhase.CANCELLED})


class SandboxPhase(StrEnum):
    """What the backend observes about one sandbox. Backend-neutral."""

    PENDING = "pending"
    RUNNING = "running"
    STOPPING = "stopping"
    FAILED = "failed"
    GONE = "gone"


LIVE_SANDBOX = frozenset({SandboxPhase.PENDING, SandboxPhase.RUNNING})


class SandboxObservation(BaseModel):
    """One sandbox the backend holds with our labels. Keyed by the server-generated id."""

    model_config = ConfigDict(frozen=True)
    sandbox_id: str
    ref: AttemptRef
    phase: SandboxPhase
    created_at: datetime


class RunnerState(BaseModel):
    """What ProbeRunner read from the runner's state file. exit_code None while it runs."""

    running: bool
    exit_code: int | None = None


class TerminateReason(StrEnum):
    CANCELLED = "cancelled"
    TURN_DEADLINE = "turn_deadline"  # the runner did not honour its soft turn deadline
    SESSION_DEADLINE = "session_deadline"  # the session outlived its deadline, or ignored Close
    ORPHAN = "orphan"


class CloseReason(StrEnum):
    USER = "user"
    IDLE = "idle"
    DEADLINE = "deadline"
    BATCH_DONE = "batch_done"
    SIGNIN_TIMEOUT = "signin_timeout"  # nobody signed in within signin_timeout_s: the task fails credential_required


class OutcomeKind(StrEnum):
    """Attempt outcome. Agent success or failure is per turn (TurnStatus), not per attempt."""

    CLOSED = "closed"  # the runner honoured Close and stored its FinalReport
    CANCELLED = "cancelled"
    QUEUE_TIMEOUT = "queue_timeout"
    TIMED_OUT = "timed_out"
    INFRA_FAILED = "infra_failed"
    LOST = "lost"  # seen live, then gone without our delete

    @property
    def retryable(self) -> bool:
        return self in {OutcomeKind.INFRA_FAILED, OutcomeKind.LOST}


class Outcome(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: OutcomeKind
    reason: str = ""


# --------------------------------------------------------------------------- rows the reconciler loads


class AttemptRow(BaseModel):
    """Reconciler-owned, except runner_ready_at, runner_seen_at, signed_in and signed_in_changed_at (ingest)."""

    ref: AttemptRef
    start_sha: str | None  # published head when inserted; None = spec.repo.base_ref
    sandbox_id: str | None  # set once by the bind
    bound_at: datetime | None
    phase: SandboxPhase | None  # None = never observed since the bind
    runner_started_at: datetime | None
    runner_exit_code: int | None  # set once by ProbeRunner
    runner_ready_at: datetime | None  # ingest: first poll after the clone
    runner_seen_at: datetime | None  # ingest: every poll
    close_reason: CloseReason | None
    closed_at: datetime | None
    terminate_reason: TerminateReason | None
    outcome: Outcome | None
    final_published_sha: str | None
    created_at: datetime
    # Subscription only: the runner's report on every poll. For an enrollment, true once the capture is checked in.
    signed_in: bool = False
    signed_in_changed_at: datetime | None = None


class TurnRow(BaseModel):
    """API-owned request; published_sha is the reconciler's."""

    turn_no: int
    instruction: str
    actor: str
    interrupt: bool  # stop the running turn and run this one next
    created_at: datetime
    published_sha: str | None = None
    interrupt_requested_at: datetime | None = None  # API, set once: a bare interrupt of this turn


class TurnRunRow(BaseModel):
    """Ingest-owned: a turn handed to an attempt's runner, and its report once in. Handing a blocked turn out
    again resets this row (report, received_at, started_at) by compare-and-set on its blocked report, and counts `tries`."""

    turn_no: int
    attempt_no: int
    started_at: datetime
    tries: int = 1
    report: TurnReport | None = None
    received_at: datetime | None = None


class TaskRow(BaseModel):
    task_id: str
    run_id: str
    tenant: str
    spec: TaskSpec
    cancel_requested_at: datetime | None  # API, set once. Hard stop
    close_requested_at: datetime | None  # API, set once. Graceful
    phase: TaskPhase
    phase_reason: str
    created_at: datetime
    resume_requested_at: datetime | None = None  # API, the owner's latest resume. Re-runs a blocked turn reported before it


class SteerRow(BaseModel):
    """API inserts; ingest stamps the delivery from the runner's user.message{source: steer}. A re-run of the turn
    in a later attempt is a cold agent that never heard it, so delivery is per attempt."""

    steer_id: str  # the command id
    turn_no: int  # the turn running when the API accepted it; delivered only while that turn runs
    text: str
    actor: str
    created_at: datetime
    delivered_at: datetime | None = None
    delivered_attempt: int | None = None  # the newest attempt it reached


class PermissionRequestRow(BaseModel):
    """Ingest: one per request.opened, closed by request.resolved, stamped with ingest's clock."""

    attempt_no: int
    request_id: str
    kind: Literal["permission", "question"]
    turn_no: int
    title: str
    tool_call_id: str | None = None
    tool_kind: ToolKind | None = None
    rule_prefix: str | None = None
    options: tuple[RequestOption, ...] = ()
    question_schema: dict | None = None
    opened_at: datetime
    deadline: datetime | None = None  # the runner denies it by itself here
    resolved_at: datetime | None = None
    resolution: RequestResolved | None = None


class PermissionAnswerRow(BaseModel):
    """API: a person's answer, one per request (the primary key), so a second answer loses at insert."""

    attempt_no: int
    request_id: str
    answer_id: str  # the command id
    decision: Decision
    option_id: str | None = None
    values: dict | None = None
    reason: str = ""
    actor: str
    created_at: datetime


@dataclass(frozen=True)
class DriverLease:
    actor: str
    until: datetime


@dataclass(frozen=True)
class TaskSnapshot:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]  # ordered by attempt_no
    turns: tuple[TurnRow, ...]  # ordered by turn_no
    turn_runs: tuple[TurnRunRow, ...]  # all attempts, ordered by (attempt_no, turn_no)
    final_report: FinalReport | None  # the latest attempt's
    sandboxes: tuple[SandboxObservation, ...]  # every observed sandbox labelled with this task
    admitted: bool  # from `admit`: may the latest attempt claim a sandbox now
    controller_until: datetime | None = None  # terminal lease; a live controller counts as activity
    last_command_at: datetime | None = None  # the newest accepted live command: answers, steers, settings, control
    requests: tuple[PermissionRequestRow, ...] = ()  # the latest attempt's; waiting on a person pauses the turn clock


# --------------------------------------------------------------------------- actions


@dataclass(frozen=True)
class InsertAttempt:
    ref: AttemptRef
    start_sha: str | None


@dataclass(frozen=True)
class EnsureSandbox:
    """List by label, else claim from the agent's pool; then bind the id (set once)."""

    ref: AttemptRef


@dataclass(frozen=True)
class RecordPhase:
    ref: AttemptRef
    phase: SandboxPhase


@dataclass(frozen=True)
class StartRunner:
    """Mint the grant for the bound sandbox and start the runner daemon through execd. Lock-file idempotent."""

    ref: AttemptRef


@dataclass(frozen=True)
class ProbeRunner:
    ref: AttemptRef


@dataclass(frozen=True)
class RequestClose:
    ref: AttemptRef
    reason: CloseReason


@dataclass(frozen=True)
class Terminate:
    """Set terminate_reason once, then delete the bound sandbox. No FinalReport is waited for."""

    ref: AttemptRef
    reason: TerminateReason


@dataclass(frozen=True)
class Finalize:
    ref: AttemptRef
    outcome: Outcome


@dataclass(frozen=True)
class Publish:
    """Commit one checkpoint onto its parent and push aidlc/<task_id>. Deterministic, so idempotent.
    turn_no None = the attempt's FinalReport."""

    attempt_no: int
    turn_no: int | None
    parent_sha: str | None  # None = the checkpoint's own base_sha


@dataclass(frozen=True)
class DeleteSandbox:
    sandbox_id: str


@dataclass(frozen=True)
class SetTaskPhase:
    phase: TaskPhase
    reason: str = ""


Action = (
    InsertAttempt | EnsureSandbox | RecordPhase | StartRunner | ProbeRunner | RequestClose | Terminate
    | Finalize | Publish | DeleteSandbox | SetTaskPhase
)


# --------------------------------------------------------------------------- admission


@dataclass(frozen=True)
class SeatKey:
    """One person's connection to one vendor plan inside one tenant."""

    tenant: str
    owner: str
    agent: AgentKind


def seat_of(tenant: str, spec: TaskSpec) -> SeatKey | None:
    return SeatKey(tenant, spec.owner, spec.agent.kind) if spec.agent.auth is AuthMode.SUBSCRIPTION else None


@dataclass(frozen=True)
class Waiting:
    """An unbound latest attempt. `seat` and `seat_cap` (max_live_per_owner) only in subscription mode."""

    tenant: str
    task_id: str
    created_at: datetime
    seat: SeatKey | None = None
    seat_cap: int = 0


def admit(
    waiting: Iterable[Waiting], live: Mapping[str, int], quota: Mapping[str, int],
    seat_live: Mapping[SeatKey, int] | None = None,
) -> frozenset[str]:
    """FIFO by attempt creation. An attempt is admitted when its tenant has room under its quota and, in
    subscription mode, its seat has room under max_live_per_owner (Codex: one, the lease). live and seat_live
    count bound attempts without an outcome. A task held back by its seat is skipped, not queued ahead of others."""
    seat_live = seat_live or {}
    admitted: set[str] = set()
    room = {tenant: quota.get(tenant, 0) - live.get(tenant, 0) for tenant in quota}
    seat_room: dict[SeatKey, int] = {}
    for w in sorted(waiting, key=lambda w: w.created_at):
        if room.get(w.tenant, 0) <= 0:
            continue
        if w.seat is not None:
            left = seat_room.setdefault(w.seat, w.seat_cap - seat_live.get(w.seat, 0))
            if left <= 0:
                continue
            seat_room[w.seat] = left - 1
        admitted.add(w.task_id)
        room[w.tenant] -= 1
    return frozenset(admitted)


# --------------------------------------------------------------------------- who may do what


@dataclass(frozen=True)
class Actor:
    """Resolved once at the API boundary from a verified identity. admin = a tenant admin."""

    id: str
    admin: bool = False


class Act(StrEnum):
    CREATE = "create"
    FOLLOW_UP = "follow_up"
    INTERRUPT = "interrupt"
    RESUME = "resume"
    TERMINAL_CONTROL = "terminal_control"
    TERMINAL_VIEW = "terminal_view"
    TAKEOVER = "takeover"  # only ever between the owner's own tabs, since control is the owner's alone
    CLOSE = "close"
    CANCEL = "cancel"
    READ = "read"  # state, events, patch, branch: company work product, events redacted in the sandbox
    REVOKE_SEAT = "revoke_seat"
    READ_AUDIT = "read_audit"  # a seat's credential audit, never values
    ANSWER = "answer"  # answer a permission prompt or a question
    CONFIGURE = "configure"  # switch the live agent's mode or model
    DRIVE = "drive"  # hold the driver lease, which every live command but release needs


class Who(StrEnum):
    OWNER = "owner"
    OWNER_OR_ADMIN = "owner_or_admin"
    TENANT = "tenant"


# A subscription is one person's. Whatever drives the agent with it, or shows a shell that can print it, is
# the owner's alone, admins included. Ending a session does not use the plan.
SUBSCRIPTION_RULES: Mapping[Act, Who] = MappingProxyType({
    Act.CREATE: Who.OWNER,
    Act.FOLLOW_UP: Who.OWNER,
    Act.INTERRUPT: Who.OWNER,
    Act.RESUME: Who.OWNER,
    Act.TERMINAL_CONTROL: Who.OWNER,
    Act.TERMINAL_VIEW: Who.OWNER,
    Act.TAKEOVER: Who.OWNER,
    Act.CLOSE: Who.OWNER_OR_ADMIN,
    Act.CANCEL: Who.OWNER_OR_ADMIN,
    Act.READ: Who.TENANT,
    Act.REVOKE_SEAT: Who.OWNER_OR_ADMIN,
    Act.READ_AUDIT: Who.OWNER_OR_ADMIN,
    Act.ANSWER: Who.OWNER,
    Act.CONFIGURE: Who.OWNER,
    Act.DRIVE: Who.OWNER,
})


@dataclass(frozen=True)
class Denied:
    code: DenialCode
    why: str


def _allowed(owner: str, actor: Actor, act: Act) -> bool:
    who = SUBSCRIPTION_RULES[act]
    is_owner = actor.id == owner and actor.id != APP_ACTOR
    return who is Who.TENANT or is_owner or (who is Who.OWNER_OR_ADMIN and actor.admin)


def authorize(spec: TaskSpec, actor: Actor, act: Act) -> Denied | None:
    """The one owner check on a task: the API calls it, and attach again when it redeems a ticket.
    The caller has already scoped the actor to the task's tenant. Gateway-mode tasks keep today's rules."""
    if spec.agent.auth is AuthMode.GATEWAY or _allowed(spec.owner, actor, act):
        return None
    return Denied("not_owner", f"this session runs on {spec.owner}'s {spec.agent.kind.value} plan")


def authorize_seat(seat: SeatKey, actor: Actor, act: Act) -> Denied | None:
    """Revoke and audit: the owner for their own seat, a tenant admin for any seat."""
    if _allowed(seat.owner, actor, act):
        return None
    return Denied("not_owner", f"this is {seat.owner}'s {seat.agent.value} seat")


# --------------------------------------------------------------------------- turns and checkpoints


def _finishes(r: TurnRunRow) -> bool:
    """An `infra` report does not finish a turn: the runner exits INFRA after sending it, and the next
    attempt runs the turn again. A `blocked` one does not either: the same attempt runs it again later."""
    return r.report is not None and r.report.status not in ("infra", "blocked")


def is_blocked(r: TurnRunRow) -> bool:
    return r.report is not None and r.report.status == "blocked"


def done_turns(s: TaskSnapshot) -> dict[int, TurnRunRow]:
    """turn_no -> the run whose report finished it."""
    return {r.turn_no: r for r in s.turn_runs if _finishes(r)}


def blocked_run(attempt_no: int, runs: Iterable[TurnRunRow]) -> TurnRunRow | None:
    """The attempt's blocked run. At most one: a blocked turn holds the queue (I3)."""
    return next((r for r in runs if r.attempt_no == attempt_no and is_blocked(r)), None)


def unblocked(run: TurnRunRow, now: datetime, resume_requested_at: datetime | None) -> bool:
    """A resume newer than the blocked report, or a reset time the vendor gave that has passed."""
    assert run.report is not None and run.report.blocker is not None
    if resume_requested_at is not None and run.received_at is not None and resume_requested_at > run.received_at:
        return True
    resets_at = run.report.blocker.resets_at
    return resets_at is not None and now >= resets_at


def task_blocker(s: TaskSnapshot) -> Blocker | None:
    """What the owner must act on, for the task view, so callers never parse phase_reason."""
    return blocker_of(s.attempts[-1].close_reason if s.attempts else None, s.turn_runs)


def blocker_of(latest_close: CloseReason | None, runs: Iterable[TurnRunRow]) -> Blocker | None:
    """task_blocker over the latest attempt's close reason and every run, so the read side needs no snapshot."""
    if latest_close is CloseReason.SIGNIN_TIMEOUT:
        return Blocker(kind="credential_required", detail="nobody signed in within signin_timeout_s")
    newest = {r.turn_no: r for r in sorted(runs, key=lambda r: r.attempt_no)}  # the latest attempt's run wins
    return next((r.report.blocker for _, r in sorted(newest.items()) if is_blocked(r)), None)


def awaiting_credential(s: TaskSnapshot, latest: AttemptRow) -> bool:
    """A subscription runner is ready and says there is no usable sign-in right now."""
    return s.task.spec.agent.auth is AuthMode.SUBSCRIPTION and latest.runner_ready_at is not None and not latest.signed_in


def signin_overdue(s: TaskSnapshot, latest: AttemptRow, now: datetime) -> bool:
    if not awaiting_credential(s, latest):
        return False
    since = max(t for t in (latest.runner_ready_at, latest.signed_in_changed_at) if t is not None)
    return since + timedelta(seconds=s.task.spec.limits.signin_timeout_s) < now


def outstanding_run(s: TaskSnapshot) -> TurnRunRow | None:
    """The latest attempt's handed-out turn without a report. At most one: turns run one at a time."""
    if not s.attempts:
        return None
    n = s.attempts[-1].ref.attempt_no
    return next((r for r in s.turn_runs if r.attempt_no == n and r.report is None), None)


def pending_turns(s: TaskSnapshot) -> list[TurnRow]:
    """Turns not done and not outstanding, in order."""
    done = done_turns(s)
    running = outstanding_run(s)
    return [t for t in s.turns if t.turn_no not in done and (running is None or t.turn_no != running.turn_no)]


@dataclass(frozen=True)
class _Checkpoint:
    attempt_no: int
    turn_no: int | None
    report: Checkpoint
    published_sha: str | None


def _checkpoints(s: TaskSnapshot) -> list[_Checkpoint]:
    """Every publishable checkpoint, in commit order. Interactive: each succeeded turn, then the latest
    attempt's closed FinalReport. Batch: turn 1, only if it succeeded. An enrollment publishes nothing."""
    if s.task.spec.purpose is Purpose.ENROLL:
        return []
    done = done_turns(s)
    published = {t.turn_no: t.published_sha for t in s.turns}
    out = [
        _Checkpoint(run.attempt_no, n, run.report, published.get(n))
        for n, run in sorted(done.items())
        if run.report.status == "succeeded" and (s.task.spec.interactive or n == 1)
    ]
    final, latest = s.final_report, (s.attempts[-1] if s.attempts else None)
    if s.task.spec.interactive and latest is not None and final is not None and final.digest.status == "closed":
        out.append(_Checkpoint(latest.ref.attempt_no, None, final, latest.final_published_sha))
    return out


def publish_queue(s: TaskSnapshot) -> list[Publish]:
    """Unpublished checkpoints in order, each chained on the previous one's sha. `decide` takes only
    the first, because its parent must be published before the next can name it."""
    out: list[Publish] = []
    parent: str | None = None
    for cp in _checkpoints(s):
        if cp.published_sha is None:
            out.append(Publish(cp.attempt_no, cp.turn_no, parent))
            parent = None  # unknown until this one is pushed
        else:
            parent = cp.published_sha
    return out


def head_sha(s: TaskSnapshot) -> str | None:
    """The latest published checkpoint: what the next attempt clones."""
    shas = [cp.published_sha for cp in _checkpoints(s) if cp.published_sha]
    return shas[-1] if shas else None


def close_phase(s: TaskSnapshot, why: str = "") -> tuple[TaskPhase, str]:
    """Terminal phase of a closed session. Interactive: succeeded. Batch: turn 1 decides. An enrollment
    succeeds once its capture is checked in. A sign-in timeout fails, whatever the mode."""
    latest = s.attempts[-1] if s.attempts else None
    if latest is not None and latest.close_reason is CloseReason.SIGNIN_TIMEOUT:
        return TaskPhase.FAILED, "credential_required: nobody signed in within signin_timeout_s"
    if s.task.spec.purpose is Purpose.ENROLL:
        if latest is not None and latest.signed_in:
            return TaskPhase.SUCCEEDED, "enrolled"
        return TaskPhase.FAILED, "closed before a credential was captured"
    reason = why or (f"closed: {latest.close_reason.value}" if latest and latest.close_reason else "closed")
    if s.task.spec.interactive:
        return TaskPhase.SUCCEEDED, reason
    first = done_turns(s).get(1)
    if first is None:
        if (blocker := task_blocker(s)) is not None:
            return TaskPhase.FAILED, f"blocked: {blocker.kind}"
        return TaskPhase.FAILED, "closed before turn 1 finished"
    report = first.report
    assert report is not None
    if report.status == "succeeded":
        return TaskPhase.SUCCEEDED, ""
    if report.status in ("timed_out", "interrupted"):
        return TaskPhase.TIMED_OUT, report.reason or report.status
    return TaskPhase.FAILED, f"{report.status}: {report.reason}" if report.reason else report.status


# --------------------------------------------------------------------------- pure decisions


def strays(s: TaskSnapshot) -> list[DeleteSandbox]:
    """Labelled sandboxes that must not exist. Race-free because the bind is a set-once CAS.

    Keep only the latest attempt's sandboxes while it has no outcome: its bound one, or, while it is
    unbound, every candidate (EnsureSandbox binds the oldest). Delete everything else. A stray never
    received a grant (grants are minted after the bind), so it ran nothing of ours.
    """
    latest = s.attempts[-1] if s.attempts else None

    def keep(o: SandboxObservation) -> bool:
        if s.task.phase.terminal or latest is None or latest.outcome is not None or o.ref != latest.ref:
            return False
        return latest.sandbox_id is None or o.sandbox_id == latest.sandbox_id

    return [DeleteSandbox(o.sandbox_id) for o in s.sandboxes if o.phase in LIVE_SANDBOX and not keep(o)]


def classify_attempt(a: AttemptRow, obs: SandboxObservation | None, final: FinalReport | None, now: datetime) -> Outcome | None:
    """A bound attempt's outcome, or None while it is live. First match wins."""
    if final is not None:
        if final.digest.status == "closed":
            return Outcome(kind=OutcomeKind.CLOSED)
        return Outcome(kind=OutcomeKind.INFRA_FAILED, reason=final.digest.reason or final.digest.status)
    live = obs is not None and obs.phase in LIVE_SANDBOX
    if a.terminate_reason is not None and not live:
        return Outcome(kind=_TERMINATED_AS[a.terminate_reason][0], reason=_TERMINATED_AS[a.terminate_reason][1])
    if a.runner_exit_code is not None:
        return Outcome(kind=OutcomeKind.INFRA_FAILED, reason=f"runner exited {a.runner_exit_code} without a final report")
    if obs is not None and obs.phase is SandboxPhase.FAILED:
        return Outcome(kind=OutcomeKind.INFRA_FAILED, reason="sandbox failed")
    if obs is None or obs.phase is SandboxPhase.GONE:
        if a.phase is not None or (a.bound_at is not None and a.bound_at + LIST_LAG_GRACE < now):
            return Outcome(kind=OutcomeKind.LOST, reason="sandbox vanished without a terminate request")
    return None


_TERMINATED_AS = {
    TerminateReason.CANCELLED: (OutcomeKind.CANCELLED, "cancel requested"),
    TerminateReason.TURN_DEADLINE: (OutcomeKind.TIMED_OUT, "turn exceeded turn_timeout_s"),
    TerminateReason.SESSION_DEADLINE: (OutcomeKind.TIMED_OUT, "session exceeded session_timeout_s"),
    TerminateReason.ORPHAN: (OutcomeKind.CANCELLED, "sandbox outlived its terminal task"),
}


def decide(s: TaskSnapshot, now: datetime) -> list[Action]:
    """The whole lifecycle. Idempotent: on the same snapshot, a second run's actions are no-ops.

    Invariants:
      I1 at most one bound attempt without an outcome per task (also a unique index), and only a bound
         sandbox ever holds a grant. Duplicates from a lost create response are inert and reaped.
      I2 a terminal task phase never changes; terminal tasks only get sandbox deletes.
      I3 turns run strictly in turn_no order, one at a time per task (directives_for).
      I4 SUCCEEDED only after every publishable checkpoint is published, in order.
      I5 cancel is hard and publishes nothing further; close is graceful and publishes the final snapshot.
    """
    task = s.task
    latest = s.attempts[-1] if s.attempts else None
    reap: list[Action] = list(strays(s))
    if task.phase.terminal:
        return reap
    if latest is None:
        if task.cancel_requested_at is not None:
            return [SetTaskPhase(TaskPhase.CANCELLED, "cancelled before start")]
        return [InsertAttempt(AttemptRef(task.task_id, 1), None), *_mirror(task, TaskPhase.QUEUED)]
    if latest.outcome is not None:
        return [*reap, *_after_attempt(s, latest, latest.outcome)]

    cancelled = task.cancel_requested_at is not None
    if latest.sandbox_id is None:
        if cancelled:
            out = Outcome(kind=OutcomeKind.CANCELLED, reason="cancelled while queued")
            return [*reap, Finalize(latest.ref, out), *_after_attempt(s, latest, out)]
        if now - latest.created_at > timedelta(seconds=task.spec.limits.queue_timeout_s):
            out = Outcome(kind=OutcomeKind.QUEUE_TIMEOUT, reason="no sandbox within queue_timeout_s")
            return [*reap, Finalize(latest.ref, out), *_after_attempt(s, latest, out)]
        claim: list[Action] = [EnsureSandbox(latest.ref)] if s.admitted else []
        return [*reap, *claim, *_mirror(task, TaskPhase.QUEUED)]

    obs = next((o for o in s.sandboxes if o.sandbox_id == latest.sandbox_id), None)
    record: list[Action] = [RecordPhase(latest.ref, obs.phase)] if obs is not None and obs.phase != latest.phase else []
    limits = task.spec.limits
    running = outstanding_run(s)
    session_end = task.created_at + timedelta(seconds=limits.session_timeout_s)

    want = latest.terminate_reason
    if want is None and cancelled:
        want = TerminateReason.CANCELLED
    if want is None and running is not None and turn_deadline(running, s.requests, limits.turn_timeout_s, now) + TURN_GRACE < now:
        want = TerminateReason.TURN_DEADLINE
    if want is None and session_end + CLOSE_GRACE < now:
        want = TerminateReason.SESSION_DEADLINE
    if want is None and latest.closed_at is not None and latest.closed_at + CLOSE_GRACE < now and s.final_report is None:
        want = TerminateReason.SESSION_DEADLINE
    live = obs is None or obs.phase in LIVE_SANDBOX  # unseen right after the bind counts as live
    if want is not None and live and (obs is not None or latest.terminate_reason is None):
        return [*reap, *record, Terminate(latest.ref, want)]

    outcome = classify_attempt(latest, obs, s.final_report, now)
    if outcome is not None:
        return [*reap, *record, Finalize(latest.ref, outcome), *_after_attempt(s, latest, outcome)]

    acts: list[Action] = [*reap, *record]
    if latest.runner_started_at is None:
        if obs is not None and obs.phase is SandboxPhase.RUNNING:
            acts.append(StartRunner(latest.ref))
        return [*acts, *_mirror(task, TaskPhase.STARTING)]
    heard = latest.runner_seen_at or latest.runner_started_at
    if heard + HEARTBEAT_STALE < now and latest.runner_exit_code is None:
        acts.append(ProbeRunner(latest.ref))

    acts.extend(publish_queue(s)[:1])

    blocked = blocked_run(latest.ref.attempt_no, s.turn_runs)
    held = blocked is not None and not unblocked(blocked, now, task.resume_requested_at)
    pending = [] if held else pending_turns(s)  # turns behind a held block wait (I3)
    closing = latest.close_reason is not None
    if not closing:
        why = _close_why(s, latest, running, pending, session_end, now)
        # A graceful close waits for the running turn. A deadline interrupts it (directives_for does that).
        if why is not None and (running is None or why is CloseReason.DEADLINE):
            acts.append(RequestClose(latest.ref, why))
            closing = True
    if closing:
        phase = TaskPhase.CLOSING
    elif running is None and awaiting_credential(s, latest):
        phase = TaskPhase.AWAITING_CREDENTIAL
    elif running is None and held:
        phase = TaskPhase.BLOCKED
    elif running is not None or pending:
        phase = TaskPhase.WORKING
    else:
        phase = TaskPhase.IDLE if latest.runner_ready_at is not None else TaskPhase.STARTING
    return [*acts, *_mirror(task, phase)]


def _close_why(
    s: TaskSnapshot, latest: AttemptRow, running: TurnRunRow | None, pending: list[TurnRow], session_end: datetime, now: datetime
) -> CloseReason | None:
    task = s.task
    if task.close_requested_at is not None:
        return CloseReason.USER
    if not task.spec.interactive and 1 in done_turns(s):
        return CloseReason.BATCH_DONE
    if running is None and signin_overdue(s, latest, now):
        return CloseReason.SIGNIN_TIMEOUT
    if session_end < now:
        return CloseReason.DEADLINE
    idle = running is None and not pending and latest.runner_ready_at is not None and not awaiting_credential(s, latest)
    if task.spec.interactive and idle:
        if last_activity(s, latest) + timedelta(seconds=task.spec.limits.idle_timeout_s) < now:
            return CloseReason.IDLE
    return None


def last_activity(s: TaskSnapshot, latest: AttemptRow) -> datetime:
    """Idle clock: the newest of a turn request, a turn report, the runner becoming ready, a terminal controller, a
    live command, and a blocked turn's reset time, which may lie in the future: waiting for a limit to reset is not
    idling. The driver lease is not activity: any open socket of its holder renews it, so a forgotten tab would keep
    the session up until session_timeout_s. last_command_at is what the person did."""
    times = [t.created_at for t in s.turns]
    times += [r.received_at for r in s.turn_runs if r.received_at is not None]
    times += [x for x in (latest.runner_ready_at, s.controller_until, s.last_command_at) if x is not None]
    if (blocked := blocked_run(latest.ref.attempt_no, s.turn_runs)) is not None and blocked.report.blocker.resets_at:
        times.append(blocked.report.blocker.resets_at)
    return max(times, default=latest.created_at)


def _mirror(task: TaskRow, phase: TaskPhase) -> list[Action]:
    return [] if task.phase is phase else [SetTaskPhase(phase)]


def _after_attempt(s: TaskSnapshot, latest: AttemptRow, outcome: Outcome) -> list[Action]:
    task = s.task
    cancelled = task.cancel_requested_at is not None
    tidy: list[Action] = []
    if latest.sandbox_id is not None and not task.phase.terminal:
        obs = next((o for o in s.sandboxes if o.sandbox_id == latest.sandbox_id), None)
        if obs is not None and obs.phase in LIVE_SANDBOX:
            tidy.append(DeleteSandbox(latest.sandbox_id))
    if not cancelled and (pub := publish_queue(s)):
        return [*tidy, pub[0], *_mirror(task, TaskPhase.CLOSING)]
    reason = f"{outcome.kind.value}: {outcome.reason}" if outcome.reason else outcome.kind.value
    closing = task.close_requested_at is not None or latest.close_reason is not None
    if outcome.kind is OutcomeKind.CLOSED:
        return [*tidy, SetTaskPhase(*close_phase(s))]
    if outcome.kind.retryable:
        if cancelled:
            return [*tidy, SetTaskPhase(TaskPhase.CANCELLED, reason)]
        if closing:
            return [*tidy, SetTaskPhase(*close_phase(s, f"closed; last attempt {reason}"))]
        if latest.ref.attempt_no < task.spec.attempts_allowed:
            nxt = AttemptRef(task.task_id, latest.ref.attempt_no + 1)
            return [*tidy, InsertAttempt(nxt, head_sha(s)), SetTaskPhase(TaskPhase.QUEUED, f"retrying after {reason}")]
        return [*tidy, SetTaskPhase(TaskPhase.FAILED, reason)]
    if outcome.kind is OutcomeKind.CANCELLED:
        return [*tidy, SetTaskPhase(TaskPhase.CANCELLED, reason)]
    return [*tidy, SetTaskPhase(TaskPhase.TIMED_OUT, reason)]


@dataclass(frozen=True)
class Handout:
    """What ingest records with a RunTurn. retry=False inserts the turn_run row; retry=True resets the
    attempt's blocked row by compare-and-set on its blocked report and counts tries + 1."""

    turn_no: int
    retry: bool = False


@dataclass(frozen=True)
class AttemptView:
    """Everything directives_for reads about one attempt, loaded in one transaction by the runner's link."""

    spec: TaskSpec
    attempt: AttemptRow
    turns: tuple[TurnRow, ...]
    runs: tuple[TurnRunRow, ...]  # every attempt's
    resume_requested_at: datetime | None
    settings: LiveSettings  # task.settings
    settings_rev: int = 0
    rules: tuple[AllowRule, ...] = ()  # the task's
    steers: tuple[SteerRow, ...] = ()  # the task's
    requests: tuple[PermissionRequestRow, ...] = ()  # this attempt's
    answers: tuple[PermissionAnswerRow, ...] = ()  # this attempt's


def directives_for(view: AttemptView, current: int | None, *, now: datetime) -> tuple[DirectiveSet, Handout | None]:
    """The attempt's whole desired state, and the hand-out ingest must record (if any).

    `current` is the turn the runner says it is running (None = none). A projection of rows, never a policy of its
    own: close and deadlines are decided by `decide`. The set carries the desired settings, every allow rule, the
    answers to this attempt's open requests, the undelivered steers for the running turn, and the turn slot:
    Interrupt, RunTurn or Close, or None (wait). A subscription attempt that is not signed in gets no new turn;
    one it already runs is still re-sent.
    """
    n = view.attempt.ref.attempt_no
    turn, handout = _turn_directive(view, current, now)
    running = next((r for r in view.runs if r.attempt_no == n and r.report is None), None)
    open_ids = {r.request_id for r in view.requests if r.attempt_no == n and r.resolved_at is None}
    answers = tuple(
        Answer(answer_id=a.answer_id, request_id=a.request_id, decision=a.decision, option_id=a.option_id,
               values=a.values, reason=a.reason, actor=a.actor)
        for a in view.answers if a.attempt_no == n and a.request_id in open_ids
    )
    steers = tuple(
        Steer(steer_id=s.steer_id, turn_no=s.turn_no, text=s.text, actor=s.actor)
        for s in sorted(view.steers, key=lambda s: s.created_at)
        if running is not None and s.turn_no == running.turn_no and (s.delivered_attempt or 0) < n
    )
    dset = DirectiveSet(settings=ApplySettings(rev=view.settings_rev, settings=view.settings), rules=view.rules,
                        answers=answers, steers=steers, turn=turn)
    return dset, handout


def _turn_directive(view: AttemptView, current: int | None, now: datetime) -> tuple[TurnDirective | None, Handout | None]:
    spec, attempt, turns, runs = view.spec, view.attempt, view.turns, view.runs
    done = {r.turn_no for r in runs if _finishes(r)}
    mine = [r for r in runs if r.attempt_no == attempt.ref.attempt_no]
    running = next((r for r in mine if r.report is None), None)
    if running is not None:
        turn = next(t for t in turns if t.turn_no == running.turn_no)
        if current != running.turn_no:
            # The runner lost it, or never took it: the link keeps only the newest set, so a RunTurn followed at
            # once by an Interrupt reaches it as the Interrupt alone. Hand it out again; the stop follows once it runs.
            return _run(spec, turn, turns, runs, mine), None
        later_interrupt = any(t.interrupt and t.turn_no > running.turn_no for t in turns)
        if attempt.close_reason is CloseReason.DEADLINE or later_interrupt or turn.interrupt_requested_at is not None:
            return Interrupt(turn_no=running.turn_no), None
        return None, None
    if attempt.close_reason is not None:
        return Close(reason=attempt.close_reason.value), None
    if spec.agent.auth is AuthMode.SUBSCRIPTION and not attempt.signed_in:
        return None, None
    if (blocked := blocked_run(attempt.ref.attempt_no, mine)) is not None:
        if not unblocked(blocked, now, view.resume_requested_at):
            return None, None
        turn = next(t for t in turns if t.turn_no == blocked.turn_no)
        return _run(spec, turn, turns, runs, mine), Handout(turn.turn_no, retry=True)
    handed = {r.turn_no for r in mine}
    nxt = next((t for t in turns if t.turn_no not in done and t.turn_no not in handed), None)
    if nxt is None:
        return None, None
    return _run(spec, nxt, turns, runs, mine), Handout(nxt.turn_no)


def _run(spec: TaskSpec, turn: TurnRow, turns: tuple[TurnRow, ...], runs: tuple[TurnRunRow, ...], mine: list[TurnRunRow]) -> RunTurn:
    """History briefs go only to an attempt's first turn after a retry: the agent's own session died."""
    history: tuple[TurnBrief, ...] = ()
    if not [r for r in mine if r.turn_no != turn.turn_no]:
        by_no = {t.turn_no: t for t in turns}
        history = tuple(
            TurnBrief(turn_no=r.turn_no, instruction=by_no[r.turn_no].instruction, summary=r.report.summary)
            for r in sorted(runs, key=lambda r: r.turn_no)
            if _finishes(r) and r.turn_no < turn.turn_no
        )
    return RunTurn(turn_no=turn.turn_no, instruction=turn.instruction, timeout_s=spec.limits.turn_timeout_s,
                   actor=turn.actor, history=history)


def accepts_follow_up(spec: TaskSpec, phase: TaskPhase, cancel_requested: bool, close_requested: bool, closing: bool) -> str | None:
    """Why the API refuses a follow-up turn, or None. Checked under the task row lock."""
    if spec.purpose is Purpose.ENROLL:
        return "an enrollment takes no turns"
    if not spec.interactive:
        return "batch tasks take no follow-up turns"
    if phase.terminal:
        return f"task is {phase.value}"
    if cancel_requested or close_requested or closing:
        return "session is closing"
    return None


def grant_ttl_s(spec: TaskSpec) -> int:
    """Seconds from StartRunner until the grant expires: the session deadline plus slack."""
    return spec.limits.session_timeout_s + int(CLOSE_GRACE.total_seconds()) + 600


# --------------------------------------------------------------------------- live sessions


def live_policy(spec: TaskSpec) -> LivePolicy | None:
    """RunnerInput.live, its mode resolved. None = the turn-by-turn CLI path: an enrollment, or an agent whose plan
    keeps the CLI (subscription Claude)."""
    if spec.purpose is Purpose.ENROLL or spec.agent.live_caps is None:
        return None
    return LivePolicy(mode=initial_settings(spec).mode, permission_timeout_s=spec.live.permission_timeout_s)


def initial_settings(spec: TaskSpec) -> LiveSettings:
    """task.settings at creation. Batch is auto, always: TaskSpec refuses anything else."""
    return LiveSettings(mode=spec.live.mode or ("ask" if spec.interactive else "auto"), model=spec.agent.model)


def turn_deadline(run: TurnRunRow, requests: Iterable[PermissionRequestRow], turn_timeout_s: int, now: datetime) -> datetime:
    """The run's soft deadline. Its clock stops while the agent waits on a person: each of the run's requests adds
    its wait, an open one up to now, none past its own deadline (the runner denies it there), and none before the
    run started (an earlier try of a blocked turn). Overlapping waits count once."""
    spans = sorted(
        (max(r.opened_at, run.started_at), min(t for t in (r.resolved_at or now, r.deadline) if t is not None))
        for r in requests
        if (r.attempt_no, r.turn_no) == (run.attempt_no, run.turn_no)
    )
    paused, until = timedelta(), run.started_at
    for start, end in spans:
        start = max(start, until)
        if end > start:
            paused += end - start
            until = end
    return run.started_at + timedelta(seconds=turn_timeout_s) + paused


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
    return "missed" if any(r.turn_no == steer.turn_no and _finishes(r) for r in runs) else "pending"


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


# --------------------------------------------------------------------------- read-side views


def derive_run_state(task_phases: list[TaskPhase]) -> str:
    """'running' if any non-terminal; 'succeeded' if all succeeded; 'cancelled' if all cancelled;
    'failed' if none succeeded; else 'partial'."""
    if any(not phase.terminal for phase in task_phases):
        return "running"
    if all(phase is TaskPhase.SUCCEEDED for phase in task_phases):
        return "succeeded"
    if all(phase is TaskPhase.CANCELLED for phase in task_phases):
        return "cancelled"
    if not any(phase is TaskPhase.SUCCEEDED for phase in task_phases):
        return "failed"
    return "partial"
