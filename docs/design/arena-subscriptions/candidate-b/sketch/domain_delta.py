"""Delta to src/aidlc/dispatch/domain.py. Pure: no I/O. Same conventions as the file it patches.

What changes in the lifecycle, in one place:
  * a task has an owner, and `authorize` is the only function that says who may do what to it;
  * a runner reports `signed_in`; while it is False on a subscription task, no turn is handed out
    (phase AWAITING_CREDENTIAL). The same predicate covers Claude's first sign-in and every vendor's
    mid-session expiry, so there is one waiting state, not two;
  * `admit` also queues by (owner, agent) so a Codex baton never has two holders;
  * a turn can end `blocked`; in a batch task that makes the task BLOCKED (terminal, owner must act).
Enrollment is `Purpose.ENROLL`: the same Task, Attempt, sandbox, terminal and reconciler, with a spec that
has no repo and no turn.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

from aidlc.contracts import AgentKind, ContextFile, RepoRef
from aidlc.dispatch.domain import (  # noqa: F401  (UNCHANGED names the delta builds on)
    CLOSE_GRACE, AttemptRow, CloseReason as _CloseReason, Directive, Limits as _Limits, TaskPhase as _TaskPhase,
    TaskRow, TaskSnapshot, TurnRow, TurnRunRow, Wait,
)

from .contracts_delta import SUBSCRIPTIONS, AgentSpec, AuthMode, Storage

# --------------------------------------------------------------------------- spec


class Purpose(StrEnum):
    WORK = "work"  # an agent turn per instruction, today's behaviour
    ENROLL = "enroll"  # the owner runs the vendor's own login at the terminal; the runner captures and checks in the result


class Limits(_Limits):  # CHANGED: + signin_timeout_s
    signin_timeout_s: int = Field(900, ge=60, le=3600)  # waiting for the owner to sign in, from when the sandbox is ready


class TaskSpec(BaseModel):
    """CHANGED fields only; the rest as today. `owner` is stamped by the API from the request's actor, never read from the body."""

    model_config = ConfigDict(frozen=True)
    owner: str = Field("app", min_length=1, max_length=200)  # NEW. "app" = a service run, which can never use a subscription
    purpose: Purpose = Purpose.WORK  # NEW
    repo: RepoRef | None = None  # CHANGED: None only for ENROLL
    agent: AgentSpec = AgentSpec()
    interactive: bool = False
    max_attempts: int | None = Field(None, ge=1, le=5)  # CHANGED: None = 2, or 1 for an unstored vendor (see attempts_allowed)
    context: tuple[ContextFile, ...] = ()
    # key, instruction, verify_commands, limits: UNCHANGED

    @model_validator(mode="after")
    def _subscription_rules(self) -> "TaskSpec":
        if self.purpose is Purpose.WORK and self.repo is None:
            raise ValueError("repo is required")
        if self.agent.auth is AuthMode.GATEWAY:
            if self.purpose is Purpose.ENROLL:
                raise ValueError("only a subscription can be enrolled")
            return self
        sub = SUBSCRIPTIONS[self.agent.kind]
        if self.owner == "app":
            raise ValueError("a subscription runs for a person: pass the requesting user as actor")
        if self.purpose is Purpose.ENROLL and (sub.connect.value != "enroll" or self.repo is not None or not self.interactive):
            raise ValueError(f"{self.agent.kind.value} is connected by {sub.connect.value}")
        if not sub.batch_allowed and not self.interactive:
            raise ValueError(f"{self.agent.kind.value} on a subscription is interactive only: nothing is stored to run unattended")
        if sub.storage is Storage.NONE and (self.max_attempts or 1) != 1:
            raise ValueError("a retried attempt would need a new sign-in: the owner decides, not the reconciler")
        return self

    @property
    def attempts_allowed(self) -> int:
        """What `decide` compares attempt_no with (replaces spec.max_attempts)."""
        unstored = self.agent.auth is AuthMode.SUBSCRIPTION and SUBSCRIPTIONS[self.agent.kind].storage is Storage.NONE
        return 1 if unstored else (self.max_attempts or 2)


# --------------------------------------------------------------------------- phases and reasons


class TaskPhase(StrEnum):
    """CHANGED: two members. Everything else as today."""

    QUEUED = "queued"
    STARTING = "starting"
    AWAITING_CREDENTIAL = "awaiting_credential"  # NEW, non-terminal: sandbox up, runner ready, no usable vendor sign-in
    WORKING = "working"
    IDLE = "idle"
    CLOSING = "closing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"  # NEW, terminal: a batch turn ended `blocked` or sign-in never happened; the owner must act


class CloseReason(StrEnum):
    USER = "user"
    IDLE = "idle"
    DEADLINE = "deadline"
    BATCH_DONE = "batch_done"
    SIGNIN_TIMEOUT = "signin_timeout"  # NEW


# AttemptRow (CHANGED): + signed_in: bool, signed_in_changed_at: datetime | None. Both ingest-owned (set from the poll).


# --------------------------------------------------------------------------- who may do what


@dataclass(frozen=True)
class Actor:
    id: str
    admin: bool = False  # a tenant admin, as asserted by the app and (in prod) proven by a verified token


class Act(StrEnum):
    SEND_TURN = "send_turn"
    TERMINAL_CONTROL = "terminal_control"
    TERMINAL_VIEW = "terminal_view"
    CLOSE = "close"
    CANCEL = "cancel"
    READ = "read"  # state, events, patch, branch: work product, not the credential


@dataclass(frozen=True)
class Denied:
    code: str
    why: str


# One table is the rule. A subscription is one person's: nothing that makes the agent (or a shell) act with it
# is available to anyone else, not to teammates and not to tenant admins. Ending a session is not using the plan.
OWNER_ONLY = frozenset({Act.SEND_TURN, Act.TERMINAL_CONTROL, Act.TERMINAL_VIEW})
OWNER_OR_ADMIN = frozenset({Act.CLOSE, Act.CANCEL})


def authorize(spec: TaskSpec, actor: Actor, act: Act) -> Denied | None:
    """The only owner check in the system. dispatch-api calls it before send_turn, terminal tickets, close and
    cancel; nothing downstream re-derives it. Gateway-mode tasks keep today's rule (any actor of the tenant)."""
    if spec.agent.auth is AuthMode.GATEWAY or act not in OWNER_ONLY | OWNER_OR_ADMIN:
        return None
    if actor.id == spec.owner or (act in OWNER_OR_ADMIN and actor.admin):
        return None
    return Denied("not_owner", f"this session runs on {spec.owner}'s {spec.agent.kind.value} plan")


# --------------------------------------------------------------------------- admission by seat


@dataclass(frozen=True)
class SeatKey:
    tenant: str
    owner: str
    agent: AgentKind


def seat_key(tenant: str, spec: TaskSpec) -> SeatKey | None:
    return SeatKey(tenant, spec.owner, spec.agent.kind) if spec.agent.auth is AuthMode.SUBSCRIPTION else None


@dataclass(frozen=True)
class Waiting:
    tenant: str
    task_id: str
    created_at: datetime
    seat: SeatKey | None


def admit(
    waiting: Iterable[Waiting], live: Mapping[str, int], quota: Mapping[str, int],
    seat_live: Mapping[SeatKey, int],
) -> frozenset[str]:
    """CHANGED: FIFO per tenant within quota (as today) and, for subscription tasks, within the seat's
    `max_live_per_owner` (Codex = 1, the one-job-at-a-time rule). A task held back by its seat does not block
    others: it is skipped, not queued ahead of them. Caps come from SUBSCRIPTIONS, not from a parameter."""
    raise NotImplementedError("sorted by created_at; room[tenant] and room[seat]; admit when both > 0, decrement both")


# --------------------------------------------------------------------------- lifecycle


def awaiting_credential(s: TaskSnapshot, latest: AttemptRow) -> bool:
    """Subscription task, runner ready, and the runner says there is no usable sign-in right now."""
    return (
        s.task.spec.agent.auth is AuthMode.SUBSCRIPTION
        and latest.runner_ready_at is not None
        and not latest.signed_in
    )


def signin_overdue(s: TaskSnapshot, latest: AttemptRow, now: datetime) -> bool:
    since = latest.signed_in_changed_at or latest.runner_ready_at
    return awaiting_credential(s, latest) and since is not None and since + timedelta(seconds=s.task.spec.limits.signin_timeout_s) < now


# decide(s, now) (CHANGED, three edits; the rest is as today):
#   1. in _close_why, before the idle rule:
#        if signin_overdue(s, latest, now): return CloseReason.SIGNIN_TIMEOUT
#      and the idle rule is skipped while awaiting_credential (the person is being waited for, not idle).
#   2. the phase mirror: `if awaiting_credential(s, latest): phase = TaskPhase.AWAITING_CREDENTIAL`
#      (after CLOSING, before WORKING). A turn already running keeps its phase until it reports.
#   3. _checkpoints(s) returns [] for Purpose.ENROLL: an enrollment publishes nothing.
# An ENROLL runner ends itself: it checks the credential in, PUTs FinalReport(digest closed) and exits 0,
# which classify_attempt already turns into OutcomeKind.CLOSED -> close_phase -> SUCCEEDED.


def close_phase(s: TaskSnapshot, why: str = "") -> tuple[TaskPhase, str]:
    """CHANGED: three extra cases ahead of today's body."""
    latest = s.attempts[-1] if s.attempts else None
    if latest is not None and latest.close_reason is CloseReason.SIGNIN_TIMEOUT:
        return TaskPhase.BLOCKED, "credential_required: nobody signed in within signin_timeout_s"
    if s.task.spec.purpose is Purpose.ENROLL:
        enrolled = s.final_report is not None and s.final_report.digest.reason == "enrolled"  # the runner's own word
        return (TaskPhase.SUCCEEDED, "") if enrolled else (TaskPhase.FAILED, "enrollment closed before a credential was captured")
    first = next((r for r in s.turn_runs if r.turn_no == 1 and r.report is not None), None)
    if not s.task.spec.interactive and first is not None and first.report.status == "blocked":
        return TaskPhase.BLOCKED, first.report.blocker.kind if first.report.blocker else "blocked"
    raise NotImplementedError("then today's body: interactive -> SUCCEEDED, batch -> turn 1 decides")


def directive_for(
    spec: TaskSpec, attempt: AttemptRow, turns: tuple[TurnRow, ...], runs: tuple[TurnRunRow, ...], current: int | None,
) -> tuple[Directive, TurnRow | None]:
    """CHANGED: one guard. Interrupt and Close are answered as today; a *new* RunTurn is not handed out while
    a subscription attempt reports it is not signed in. A turn already handed out is still re-sent after a runner restart."""
    if spec.agent.auth is AuthMode.SUBSCRIPTION and not attempt.signed_in and not any(
        r.attempt_no == attempt.ref.attempt_no and r.report is None for r in runs
    ) and attempt.close_reason is None:
        return Wait(), None
    raise NotImplementedError("today's body")
