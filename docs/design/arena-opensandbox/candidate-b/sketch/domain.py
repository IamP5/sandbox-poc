"""Domain core: types and pure functions. No I/O, no Kubernetes, no SQL, no OpenSandbox.

The task IS the session. A task owns an ordered list of turns (units of agent work and of publish) and, over its
life, a sequence of sandboxes (disposable leases, one alive at a time). The reconciler gathers a TaskSnapshot, calls
`decide`, applies the actions in order. Every crash point between two actions is a snapshot `decide` already
handles, so running it again converges. `directive_for` (what ingest tells a polling runner) lives here too, so
both consumers of the same facts read one definition.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentSpec, ContextFile, Directive, RepoRef, SessionSpec, TurnReport

RUNNER_STALE_S = 30  # no /sync for this long while the sandbox is Running: the runner is lost
START_GRACE_S = 90  # StartRunner succeeded; the first /sync must arrive within this
DRAIN_GRACE_S = 60  # the lease's close is scheduled this long before its hard deadline
DRAIN_TIMEOUT_S = 45  # runner got `drain` and has not said bye: stop it anyway
TURN_OVERDUE_S = 90  # past a turn's soft deadline, ask for interrupt; this much later, call the runner lost
CLAIM_SETTLE_S = 15  # after an unaccounted provider create, do not create again for this long (see backend claim protocol)

# --------------------------------------------------------------------------- identity


@dataclass(frozen=True, order=True)
class SandboxRef:
    """(task, gen). `name` is the idempotency key we choose for a provider that picks its own ids: it is stored as the
    sandbox's `aidlc.io/sandbox` label (OpenSandbox metadata) or as the Job/Secret name."""

    task_id: str  # 26-char lowercase ULID
    gen: int

    @property
    def name(self) -> str:
        return f"t-{self.task_id}-g{self.gen}"  # 31 chars: a valid label value and DNS-1123 name

    @classmethod
    def parse(cls, name: str) -> SandboxRef:
        raise NotImplementedError("regex ^t-([0-9a-z]{26})-g([1-9][0-9]?)$")


def work_branch(task_id: str) -> str:
    return f"aidlc/{task_id}"


# --------------------------------------------------------------------------- task spec (immutable)


class Limits(BaseModel):
    model_config = ConfigDict(frozen=True)
    timeout_s: int = Field(1800, ge=30, le=8 * 3600)  # lease wall clock: claim-to-hard-stop of one sandbox
    queue_timeout_s: int = Field(1800, ge=10, le=86_400)  # waiting for admission, claim and first runner sync


class TaskSpec(BaseModel):
    """Written once by the API at run creation. Turn 1's instruction is `instruction`."""

    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=50_000)
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    session: SessionSpec = SessionSpec()
    limits: Limits = Limits()
    max_attempts: int = Field(2, ge=1, le=5)  # sandboxes: auto-retries cover RUNNER_LOST, PROVIDER_FAILED, LOST only


# --------------------------------------------------------------------------- states


class TaskPhase(StrEnum):
    QUEUED = "queued"  # no runnable sandbox yet: waiting for admission, provider capacity, or boot
    STARTING = "starting"  # sandbox Running, runner has not synced yet
    RUNNING = "running"  # a turn is pending or running
    IDLE = "idle"  # runner synced, no unfinished turn. Waiting for a follow-up, a terminal user, or the idle timeout
    CLOSING = "closing"  # no new turns; finish the running one, drain (checkpoint hand edits), publish, stop
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in TERMINAL_PHASES

    @property
    def accepts_turns(self) -> bool:
        return self in {TaskPhase.QUEUED, TaskPhase.STARTING, TaskPhase.RUNNING, TaskPhase.IDLE}


TERMINAL_PHASES = frozenset({TaskPhase.SUCCEEDED, TaskPhase.FAILED, TaskPhase.TIMED_OUT, TaskPhase.CANCELLED})


class SandboxPhase(StrEnum):
    """What a backend can observe about one sandbox. Backend-neutral and small: completion is NOT observed here.
    A turn completes when its report is stored; the session completes when we decide so."""

    PENDING = "pending"  # created, not running (k8s: Job suspended or pod Pending; OpenSandbox: Pending)
    RUNNING = "running"
    STOPPED = "stopped"  # ended without a provider fault (k8s Job Complete; OpenSandbox Terminated)
    FAILED = "failed"  # provider says it failed
    GONE = "gone"  # no object with this name


LIVE_SANDBOX = frozenset({SandboxPhase.PENDING, SandboxPhase.RUNNING})


class Observation(BaseModel):
    """One backend read of one sandbox name. Produced only by a SandboxBackend."""

    model_config = ConfigDict(frozen=True)
    ref_name: str
    phase: SandboxPhase
    provider_id: str | None = None  # the earliest-created match, canonical only while the DB has none
    extra_ids: tuple[str, ...] = ()  # more provider objects carrying the same name label: duplicates to reap


class TerminateReason(StrEnum):
    CANCELLED = "cancelled"
    QUEUE_TIMEOUT = "queue_timeout"
    DEADLINE = "deadline"
    RUNNER_LOST = "runner_lost"
    CLOSED = "closed"  # graceful end: drained and published
    ORPHAN = "orphan"


class OutcomeKind(StrEnum):
    CLOSED = "closed"
    CANCELLED = "cancelled"
    QUEUE_TIMEOUT = "queue_timeout"
    DEADLINE = "deadline"
    RUNNER_LOST = "runner_lost"
    PROVIDER_FAILED = "provider_failed"
    LOST = "lost"  # observed live, then vanished without a terminate request

    @property
    def retryable(self) -> bool:
        return self in {OutcomeKind.RUNNER_LOST, OutcomeKind.PROVIDER_FAILED, OutcomeKind.LOST}


class Outcome(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: OutcomeKind
    reason: str = ""


# --------------------------------------------------------------------------- rows the reconciler loads


TurnState = Literal["pending", "running", "succeeded", "failed", "capped", "interrupted", "skipped"]


class TurnRow(BaseModel):
    task_id: str
    turn_no: int
    kind: Literal["agent", "checkpoint"]
    instruction: str
    created_at: datetime
    interrupt_requested_at: datetime | None
    started_gen: int | None
    started_at: datetime | None
    report: TurnReport | None
    published_sha: str | None
    published_at: datetime | None


def turn_state(t: TurnRow, latest_gen: int | None, task_terminal: bool) -> TurnState:
    """Derived, never stored. A turn a dead gen started and never reported is `pending` again (it will be re-offered)."""
    if t.report is not None:
        status = t.report.digest.status
        return "failed" if status == "agent_failed" else status  # type: ignore[return-value]
    if task_terminal:
        return "skipped"
    return "running" if t.started_gen is not None and t.started_gen == latest_gen else "pending"


def next_publishable(turns: tuple[TurnRow, ...]) -> TurnRow | None:
    """The lowest-numbered turn that reported `succeeded` and is unpublished, if every earlier succeeded turn is
    published. Publishing is ordered because turn n's commit has turn n-1's commit as parent (I5)."""
    for t in turns:
        if t.report is not None and t.report.digest.status == "succeeded" and t.published_sha is None:
            return t
    return None


class SandboxRow(BaseModel):
    """Reconciler-owned."""

    ref: SandboxRef
    backend: str
    provider_id: str | None
    claim_attempted_at: datetime | None
    started_runner_at: datetime | None
    deadline_at: datetime
    phase: SandboxPhase | None  # None = never observed
    terminate_reason: TerminateReason | None
    outcome: Outcome | None
    created_at: datetime


class TaskRow(BaseModel):
    task_id: str
    run_id: str
    tenant: str
    spec: TaskSpec  # api-owned, immutable
    cancel_requested_at: datetime | None  # api-owned
    close_requested_at: datetime | None  # api-owned
    phase: TaskPhase  # reconciler-owned
    phase_reason: str


class Presence(BaseModel):
    """Ingest-owned facts about the latest sandbox's runner."""

    last_seen_at: datetime
    drain_sent_at: datetime | None
    drained_at: datetime | None


@dataclass(frozen=True)
class TaskSnapshot:
    task: TaskRow
    sandboxes: tuple[SandboxRow, ...]  # by gen
    turns: tuple[TurnRow, ...]  # by turn_no
    live: Observation | None  # backend view of the LATEST sandbox's name; None = backend has nothing
    presence: Presence | None  # for the latest sandbox
    last_activity_at: datetime  # derived in SQL: max(sandbox start, turn created/finished, controller lease renewal/input)
    admitted: bool  # derived in SQL: tenant's live sandboxes + older queued tasks < tenant.max_live_sandboxes


# --------------------------------------------------------------------------- actions


@dataclass(frozen=True)
class InsertSandbox:
    ref: SandboxRef
    deadline_at: datetime


@dataclass(frozen=True)
class ClaimSandbox:
    """Provider create-or-adopt under the claim protocol. Postcondition: sandboxes.provider_id is set."""

    ref: SandboxRef


@dataclass(frozen=True)
class StartRunner:
    """Idempotent: one exec of `python -m aidlc.runner session` (flock makes a second start a no-op)."""

    ref: SandboxRef


@dataclass(frozen=True)
class Terminate:
    ref: SandboxRef
    reason: TerminateReason


@dataclass(frozen=True)
class RecordPhase:
    ref: SandboxRef
    phase: SandboxPhase


@dataclass(frozen=True)
class Finalize:
    ref: SandboxRef
    outcome: Outcome


@dataclass(frozen=True)
class DeleteSandbox:
    ref: SandboxRef


@dataclass(frozen=True)
class ReapDuplicates:
    ref: SandboxRef
    keep: str  # provider_id recorded in the DB; delete every other provider object with this name


@dataclass(frozen=True)
class Publish:
    """Commit turn_no's tree (base_sha + cumulative patch) on top of the previous turn's commit and push aidlc/<task>."""

    task_id: str
    turn_no: int


@dataclass(frozen=True)
class SetTaskPhase:
    phase: TaskPhase
    reason: str = ""


Action = (InsertSandbox | ClaimSandbox | StartRunner | Terminate | RecordPhase | Finalize | DeleteSandbox
          | ReapDuplicates | Publish | SetTaskPhase)


# --------------------------------------------------------------------------- pure decisions


def close_reason(s: TaskSnapshot, now: datetime) -> str | None:
    """Why the session should end gracefully now, or None. First match wins:
      'requested'     close_requested_at is set
      'oneshot done'  mode == oneshot and turn 1 has a report (any status): batch tasks are sessions that close after turn 1
      'deadline'      now >= latest.deadline_at - DRAIN_GRACE_S
      'idle'          no unfinished turn and now - last_activity_at > session.idle_timeout_s
    Never closes while an unfinished turn exists, except 'requested' and 'deadline', which let the running turn
    finish (its soft deadline already fits inside the lease) and skip pending ones."""
    raise NotImplementedError


def classify_sandbox(obs: Observation, terminate_reason: TerminateReason | None) -> Outcome | None:
    """Terminal observation -> Outcome; None while live. First match wins:
      terminate_reason set                 -> CLOSED / CANCELLED / QUEUE_TIMEOUT / DEADLINE / RUNNER_LOST, ORPHAN -> CANCELLED
      FAILED                               -> PROVIDER_FAILED
      STOPPED or GONE, nobody asked        -> LOST
    No digest, no exit code, no termination message: how the runner ended is irrelevant because everything it
    achieved is already in `turn.report`."""
    raise NotImplementedError


def session_outcome(kind: OutcomeKind, spec: TaskSpec, turns: tuple[TurnRow, ...], cancel_requested: bool) -> tuple[TaskPhase, str]:
    """The task's terminal phase once its last sandbox is finalized and every succeeded turn is published.
      oneshot, turn 1 reported:  succeeded -> SUCCEEDED; interrupted -> TIMED_OUT; else FAILED. (I3: beats cancel/lost/deadline)
      CANCELLED                  -> CANCELLED (a published branch stays; the view still shows it)
      QUEUE_TIMEOUT              -> TIMED_OUT
      DEADLINE                   -> TIMED_OUT if a turn was unfinished, else the CLOSED rule
      CLOSED                     -> SUCCEEDED if any turn published; FAILED if turns ran and none succeeded;
                                    CANCELLED('closed before any work') if no turn ever ran
      retryable kinds (exhausted)-> FAILED, reason names the kind
    """
    raise NotImplementedError


def directive_for(task: TaskRow, turns: tuple[TurnRow, ...], gen: int, running_turn: int | None, now: datetime) -> Directive:
    """What ingest answers a runner's /sync. First match wins:
      a running turn (started_gen == gen, no report) with interrupt_requested_at, or past
        started_at + timeout + 0: Interrupt(turn_no)
      a running turn:                      Idle (the runner is busy; this call was a heartbeat)
      task closing (close_requested_at set or phase CLOSING): Drain   (pending turns are skipped)
      the lowest agent turn with no report and (started_gen is None or started_gen < gen): RunTurn, built with
        timeout_s = min(session.turn_timeout_s, seconds to latest.deadline_at - DRAIN_GRACE_S) and the history of
        earlier reported turns. Ingest claims it in the same transaction (started_gen = gen, started_at = now).
      otherwise Idle (the caller long-polls until NOTIFY turn_ready or wait_s)."""
    raise NotImplementedError


def decide(s: TaskSnapshot, now: datetime) -> list[Action]:
    """The whole lifecycle. Idempotent: on the same snapshot a second run's actions are no-ops.

    Invariants:
      I1 at most one live sandbox per task: gen n+1 is inserted only in the list that finalizes gen n (and the
         `sandbox_one_live` unique index enforces it); a provider duplicate is reaped, never provisioned
      I2 a terminal phase never changes; terminal tasks only get tidy-up actions
      I3 oneshot: a reported turn beats cancel, deadline and sandbox loss
      I4 a task is terminal only after every succeeded turn is published
      I5 publishes are ordered: turn n only after n-1; a retry gen is inserted only after all publishable turns are
         published, because the new runner clones `last_published_sha`
      I6 a sandbox is wanted exactly while the session is open or draining

    Pseudocode, in order, first return wins:
      latest = s.sandboxes[-1] if any
      terminal task:    Terminate(ORPHAN) if observed live; DeleteSandbox if observed not GONE; else []
      no sandbox yet:   cancel or close requested -> SetTaskPhase(CANCELLED, 'before start')
                        not s.admitted            -> mirror QUEUED
                        else InsertSandbox(g1, now + limits.timeout_s), ClaimSandbox(g1), mirror QUEUED
      latest.outcome:   _after_outcome
      obs = s.live or GONE   (a never-observed row with live None is 'claim not landed yet')
      want = latest.terminate_reason (persisted, wins) or first of
               cancel_requested_at                                   -> CANCELLED
               no runner yet and now - created_at > queue_timeout_s  -> QUEUE_TIMEOUT
               now >= latest.deadline_at                             -> DEADLINE
               obs RUNNING and runner stale (no presence after START_GRACE_S from started_runner_at, or last_seen_at
                 older than RUNNER_STALE_S), or a running turn past soft deadline + TURN_OVERDUE_S -> RUNNER_LOST
               closing and no running turn and (presence.drained_at, or DRAIN_TIMEOUT_S since drain_sent_at) -> CLOSED
      want and (obs live or latest.phase is None): [Terminate(ref, want)]      (apply sets the reason once, then stops)
      latest.phase is None and obs is GONE and no want: [ClaimSandbox(ref)]   (re-issue: idempotent, fenced)
      outcome = classify_sandbox(obs, latest.terminate_reason)
      outcome is None (live): [RecordPhase if changed,
                               ReapDuplicates(ref, latest.provider_id) if obs.extra_ids and provider_id,
                               ClaimSandbox if provider_id is None,         # adopt what the lookup found
                               StartRunner if obs RUNNING and started_runner_at is None,
                               Publish(next_publishable) if any,
                               mirror phase: CLOSING if close_reason else QUEUED (PENDING) / STARTING (no presence) /
                               RUNNING (unfinished turn) / IDLE]
                              CLOSING is guarded in SQL: refused while an unfinished turn exists, so a follow-up that raced
                              the idle timeout is never dropped
      else: [RecordPhase, Finalize(ref, outcome), *_after_outcome(...)]

    _after_outcome(latest, outcome):
      tidy = DeleteSandbox if the backend still shows it
      publishable turn -> [tidy, Publish(turn)]        # I4, I5: drain publishes before any retry or terminal decision
      retryable and gen < max_attempts and not cancel and not closing and not oneshot-settled:
                       [tidy, InsertSandbox(g+1), ClaimSandbox(g+1), SetTaskPhase(QUEUED, 'retrying after ...')]
      else             [tidy, SetTaskPhase(*session_outcome(...))]
    """
    raise NotImplementedError


def lease_deadline(spec: TaskSpec, now: datetime) -> datetime:
    return now + timedelta(seconds=spec.limits.timeout_s)


def derive_run_state(task_phases: list[TaskPhase]) -> str:
    """'running' if any non-terminal (idle sessions count); 'succeeded' if all succeeded; 'cancelled' if all
    cancelled; 'failed' if none succeeded; else 'partial'."""
    if any(not phase.terminal for phase in task_phases):
        return "running"
    if all(phase is TaskPhase.SUCCEEDED for phase in task_phases):
        return "succeeded"
    if all(phase is TaskPhase.CANCELLED for phase in task_phases):
        return "cancelled"
    return "failed" if not any(phase is TaskPhase.SUCCEEDED for phase in task_phases) else "partial"
