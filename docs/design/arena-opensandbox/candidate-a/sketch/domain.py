"""Domain core (candidate A): types and pure functions. No I/O, no OpenSandbox, no SQL.

The model, as if interactivity had been there from day one:

  Task      = the session the user sees: started, followed, steered, closed. Owns the branch aidlc/<task_id>.
  Turn      = one instruction to the agent. Turn 1 is the task's instruction; follow-ups are turns 2..n.
              API-owned request rows, processed strictly in order, one at a time.
  Attempt   = one sandbox incarnation running one runner daemon. Retry of an infra failure is attempt n+1,
              which clones the published branch head, so finished turns survive the sandbox.
  Checkpoint= a turn report or an attempt's final report: a cumulative patch the publisher turns into
              one deterministic commit on aidlc/<task_id>. The branch is the durable state; sandboxes are cattle.

Batch is not a second lifecycle: it is a task with interactive=False, whose policy is "close as soon as
turn 1 is done, publish only if it succeeded". Every rule lives in `decide` (reconciler) and
`directive_for` (the runner's mailbox projection, read by ingest). Both are here.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import (  # sketch: the candidate-a contracts module
    AgentSpec,
    ContextFile,
    Directive,
    FinalReport,
    RepoRef,
    TurnReport,
    TurnStatus,
)

_ATTEMPT_NAME = re.compile(r"^t-([0-9a-z]{26})-a([1-9][0-9]?)$")

# --------------------------------------------------------------------------- identity


@dataclass(frozen=True, order=True)
class AttemptRef:
    """(task, attempt_no). `name` is now the OpenSandbox metadata label value `aidlc.io/attempt`, the grant
    subject and the event key. It is NOT the sandbox id: OpenSandbox generates that, and we bind it once."""

    task_id: str
    attempt_no: int

    @property
    def name(self) -> str:
        return f"t-{self.task_id}-a{self.attempt_no}"

    @classmethod
    def parse(cls, name: str) -> AttemptRef:
        raise NotImplementedError  # unchanged


def work_branch(task_id: str) -> str:
    return f"aidlc/{task_id}"


# --------------------------------------------------------------------------- task spec (immutable)


class Limits(BaseModel):
    model_config = ConfigDict(frozen=True)
    turn_timeout_s: int = Field(1800, ge=30, le=8 * 3600)  # runner soft deadline per turn; hard = +TURN_GRACE
    session_timeout_s: int = Field(4 * 3600, ge=60, le=24 * 3600)  # absolute, from task creation
    idle_timeout_s: int = Field(1800, ge=30, le=24 * 3600)  # interactive only: no turn, no controller
    queue_timeout_s: int = Field(1800, ge=10, le=86_400)  # waiting for admission or a pool pod


class TaskSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=50_000)  # becomes turn 1
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    interactive: bool = False  # False = batch: close after turn 1, publish only on success
    limits: Limits = Limits()
    max_attempts: int = Field(2, ge=1, le=5)  # sandboxes per task; only INFRA_FAILED and LOST retry


# --------------------------------------------------------------------------- states


class TaskPhase(StrEnum):
    QUEUED = "queued"  # no sandbox bound yet (tenant quota, pool growing, or retry pending)
    STARTING = "starting"  # sandbox bound; runner launching or cloning
    WORKING = "working"  # a turn is assigned and not yet reported
    IDLE = "idle"  # interactive: waiting for a follow-up or a human in the terminal
    CLOSING = "closing"  # Close sent or final checkpoint publishing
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
    GONE = "gone"  # not in the list


LIVE_SANDBOX = frozenset({SandboxPhase.PENDING, SandboxPhase.RUNNING})


class SandboxObservation(BaseModel):
    """One sandbox the backend holds that carries our labels. Keyed by the server-generated id."""

    model_config = ConfigDict(frozen=True)
    sandbox_id: str
    ref: AttemptRef  # parsed from metadata aidlc.io/attempt; sandboxes without it are not ours and not listed
    phase: SandboxPhase
    created_at: datetime


class RunnerStatus(BaseModel):
    """execd /command/status for the runner daemon, read only when its heartbeat went stale."""

    running: bool
    exit_code: int | None


class TerminateReason(StrEnum):
    CANCELLED = "cancelled"
    TURN_DEADLINE = "turn_deadline"  # runner did not honour its soft deadline + grace
    SESSION_DEADLINE = "session_deadline"  # Close was not honoured before the absolute deadline + grace
    ORPHAN = "orphan"  # bound sandbox outlived its terminal task


class CloseReason(StrEnum):
    USER = "user"
    IDLE = "idle"
    DEADLINE = "deadline"
    BATCH_DONE = "batch_done"


class OutcomeKind(StrEnum):
    """Attempt outcome. Agent success or failure is per turn (TurnStatus), not per attempt."""

    CLOSED = "closed"  # runner honoured Close and stored its FinalReport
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
    ref: AttemptRef
    start_sha: str | None
    sandbox_id: str | None  # set once by the bind
    bound_at: datetime | None
    phase: SandboxPhase | None  # None = bound but never observed in a list (informer lag is expected)
    runner_command_id: str | None
    runner_started_at: datetime | None
    runner_exit_code: int | None
    runner_ready_at: datetime | None  # ingest
    runner_seen_at: datetime | None  # ingest heartbeat
    close_reason: CloseReason | None
    terminate_reason: TerminateReason | None
    outcome: Outcome | None
    final_published_sha: str | None
    created_at: datetime


class TurnRow(BaseModel):
    """API-owned request."""

    turn_no: int
    instruction: str
    actor: str
    interrupt: bool
    created_at: datetime


class TurnRunRow(BaseModel):
    """One assignment of a turn to an attempt, joined with its report if any."""

    turn_no: int
    attempt_no: int
    assigned_at: datetime
    interrupt_sent_at: datetime | None
    report: TurnReport | None  # ingest-owned
    published_sha: str | None


class TaskRow(BaseModel):
    task_id: str
    run_id: str
    tenant: str
    spec: TaskSpec
    cancel_requested_at: datetime | None
    close_requested_at: datetime | None
    phase: TaskPhase
    phase_reason: str
    created_at: datetime


@dataclass(frozen=True)
class TaskSnapshot:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]  # ordered by attempt_no
    turns: tuple[TurnRow, ...]  # ordered by turn_no
    turn_runs: tuple[TurnRunRow, ...]  # all attempts, ordered by (attempt_no, turn_no)
    final_report: FinalReport | None  # latest attempt's
    sandboxes: tuple[SandboxObservation, ...]  # every observed sandbox labelled with this task
    admitted: bool  # from `admit`: may this task claim a sandbox now (tenant quota)
    controller_until: datetime | None  # terminal_lease.lease_until; a live controller counts as activity


# --------------------------------------------------------------------------- actions


@dataclass(frozen=True)
class InsertAttempt:
    ref: AttemptRef
    start_sha: str | None  # published head; None = base_ref


@dataclass(frozen=True)
class EnsureSandbox:
    """List by label, else claim from the profile's pool; then bind the id (set once). Gated by `admitted`."""

    ref: AttemptRef


@dataclass(frozen=True)
class RecordPhase:
    ref: AttemptRef
    phase: SandboxPhase


@dataclass(frozen=True)
class StartRunner:
    """Mint the grant (with the bound sandbox_id) and start the runner daemon via execd. Lock-file idempotent."""

    ref: AttemptRef


@dataclass(frozen=True)
class ProbeRunner:
    ref: AttemptRef


@dataclass(frozen=True)
class AssignTurn:
    ref: AttemptRef
    turn_no: int


@dataclass(frozen=True)
class InterruptTurn:
    ref: AttemptRef
    turn_no: int


@dataclass(frozen=True)
class RequestClose:
    ref: AttemptRef
    reason: CloseReason


@dataclass(frozen=True)
class Terminate:
    """Set terminate_reason once, then delete the bound sandbox. Hard stop: no FinalReport is waited for."""

    ref: AttemptRef
    reason: TerminateReason


@dataclass(frozen=True)
class Finalize:
    ref: AttemptRef
    outcome: Outcome


@dataclass(frozen=True)
class Publish:
    """Commit one checkpoint onto its parent and force-push aidlc/<task_id>. Deterministic, so idempotent.
    turn_no None = the attempt's FinalReport."""

    attempt_no: int
    turn_no: int | None
    parent_sha: str  # previous published checkpoint, or the attempt's base_sha


@dataclass(frozen=True)
class DeleteSandbox:
    """By server id. Used for strays (duplicates from a lost create response) and after Finalize."""

    sandbox_id: str


@dataclass(frozen=True)
class SetTaskPhase:
    phase: TaskPhase
    reason: str = ""


Action = (
    InsertAttempt | EnsureSandbox | RecordPhase | StartRunner | ProbeRunner | AssignTurn | InterruptTurn
    | RequestClose | Terminate | Finalize | Publish | DeleteSandbox | SetTaskPhase
)

HEARTBEAT_STALE = timedelta(seconds=60)  # runner long-polls every <= 20 s
LIST_LAG_GRACE = timedelta(seconds=15)  # a just-bound sandbox may be missing from the server's informer list
TURN_GRACE = timedelta(seconds=60)  # soft turn deadline -> hard Terminate
CLOSE_GRACE = timedelta(seconds=120)  # Close sent -> hard Terminate if no FinalReport


# --------------------------------------------------------------------------- pure decisions


def admit(candidates: list[tuple[str, str, datetime]], live: dict[str, int], quota: dict[str, int]) -> frozenset[str]:
    """Tenant fairness that Kueue used to provide. candidates = (tenant, task_id, attempt.created_at) for every
    unbound latest attempt; live = bound attempts without an outcome, per tenant. FIFO per tenant up to quota.
    The pool's poolMax is the cluster-wide cap; a pool miss just makes EnsureSandbox wait (or 429 -> retry)."""
    raise NotImplementedError


def strays(s: TaskSnapshot) -> list[DeleteSandbox]:
    """Sandboxes with our labels that must not exist. Race-free because the bind is a set-once CAS:

      o is a stray iff
        task terminal and o.sandbox_id != latest.sandbox_id (the bound one is handled by _tidy), or
        o.ref is not the latest attempt, or
        latest.sandbox_id is set and o.sandbox_id != latest.sandbox_id, or
        latest.outcome is set.
      An UNBOUND latest attempt's sandboxes are never strays: EnsureSandbox will bind the oldest of them.
    A stray never received a grant (grants are minted after the bind), so it ran nothing of ours.
    """
    raise NotImplementedError


def classify_attempt(a: AttemptRow, sandbox: SandboxObservation | None, final: FinalReport | None, now: datetime) -> Outcome | None:
    """Live attempt -> Outcome, or None while it is still live. First match wins:

      final present and final.digest.status == closed                  -> CLOSED   (no need to wait for exit)
      final present (infra | interrupted)                              -> INFRA_FAILED, reason = digest.reason
      terminate_reason set and sandbox not live                        -> CANCELLED | TIMED_OUT (deadlines) | CANCELLED (orphan)
      runner_exit_code is not None (probed)                            -> INFRA_FAILED ("runner exited <code> without a report")
      sandbox GONE or FAILED, and (a.phase was recorded or bound_at + LIST_LAG_GRACE < now)
                                                                       -> LOST
      otherwise                                                        -> None
    """
    raise NotImplementedError


def done_turns(s: TaskSnapshot) -> dict[int, TurnRunRow]:
    """turn_no -> the run whose report finished it. A report with status 'infra' does not finish a turn:
    the runner exits INFRA after sending it, and the next attempt re-runs the turn."""
    raise NotImplementedError


def publish_queue(s: TaskSnapshot) -> list[Publish]:
    """Checkpoints not yet published, in order: per attempt, turn reports by turn_no, then the FinalReport.
    Only the FIRST is ever returned by decide, because each commit's parent is the previous one's sha.

    Publishable:
      interactive -> every turn report except status 'infra', and every FinalReport with digest closed
      batch       -> only if turn 1's done report has status 'succeeded'
    parent_sha = sha of the previous published checkpoint in this task, else the attempt's report.base_sha.
    The publisher returns parent_sha itself when the tree is unchanged (no empty commits).
    """
    raise NotImplementedError


def head_sha(s: TaskSnapshot) -> str | None:
    """Latest published checkpoint sha; the start_sha of the next attempt."""
    raise NotImplementedError


def close_phase(s: TaskSnapshot) -> tuple[TaskPhase, str]:
    """Terminal phase once an attempt is CLOSED and the publish queue is empty.
      interactive -> SUCCEEDED, reason = close_reason ("closed: user" | "closed: idle" | "closed: deadline")
      batch       -> turn 1 status: succeeded -> SUCCEEDED; timed_out -> TIMED_OUT; else FAILED with its reason
    """
    raise NotImplementedError


def decide(s: TaskSnapshot, now: datetime) -> list[Action]:
    """The whole lifecycle. Idempotent: on the same snapshot, a second run's actions are no-ops.

    Invariants:
      I1 at most one BOUND sandbox per task, and only a bound sandbox ever holds a grant. Duplicates from a
         lost create response are inert and reaped (`strays`).
      I2 a terminal task phase never changes; terminal tasks only get tidy-up actions.
      I3 turns run strictly in turn_no order, one at a time per task.
      I4 SUCCEEDED only after every publishable checkpoint is published; checkpoints publish in order.
      I5 cancel is hard and publishes nothing further; close is graceful and publishes the final snapshot.

    Pseudocode:
      latest = attempts[-1] or None
      reap = strays(s)
      if task terminal: return reap + [Terminate(ORPHAN) if bound sandbox live] + [DeleteSandbox(bound) if not GONE]
      if latest is None:
          cancel -> [SetTaskPhase(CANCELLED)]
          else   -> [InsertAttempt(a1, None), mirror QUEUED]
      if latest.outcome: return reap + _after_attempt(s, latest)

      # unbound: waiting for quota or a pool pod
      if latest.sandbox_id is None:
          cancel                                  -> [Finalize(CANCELLED)]
          now - latest.created_at > queue_timeout -> [Finalize(QUEUE_TIMEOUT)]
          admitted                                -> [EnsureSandbox(ref)]
          + mirror QUEUED
      obs = the observation with id == latest.sandbox_id (None if missing)
      record = RecordPhase if obs and obs.phase != latest.phase

      # hard stops
      want = latest.terminate_reason
          or CANCELLED        if cancel requested
          or TURN_DEADLINE    if the outstanding turn's assigned_at + turn_timeout + TURN_GRACE < now
          or SESSION_DEADLINE if task.created_at + session_timeout + CLOSE_GRACE < now
          or SESSION_DEADLINE if close_reason set and close sent long ago (+CLOSE_GRACE) without a FinalReport
      if want and obs is live -> [*reap, Terminate(ref, want)]

      outcome = classify_attempt(latest, obs, final_report, now)
      if outcome -> [*reap, *record, Finalize(ref, outcome), *_after_attempt(s, latest, outcome)]

      # runner
      if latest.runner_command_id is None and (obs is RUNNING or (obs is None and bound_at + LIST_LAG_GRACE > now))
          -> [..., StartRunner(ref)], mirror STARTING   (create only returns once the sandbox is Running)
      if runner started and (runner_seen_at or runner_started_at) + HEARTBEAT_STALE < now
         and runner_exit_code is None -> ProbeRunner(ref)

      # checkpoints publish while the session lives (the branch updates after every turn)
      pub = publish_queue(s)[:1]

      # turns
      outstanding = the latest attempt's assigned run without a report (at most one, by I3)
      queued      = turns not in done_turns and not outstanding, by turn_no
      close_why   = USER if close_requested_at
                    or BATCH_DONE if not interactive and turn 1 is done
                    or DEADLINE if task.created_at + session_timeout < now
                    or IDLE if interactive, no outstanding, no queued, and
                             max(last report received, runner_ready_at, controller_until) + idle_timeout < now
      if close_why:
          outstanding and close_why is DEADLINE and not interrupt_sent -> InterruptTurn(outstanding)
          not outstanding and latest.close_reason is None           -> RequestClose(close_why)
          queued turns are dropped (never assigned) once a close is decided
          mirror CLOSING
      elif outstanding:
          any queued turn has interrupt=True and outstanding not yet interrupted -> InterruptTurn(outstanding)
          mirror WORKING
      elif queued:
          AssignTurn(ref, queued[0].turn_no); mirror WORKING
      else:
          mirror IDLE if runner_ready_at else STARTING

      _after_attempt(s, latest, outcome):
          tidy = [DeleteSandbox(bound)] if bound sandbox still observed
          pub = publish_queue(s)[:1]; if pub: return tidy + pub + mirror CLOSING   (publish backlog before anything)
          CLOSED                                      -> tidy + SetTaskPhase(*close_phase(s))
          retryable and no cancel and no < max_attempts and no close_requested
                                                      -> tidy + InsertAttempt(n+1, head_sha(s)) + SetTaskPhase(QUEUED, "retrying ...")
          retryable and cancel                        -> tidy + SetTaskPhase(CANCELLED)
          retryable and close_requested (interactive) -> tidy + SetTaskPhase(SUCCEEDED, "closed; last attempt lost")
          else                                        -> tidy + SetTaskPhase(CANCELLED | TIMED_OUT | FAILED, reason)
    """
    raise NotImplementedError


def directive_for(attempt: AttemptRow, runs: tuple[TurnRunRow, ...], turns: tuple[TurnRow, ...], after_turn: int) -> Directive:
    """What the runner's long poll returns. A projection of reconciler-written rows, never a policy of its own:

      attempt.close_reason set and no assigned run without report  -> Close(reason)
      the assigned run without report has interrupt_sent_at        -> Interrupt(turn_no)
      the assigned run without report has turn_no > after_turn     -> RunTurn(turn_no, instruction, timeout, history)
      otherwise                                                    -> Wait
    `after_turn` is the runner's cursor (last turn it reported), so a re-poll never re-runs a turn.
    history is filled only for the first turn of an attempt n>1 (the agent's native session died with the old sandbox).
    """
    raise NotImplementedError


def derive_run_state(task_phases: list[TaskPhase]) -> str:
    raise NotImplementedError  # unchanged
