"""Domain core: types and PURE functions. No I/O, no k8s, no SQL.

Everything that decides "what should happen to this task next" lives here, so it
is unit-testable with plain values. The reconciler shell (reconciler.py) only
gathers a TaskSnapshot, calls `decide`, and applies the returned Actions.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import NewType

from pydantic import BaseModel, ConfigDict, Field

from contract.runner_contract import AgentSpec, ExitCode, OutcomeDigest, RepoRef, RunnerReport

TenantId = NewType("TenantId", str)
RunId = NewType("RunId", str)
TaskId = NewType("TaskId", str)  # lowercase ULID, 26 chars


# --------------------------------------------------------------------------- identity

@dataclass(frozen=True, order=True)
class AttemptRef:
    """(task, attempt_no) -> the one sandbox name. The name is DERIVED, never stored separately.

    This is the dedup mechanism: every backend must treat `name` as a unique key, so
    creating the same attempt twice is a no-op (k8s: 409 AlreadyExists -> success).
    attempt_no is allocated by the DB primary key (task_id, attempt_no), so two
    reconcilers can never invent different names for the same attempt.
    """
    task_id: TaskId
    attempt_no: int

    @property
    def name(self) -> str:
        return f"t-{self.task_id}-a{self.attempt_no}"  # <= 63 chars: valid Job name AND label value

    @classmethod
    def parse(cls, name: str) -> "AttemptRef":
        # TODO: strict regex ^t-([0-9a-z]{26})-a([1-9][0-9]?)$ ; raise ValueError otherwise
        raise NotImplementedError


# --------------------------------------------------------------------------- task spec (immutable)

class Limits(BaseModel):
    model_config = ConfigDict(frozen=True)
    timeout_s: int = Field(3600, ge=60, le=8 * 3600)      # run wall clock; starts at admission
    queue_timeout_s: int = Field(1800, ge=60, le=86_400)  # max wait for admission


class TaskSpec(BaseModel):
    """Validated, immutable once stored. Written by the API only, at run creation."""
    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")  # caller's id within the run, e.g. AIDLC unit name
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=50_000)
    context_files: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    limits: Limits = Limits()
    verify_commands: tuple[str, ...] = ()
    max_attempts: int = Field(2, ge=1, le=5)  # auto-retries cover INFRA/LOST only


def work_branch(task_id: TaskId) -> str:
    """One branch per task, shared by all its attempts. Runner force-pushes with lease."""
    return f"aidlc/{task_id}"


# --------------------------------------------------------------------------- states

class TaskPhase(StrEnum):
    """Public task state. Same shape as GitHub agent-tasks / research 05."""
    QUEUED = "queued"          # attempt exists, waiting for admission (Kueue: Job suspended)
    SCHEDULED = "scheduled"    # admitted, pod not running yet (scheduling, image pull)
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in {TaskPhase.SUCCEEDED, TaskPhase.FAILED, TaskPhase.TIMED_OUT, TaskPhase.CANCELLED}


class SandboxPhase(StrEnum):
    """What a backend can observe about one attempt. Backend-neutral."""
    PENDING_ADMISSION = "pending_admission"
    ADMITTED = "admitted"
    RUNNING = "running"
    EXITED_OK = "exited_ok"          # k8s: Job condition Complete
    EXITED_ERROR = "exited_error"    # k8s: Job condition Failed (not deadline)
    DEADLINE = "deadline"            # k8s: Job Failed reason=DeadlineExceeded
    DELETING = "deleting"            # deletion requested, outcome finalizer still held
    GONE = "gone"                    # backend has no object with this name


class Observation(BaseModel):
    """One backend read of one attempt. Produced only by a SandboxBackend."""
    model_config = ConfigDict(frozen=True)
    ref_name: str
    phase: SandboxPhase
    digest: OutcomeDigest | None = None     # parsed termination message, if the pod wrote one
    oom_killed: bool = False
    observed_at: datetime


class TerminateReason(StrEnum):
    """Why the reconciler asked the backend to kill an attempt. Stored on the attempt row."""
    CANCELLED = "cancelled"
    QUEUE_TIMEOUT = "queue_timeout"
    ORPHAN = "orphan"


class OutcomeKind(StrEnum):
    SUCCEEDED = "succeeded"
    AGENT_FAILED = "agent_failed"
    CAPPED = "capped"
    TIMED_OUT = "timed_out"
    QUEUE_TIMEOUT = "queue_timeout"
    CANCELLED = "cancelled"
    OOM = "oom"
    INFRA_FAILED = "infra_failed"   # runner exit 4, image pull, no digest on error
    LOST = "lost"                   # observed once, then vanished without us deleting it

    @property
    def retryable(self) -> bool:
        return self in {OutcomeKind.INFRA_FAILED, OutcomeKind.LOST}

    @property
    def task_phase(self) -> TaskPhase:
        return {
            OutcomeKind.SUCCEEDED: TaskPhase.SUCCEEDED,
            OutcomeKind.TIMED_OUT: TaskPhase.TIMED_OUT,
            OutcomeKind.QUEUE_TIMEOUT: TaskPhase.TIMED_OUT,
            OutcomeKind.CANCELLED: TaskPhase.CANCELLED,
        }.get(self, TaskPhase.FAILED)


class Outcome(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: OutcomeKind
    head_sha: str | None = None
    reason: str = ""


# --------------------------------------------------------------------------- rows the shell loads

class AttemptRow(BaseModel):
    """Reconciler-owned row. Nobody else writes it."""
    ref: AttemptRef
    phase: SandboxPhase | None          # None = inserted, never observed (crash window before create)
    terminate_reason: TerminateReason | None
    outcome: Outcome | None             # set once; immutable after
    created_at: datetime
    admitted_at: datetime | None


class TaskRow(BaseModel):
    task_id: TaskId
    tenant: TenantId
    spec: TaskSpec                      # API-owned, immutable
    cancel_requested_at: datetime | None  # API-owned, set-once
    phase: TaskPhase                    # reconciler-owned
    phase_reason: str


@dataclass(frozen=True)
class TaskSnapshot:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]      # ordered by attempt_no
    live: Observation | None              # backend view of the LATEST attempt (None = backend cache has nothing)
    report: RunnerReport | None           # ingest-owned payload for the latest attempt, if received


# --------------------------------------------------------------------------- actions (reconciler applies)

@dataclass(frozen=True)
class InsertAttempt:   ref: AttemptRef                     # DB first, then EnsureSandbox
@dataclass(frozen=True)
class EnsureSandbox:   ref: AttemptRef                     # idempotent create (Job + Secret)
@dataclass(frozen=True)
class Terminate:       ref: AttemptRef; reason: TerminateReason
@dataclass(frozen=True)
class RecordPhase:     ref: AttemptRef; phase: SandboxPhase
@dataclass(frozen=True)
class Finalize:        ref: AttemptRef; outcome: Outcome   # DB write, then Release
@dataclass(frozen=True)
class Release:         ref: AttemptRef                     # drop outcome finalizer; backend may GC
@dataclass(frozen=True)
class SetTaskPhase:    phase: TaskPhase; reason: str = ""

Action = InsertAttempt | EnsureSandbox | Terminate | RecordPhase | Finalize | Release | SetTaskPhase


# --------------------------------------------------------------------------- pure decisions

def classify(
    obs: Observation, terminate_reason: TerminateReason | None, reported: OutcomeDigest | None,
) -> Outcome | None:
    """Terminal observation -> Outcome. None while the attempt is still live.

    digest = obs.digest or reported   (termination message first; the ingest report's copy is
    the fallback, so either channel alone is enough to classify).

    Precedence (first match wins). "What actually happened" beats "what we asked for", except
    that a runner killed BY our terminate is classified by our reason:
      EXITED_OK + digest.status == succeeded             -> SUCCEEDED (completion beat the cancel)
      EXITED_OK otherwise                                -> INFRA_FAILED("exit 0 without success digest")
      terminate_reason set and phase in {EXITED_ERROR, DEADLINE, DELETING, GONE}
                                                         -> CANCELLED / QUEUE_TIMEOUT
      DEADLINE                                           -> TIMED_OUT (digest may carry head_sha of a partial push)
      EXITED_ERROR + oom_killed                          -> OOM
      EXITED_ERROR + digest.exit_code AGENT_FAILED       -> AGENT_FAILED
      EXITED_ERROR + digest.exit_code CAPPED             -> CAPPED
      EXITED_ERROR otherwise (INFRA / no digest)         -> INFRA_FAILED
      GONE                                               -> LOST   (vanished and we did not delete it)
      DELETING                                           -> None   (someone else deleted it; wait for GONE)
      PENDING_ADMISSION / ADMITTED / RUNNING             -> None
    """
    raise NotImplementedError


LIVE_PHASES = {SandboxPhase.PENDING_ADMISSION, SandboxPhase.ADMITTED, SandboxPhase.RUNNING}


def decide(s: TaskSnapshot, now: datetime) -> list[Action]:
    """The whole lifecycle in one function. Idempotent: running it twice on the same
    snapshot yields actions that are no-ops the second time, and every crash point between
    two actions is a snapshot this function already handles.

    TODO pseudocode:
      latest = s.attempts[-1] if s.attempts else None

      if s.task.phase.terminal:                         # terminal is immutable; only tidy up
          if latest and s.live and s.live.phase in LIVE_PHASES: return [Terminate(latest.ref, ORPHAN)]
          if latest and s.live and s.live.phase != GONE:        return [Release(latest.ref)]
          return []

      if latest is None:
          if s.task.cancel_requested_at: return [SetTaskPhase(CANCELLED, "cancelled before start")]
          a1 = AttemptRef(id, 1)
          return [InsertAttempt(a1), EnsureSandbox(a1), SetTaskPhase(QUEUED)]

      if latest.outcome is not None:                    # crash after Finalize: finish the tail
          return [Release(latest.ref), *_next(s, latest.outcome)]

      live = s.live
      if live is None:
          if latest.phase is None: return [EnsureSandbox(latest.ref)]   # crash between INSERT and create
          live = Observation(ref_name=latest.ref.name, phase=GONE, observed_at=now)

      # --- termination requests (set-once reason; re-issued until the backend confirms)
      want = latest.terminate_reason
      if want is None and s.task.cancel_requested_at:                         want = CANCELLED
      if want is None and live.phase == PENDING_ADMISSION and latest.admitted_at is None \
         and now - latest.created_at > timedelta(seconds=spec.limits.queue_timeout_s): want = QUEUE_TIMEOUT
      if want is not None and live.phase in LIVE_PHASES:
          return [Terminate(latest.ref, want)]          # applies mark_terminating (COALESCE) then delete

      outcome = classify(live, latest.terminate_reason, s.report.digest if s.report else None)
      if outcome is None:
          acts = [RecordPhase(latest.ref, live.phase)] if live.phase != latest.phase else []
          return acts + [SetTaskPhase({PENDING_ADMISSION: QUEUED, ADMITTED: SCHEDULED,
                                       RUNNING: RUNNING}.get(live.phase, s.task.phase))]
      return [Finalize(latest.ref, outcome), Release(latest.ref), *_next(s, outcome)]

    _next(s, outcome):
      n = latest.ref.attempt_no
      if outcome.kind.retryable and n < spec.max_attempts and not s.task.cancel_requested_at:
          nxt = AttemptRef(id, n + 1)
          return [InsertAttempt(nxt), EnsureSandbox(nxt), SetTaskPhase(QUEUED, f"retry after {outcome.kind}")]
      return [SetTaskPhase(outcome.kind.task_phase, outcome.reason)]

    Invariant: at most one attempt per task is live, because attempt n+1 is inserted only in
    the same action list that finalizes attempt n.
    """
    raise NotImplementedError


def deadline_budget(spec: TaskSpec) -> tuple[int, int]:
    """(soft_deadline_s for the runner, hard activeDeadlineSeconds for the Job).

    soft = timeout_s - 60 (time to push partial work + report), hard = timeout_s.
    The hard deadline is the only one that matters for correctness.
    """
    raise NotImplementedError


# --------------------------------------------------------------------------- read-boundary merge

class TaskStatus(BaseModel):
    """What the API returns. Derived at read time from the three single-writer sources:
    task row (API + reconciler columns), attempt rows (reconciler), report (ingest).
    Never stored."""
    phase: TaskPhase
    cancelling: bool               # cancel requested and phase not terminal
    attempt_no: int | None
    reason: str


def derive_status(task: TaskRow, latest: AttemptRow | None) -> TaskStatus:
    raise NotImplementedError


def derive_run_phase(task_phases: list[TaskPhase]) -> str:
    """'running' if any non-terminal; 'succeeded' if all succeeded; 'cancelled' if all cancelled;
    'failed' if none succeeded; else 'partial'."""
    raise NotImplementedError
