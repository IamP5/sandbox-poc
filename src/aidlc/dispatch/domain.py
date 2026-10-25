"""Domain core: types and pure functions. No I/O, no Kubernetes, no SQL.

The reconciler gathers a TaskSnapshot, calls `decide`, and applies the returned
actions in order. Every crash point between two actions is a snapshot `decide`
already handles, so running it again converges.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentSpec, ContextFile, OutcomeDigest, RepoRef, RunnerReport

# --------------------------------------------------------------------------- identity


@dataclass(frozen=True, order=True)
class AttemptRef:
    """(task, attempt_no). `name` is the Job name, Secret name and grant subject.

    Derived, never stored separately: creating the same attempt twice is a 409 that
    the backend treats as success, so dedup needs no lookup table.
    """

    task_id: str  # 26-char lowercase ULID
    attempt_no: int

    @property
    def name(self) -> str:
        return f"t-{self.task_id}-a{self.attempt_no}"

    @classmethod
    def parse(cls, name: str) -> AttemptRef:
        raise NotImplementedError  # ^t-([0-9a-z]{26})-a([1-9][0-9]?)$


def work_branch(task_id: str) -> str:
    return f"aidlc/{task_id}"


# --------------------------------------------------------------------------- task spec (immutable)


class Limits(BaseModel):
    model_config = ConfigDict(frozen=True)
    timeout_s: int = Field(1800, ge=30, le=8 * 3600)  # run wall clock; Kubernetes starts it at admission
    queue_timeout_s: int = Field(1800, ge=10, le=86_400)  # max wait for admission


class TaskSpec(BaseModel):
    """Written by the API once, at run creation. Immutable."""

    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")  # caller's id within the run, e.g. the AIDLC Unit
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=50_000)
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    limits: Limits = Limits()
    max_attempts: int = Field(2, ge=1, le=5)  # auto-retries cover INFRA_FAILED and LOST only


# --------------------------------------------------------------------------- states


class TaskPhase(StrEnum):
    QUEUED = "queued"  # waiting for admission (Kueue holds the Job suspended)
    SCHEDULED = "scheduled"  # admitted, pod not running yet
    RUNNING = "running"
    PUBLISHING = "publishing"  # attempt succeeded, branch not yet published
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in TERMINAL_PHASES


TERMINAL_PHASES = frozenset({TaskPhase.SUCCEEDED, TaskPhase.FAILED, TaskPhase.TIMED_OUT, TaskPhase.CANCELLED})


class SandboxPhase(StrEnum):
    """What a backend can observe about one attempt. Backend-neutral."""

    PENDING_ADMISSION = "pending_admission"  # k8s: Job suspended
    ADMITTED = "admitted"  # k8s: unsuspended, no running pod yet
    RUNNING = "running"
    EXITED_OK = "exited_ok"  # k8s: Job Complete
    EXITED_ERROR = "exited_error"  # k8s: Job Failed, not deadline
    DEADLINE = "deadline"  # k8s: Job Failed, reason DeadlineExceeded
    GONE = "gone"  # backend has no object with this name


LIVE_SANDBOX = frozenset({SandboxPhase.PENDING_ADMISSION, SandboxPhase.ADMITTED, SandboxPhase.RUNNING})


class Observation(BaseModel):
    """One backend read of one attempt. Produced only by a SandboxBackend."""

    model_config = ConfigDict(frozen=True)
    ref_name: str
    phase: SandboxPhase
    digest: OutcomeDigest | None = None  # parsed termination message, if present
    oom_killed: bool = False


class TerminateReason(StrEnum):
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
    INFRA_FAILED = "infra_failed"
    LOST = "lost"  # observed live, then vanished without us deleting it

    @property
    def retryable(self) -> bool:
        return self in {OutcomeKind.INFRA_FAILED, OutcomeKind.LOST}

    @property
    def task_phase(self) -> TaskPhase:
        return {
            OutcomeKind.SUCCEEDED: TaskPhase.PUBLISHING,
            OutcomeKind.TIMED_OUT: TaskPhase.TIMED_OUT,
            OutcomeKind.QUEUE_TIMEOUT: TaskPhase.TIMED_OUT,
            OutcomeKind.CANCELLED: TaskPhase.CANCELLED,
        }.get(self, TaskPhase.FAILED)


class Outcome(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: OutcomeKind
    reason: str = ""


# --------------------------------------------------------------------------- rows the reconciler loads


class AttemptRow(BaseModel):
    """Reconciler-owned."""

    ref: AttemptRef
    phase: SandboxPhase | None  # None = inserted, never observed (crash before create)
    terminate_reason: TerminateReason | None
    outcome: Outcome | None  # set once
    published_sha: str | None  # set once, after the branch is pushed
    created_at: datetime


class TaskRow(BaseModel):
    task_id: str
    run_id: str
    tenant: str
    spec: TaskSpec  # API-owned, immutable
    cancel_requested_at: datetime | None  # API-owned, set once
    phase: TaskPhase  # reconciler-owned
    phase_reason: str


@dataclass(frozen=True)
class TaskSnapshot:
    task: TaskRow
    attempts: tuple[AttemptRow, ...]  # ordered by attempt_no
    live: Observation | None  # backend view of the latest attempt; None = backend has nothing cached
    report: RunnerReport | None  # ingest-owned report for the latest attempt


# --------------------------------------------------------------------------- actions


@dataclass(frozen=True)
class InsertAttempt:
    ref: AttemptRef


@dataclass(frozen=True)
class EnsureSandbox:
    ref: AttemptRef


@dataclass(frozen=True)
class Terminate:
    ref: AttemptRef
    reason: TerminateReason


@dataclass(frozen=True)
class RecordPhase:
    ref: AttemptRef
    phase: SandboxPhase


@dataclass(frozen=True)
class Finalize:
    ref: AttemptRef
    outcome: Outcome


@dataclass(frozen=True)
class DeleteSandbox:
    ref: AttemptRef


@dataclass(frozen=True)
class Publish:
    """Apply the reported patch onto base and push aidlc/<task_id>. Deterministic commit, so idempotent."""

    ref: AttemptRef


@dataclass(frozen=True)
class SetTaskPhase:
    phase: TaskPhase
    reason: str = ""


Action = InsertAttempt | EnsureSandbox | Terminate | RecordPhase | Finalize | DeleteSandbox | Publish | SetTaskPhase


# --------------------------------------------------------------------------- pure decisions


def classify(obs: Observation, terminate_reason: TerminateReason | None, report: RunnerReport | None) -> Outcome | None:
    """Terminal observation -> Outcome. None while the attempt is live.

    digest = obs.digest or report.digest. Precedence, first match wins:
      EXITED_OK and digest.status == succeeded and report present  -> SUCCEEDED
      EXITED_OK otherwise                                           -> INFRA_FAILED (no usable success evidence)
      terminate_reason set, phase in {EXITED_ERROR, DEADLINE, GONE} -> CANCELLED / QUEUE_TIMEOUT / (ORPHAN: CANCELLED)
      DEADLINE                                                      -> TIMED_OUT
      EXITED_ERROR and oom_killed                                   -> OOM
      EXITED_ERROR and digest AGENT_FAILED / CAPPED                 -> AGENT_FAILED / CAPPED
      EXITED_ERROR otherwise                                        -> INFRA_FAILED
      GONE                                                          -> LOST
      live phases                                                   -> None
    """
    raise NotImplementedError


def decide(s: TaskSnapshot, now: datetime) -> list[Action]:
    """The whole lifecycle. Idempotent: on the same snapshot, a second run's actions are no-ops.

    Invariants:
      I1 at most one live attempt per task: attempt n+1 is inserted only in the action list that finalizes n.
      I2 a terminal task phase never changes; terminal tasks only get tidy-up actions.
      I3 completion beats cancel: an attempt that exited OK with a report is SUCCEEDED even if cancel arrived.
      I4 a task reaches SUCCEEDED only after Publish recorded published_sha.

    Pseudocode:
      latest = s.attempts[-1] if s.attempts else None
      if task terminal: Terminate(ORPHAN) if latest observed live; DeleteSandbox if observed not GONE; else []
      if latest is None:
          cancel requested -> [SetTaskPhase(CANCELLED)]
          else -> [InsertAttempt(a1), EnsureSandbox(a1), SetTaskPhase(QUEUED)]
      if latest.outcome:
          SUCCEEDED and published_sha is None -> [Publish(ref), DeleteSandbox if live not GONE]
          SUCCEEDED and published_sha        -> [SetTaskPhase(SUCCEEDED)]
          otherwise                          -> [DeleteSandbox if not GONE, *next_attempt_or_terminal]
      live = s.live or (GONE if latest.phase is not None else -> [EnsureSandbox(ref)])
      want = latest.terminate_reason or CANCELLED if cancel requested
             or QUEUE_TIMEOUT if PENDING_ADMISSION and now - created_at > queue_timeout_s
      if want and live in LIVE_SANDBOX -> [Terminate(ref, want)]   (apply sets reason once, then deletes)
      outcome = classify(live, latest.terminate_reason, s.report)
      None -> RecordPhase if changed, SetTaskPhase(QUEUED|SCHEDULED|RUNNING) if changed
      else -> [Finalize(ref, outcome), *(Publish path or DeleteSandbox + next)]
      next: retryable and attempt_no < max_attempts and no cancel -> InsertAttempt(n+1), EnsureSandbox(n+1), SetTaskPhase(QUEUED)
            else SetTaskPhase(outcome.kind.task_phase, outcome.reason)
    """
    raise NotImplementedError


def hard_deadline_s(spec: TaskSpec) -> int:
    """activeDeadlineSeconds for the Job. Kubernetes restarts this clock on Kueue admission."""
    return spec.limits.timeout_s


def soft_deadline_s(spec: TaskSpec) -> int:
    """When the runner stops the agent and reports partial work."""
    return max(spec.limits.timeout_s - 30, spec.limits.timeout_s // 2)


# --------------------------------------------------------------------------- read-side views


def derive_run_state(task_phases: list[TaskPhase]) -> str:
    """'running' if any non-terminal; 'succeeded' if all succeeded; 'cancelled' if all cancelled;
    'failed' if none succeeded; else 'partial'."""
    raise NotImplementedError
