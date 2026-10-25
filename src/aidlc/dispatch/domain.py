"""Domain core: types and pure functions. No I/O, no Kubernetes, no SQL.

The reconciler gathers a TaskSnapshot, calls `decide`, and applies the returned
actions in order. Every crash point between two actions is a snapshot `decide`
already handles, so running it again converges.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentSpec, ContextFile, ExitCode, OutcomeDigest, RepoRef, RunnerReport

_ATTEMPT_NAME = re.compile(r"^t-([0-9a-z]{26})-a([1-9][0-9]?)$")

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
        match = _ATTEMPT_NAME.match(name)
        if match is None:
            raise ValueError(f"not an attempt name: {name!r}")
        return cls(match.group(1), int(match.group(2)))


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
      EXITED_ERROR and digest.status interrupted (runner soft deadline) -> TIMED_OUT
      EXITED_ERROR and digest AGENT_FAILED / CAPPED                 -> AGENT_FAILED / CAPPED
      EXITED_ERROR otherwise                                        -> INFRA_FAILED
      GONE                                                          -> LOST
      live phases                                                   -> None
    """
    if obs.phase in LIVE_SANDBOX:
        return None
    digest = obs.digest or (report.digest if report else None)
    if obs.phase is SandboxPhase.EXITED_OK:
        if digest is not None and digest.status == "succeeded" and report is not None:
            return Outcome(kind=OutcomeKind.SUCCEEDED)
        return Outcome(kind=OutcomeKind.INFRA_FAILED, reason="exited 0 without a success digest and a stored report")
    if terminate_reason is not None:
        return Outcome(kind=_TERMINATED_AS[terminate_reason][0], reason=_TERMINATED_AS[terminate_reason][1])
    if obs.phase is SandboxPhase.DEADLINE:
        return Outcome(kind=OutcomeKind.TIMED_OUT, reason="hard deadline exceeded")
    if obs.phase is SandboxPhase.EXITED_ERROR:
        if obs.oom_killed:
            return Outcome(kind=OutcomeKind.OOM, reason="runner container was OOM-killed")
        if digest is not None and digest.status == "interrupted":
            return Outcome(kind=OutcomeKind.TIMED_OUT, reason="soft deadline")
        if digest is not None and digest.exit_code in _AGENT_EXITS:
            return Outcome(kind=_AGENT_EXITS[digest.exit_code], reason=digest.reason)
        return Outcome(kind=OutcomeKind.INFRA_FAILED, reason=digest.reason if digest else "exited with an error and no digest")
    return Outcome(kind=OutcomeKind.LOST, reason="sandbox vanished without a terminate request")


_TERMINATED_AS = {
    TerminateReason.CANCELLED: (OutcomeKind.CANCELLED, "cancel requested"),
    TerminateReason.QUEUE_TIMEOUT: (OutcomeKind.QUEUE_TIMEOUT, "not admitted within queue_timeout_s"),
    TerminateReason.ORPHAN: (OutcomeKind.CANCELLED, "sandbox outlived its terminal task"),
}
_AGENT_EXITS = {ExitCode.AGENT_FAILED: OutcomeKind.AGENT_FAILED, ExitCode.CAPPED: OutcomeKind.CAPPED}
_MIRRORED_PHASE = {
    SandboxPhase.PENDING_ADMISSION: TaskPhase.QUEUED,
    SandboxPhase.ADMITTED: TaskPhase.SCHEDULED,
    SandboxPhase.RUNNING: TaskPhase.RUNNING,
}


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
          SUCCEEDED and published_sha is None -> [SetTaskPhase(PUBLISHING) if changed, DeleteSandbox if live not GONE, Publish(ref)]
          SUCCEEDED and published_sha        -> [DeleteSandbox if live not GONE, SetTaskPhase(SUCCEEDED)]
          otherwise                          -> [DeleteSandbox if not GONE, *next_attempt_or_terminal]
      live = s.live or (GONE if latest.phase or latest.terminate_reason is set
                        else -> [Terminate(ref, CANCELLED)] if cancel requested else [EnsureSandbox(ref)])
      want = latest.terminate_reason or CANCELLED if cancel requested
             or QUEUE_TIMEOUT if PENDING_ADMISSION and now - created_at > queue_timeout_s
      if want and live in LIVE_SANDBOX -> [Terminate(ref, want)]   (apply sets reason once, then deletes)
      outcome = classify(live, latest.terminate_reason, s.report)
      None -> RecordPhase if changed, SetTaskPhase(QUEUED|SCHEDULED|RUNNING) if changed
      else -> [Finalize(ref, outcome), *(Publish path or DeleteSandbox + next)]
      next: retryable and attempt_no < max_attempts and no cancel -> InsertAttempt(n+1), EnsureSandbox(n+1), SetTaskPhase(QUEUED)
            else SetTaskPhase(outcome.kind.task_phase, outcome.reason)
      A first observation of a live sandbox (latest.phase is None) re-issues EnsureSandbox, because a crash
      between creating the Job and its Secret leaves a Job that would wait for the Secret forever.
      A retryable outcome with cancel requested ends CANCELLED: the cancel is what stopped the retry.
    """
    task = s.task
    latest = s.attempts[-1] if s.attempts else None
    if task.phase.terminal:
        return _tidy_terminal(latest, s.live)
    if latest is None:
        if task.cancel_requested_at is not None:
            return [SetTaskPhase(TaskPhase.CANCELLED, "cancelled before start")]
        first = AttemptRef(task.task_id, 1)
        return [InsertAttempt(first), EnsureSandbox(first), *_mirror(task, TaskPhase.QUEUED)]
    if latest.outcome is not None:
        return _after_outcome(s, latest, latest.outcome)

    live = s.live
    if live is None and latest.phase is None and latest.terminate_reason is None:
        if task.cancel_requested_at is None:
            return [EnsureSandbox(latest.ref)]
        return [Terminate(latest.ref, TerminateReason.CANCELLED)]
    if live is None:
        live = Observation(ref_name=latest.ref.name, phase=SandboxPhase.GONE)

    want = latest.terminate_reason
    if want is None and task.cancel_requested_at is not None:
        want = TerminateReason.CANCELLED
    if (
        want is None
        and live.phase is SandboxPhase.PENDING_ADMISSION
        and now - latest.created_at > timedelta(seconds=task.spec.limits.queue_timeout_s)
    ):
        want = TerminateReason.QUEUE_TIMEOUT
    if want is not None and live.phase in LIVE_SANDBOX:
        return [Terminate(latest.ref, want)]

    record: list[Action] = [RecordPhase(latest.ref, live.phase)] if live.phase != latest.phase else []
    outcome = classify(live, latest.terminate_reason, s.report)
    if outcome is None:
        heal: list[Action] = [EnsureSandbox(latest.ref)] if latest.phase is None else []
        return [*heal, *record, *_mirror(task, _MIRRORED_PHASE[live.phase])]
    return [*record, Finalize(latest.ref, outcome), *_after_outcome(s, latest, outcome)]


def _mirror(task: TaskRow, phase: TaskPhase) -> list[Action]:
    return [] if task.phase is phase else [SetTaskPhase(phase)]


def _tidy_terminal(latest: AttemptRow | None, live: Observation | None) -> list[Action]:
    if latest is None or live is None or live.phase is SandboxPhase.GONE:
        return []
    if live.phase in LIVE_SANDBOX:
        return [Terminate(latest.ref, TerminateReason.ORPHAN)]
    return [DeleteSandbox(latest.ref)]


def _after_outcome(s: TaskSnapshot, latest: AttemptRow, outcome: Outcome) -> list[Action]:
    task = s.task
    tidy: list[Action] = [DeleteSandbox(latest.ref)] if s.live is not None and s.live.phase is not SandboxPhase.GONE else []
    if outcome.kind is OutcomeKind.SUCCEEDED:
        if latest.published_sha is None:
            return [*_mirror(task, TaskPhase.PUBLISHING), *tidy, Publish(latest.ref)]
        return [*tidy, SetTaskPhase(TaskPhase.SUCCEEDED)]
    cancelled = task.cancel_requested_at is not None
    reason = f"{outcome.kind.value}: {outcome.reason}" if outcome.reason else outcome.kind.value
    if outcome.kind.retryable and not cancelled and latest.ref.attempt_no < task.spec.max_attempts:
        nxt = AttemptRef(task.task_id, latest.ref.attempt_no + 1)
        return [*tidy, InsertAttempt(nxt), EnsureSandbox(nxt), SetTaskPhase(TaskPhase.QUEUED, f"retrying after {reason}")]
    phase = TaskPhase.CANCELLED if outcome.kind.retryable and cancelled else outcome.kind.task_phase
    return [*tidy, SetTaskPhase(phase, reason)]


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
    if any(not phase.terminal for phase in task_phases):
        return "running"
    if all(phase is TaskPhase.SUCCEEDED for phase in task_phases):
        return "succeeded"
    if all(phase is TaskPhase.CANCELLED for phase in task_phases):
        return "cancelled"
    if not any(phase is TaskPhase.SUCCEEDED for phase in task_phases):
        return "failed"
    return "partial"
