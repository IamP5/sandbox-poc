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
`directive_for` every answer ingest gives the runner, and `admit` the one cross-task rule.

The reconciler gathers a TaskSnapshot, calls `decide`, and applies the actions in order. Every crash
point between two actions is a snapshot `decide` already handles, so running it again converges.
"""
from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import (
    AgentSpec,
    Checkpoint,
    Close,
    ContextFile,
    Directive,
    FinalReport,
    Interrupt,
    RepoRef,
    RunTurn,
    TurnBrief,
    TurnReport,
    Wait,
)

_ATTEMPT_NAME = re.compile(r"^t-([0-9a-z]{26})-a([1-9][0-9]?)$")

HEARTBEAT_STALE = timedelta(seconds=60)  # the runner long-polls at least every 20 s
LIST_LAG_GRACE = timedelta(seconds=15)  # a just-bound sandbox may be missing from the server's list
TURN_GRACE = timedelta(seconds=60)  # soft turn deadline, then a hard Terminate
CLOSE_GRACE = timedelta(seconds=120)  # Close sent, then a hard Terminate if no FinalReport arrives
POLL_WAIT_S = 20  # how long ingest parks a long poll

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


class TaskSpec(BaseModel):
    """Written by the API once, at run creation. Immutable."""

    model_config = ConfigDict(frozen=True)
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")  # caller's id within the run, e.g. the AIDLC Unit
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=50_000)  # becomes turn 1
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec = AgentSpec()
    interactive: bool = False  # False = batch: close after turn 1, publish only if it succeeded
    limits: Limits = Limits()
    max_attempts: int = Field(2, ge=1, le=5)  # sandboxes per task; only INFRA_FAILED and LOST retry


# --------------------------------------------------------------------------- states


class TaskPhase(StrEnum):
    QUEUED = "queued"  # no sandbox bound yet (tenant quota, pool growing, or a retry pending)
    STARTING = "starting"  # sandbox bound; runner launching or cloning
    WORKING = "working"  # a turn is running or waiting to be handed out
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
    """Reconciler-owned, except runner_ready_at and runner_seen_at (ingest)."""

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


class TurnRow(BaseModel):
    """API-owned request; published_sha is the reconciler's."""

    turn_no: int
    instruction: str
    actor: str
    interrupt: bool  # stop the running turn and run this one next
    created_at: datetime
    published_sha: str | None = None


class TurnRunRow(BaseModel):
    """Ingest-owned: a turn handed to an attempt's runner, and its report once in."""

    turn_no: int
    attempt_no: int
    started_at: datetime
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


def admit(waiting: Iterable[tuple[str, str, datetime]], live: dict[str, int], quota: dict[str, int]) -> frozenset[str]:
    """Tenant fairness. waiting = (tenant, task_id, attempt.created_at) for every unbound latest attempt;
    live = bound attempts without an outcome, per tenant. FIFO per tenant up to its quota."""
    admitted: set[str] = set()
    room = {tenant: quota.get(tenant, 0) - live.get(tenant, 0) for tenant in quota}
    for tenant, task_id, _created in sorted(waiting, key=lambda w: w[2]):
        if room.get(tenant, 0) > 0:
            admitted.add(task_id)
            room[tenant] -= 1
    return frozenset(admitted)


# --------------------------------------------------------------------------- turns and checkpoints


def done_turns(s: TaskSnapshot) -> dict[int, TurnRunRow]:
    """turn_no -> the run whose report finished it. An `infra` report does not finish a turn: the
    runner exits INFRA after sending it, and the next attempt runs the turn again."""
    return {r.turn_no: r for r in s.turn_runs if r.report is not None and r.report.status != "infra"}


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
    attempt's closed FinalReport. Batch: turn 1, only if it succeeded."""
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
    """Terminal phase of a closed session. Interactive: succeeded. Batch: turn 1 decides."""
    latest = s.attempts[-1] if s.attempts else None
    reason = why or (f"closed: {latest.close_reason.value}" if latest and latest.close_reason else "closed")
    if s.task.spec.interactive:
        return TaskPhase.SUCCEEDED, reason
    first = done_turns(s).get(1)
    if first is None:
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
      I3 turns run strictly in turn_no order, one at a time per task (directive_for).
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
    if want is None and running is not None and running.started_at + timedelta(seconds=limits.turn_timeout_s) + TURN_GRACE < now:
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

    pending = pending_turns(s)
    closing = latest.close_reason is not None
    if not closing:
        why = _close_why(s, latest, running, pending, session_end, now)
        # A graceful close waits for the running turn. A deadline interrupts it (directive_for does that).
        if why is not None and (running is None or why is CloseReason.DEADLINE):
            acts.append(RequestClose(latest.ref, why))
            closing = True
    if closing:
        phase = TaskPhase.CLOSING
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
    if session_end < now:
        return CloseReason.DEADLINE
    if task.spec.interactive and running is None and not pending and latest.runner_ready_at is not None:
        if last_activity(s, latest) + timedelta(seconds=task.spec.limits.idle_timeout_s) < now:
            return CloseReason.IDLE
    return None


def last_activity(s: TaskSnapshot, latest: AttemptRow) -> datetime:
    """Idle clock: the newest of a turn request, a turn report, the runner becoming ready, a controller lease."""
    times = [t.created_at for t in s.turns]
    times += [r.received_at for r in s.turn_runs if r.received_at is not None]
    times += [x for x in (latest.runner_ready_at, s.controller_until) if x is not None]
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
        if latest.ref.attempt_no < task.spec.max_attempts:
            nxt = AttemptRef(task.task_id, latest.ref.attempt_no + 1)
            return [*tidy, InsertAttempt(nxt, head_sha(s)), SetTaskPhase(TaskPhase.QUEUED, f"retrying after {reason}")]
        return [*tidy, SetTaskPhase(TaskPhase.FAILED, reason)]
    if outcome.kind is OutcomeKind.CANCELLED:
        return [*tidy, SetTaskPhase(TaskPhase.CANCELLED, reason)]
    return [*tidy, SetTaskPhase(TaskPhase.TIMED_OUT, reason)]


def directive_for(
    spec: TaskSpec,
    attempt: AttemptRow,
    turns: tuple[TurnRow, ...],
    runs: tuple[TurnRunRow, ...],
    current: int | None,
) -> tuple[Directive, TurnRow | None]:
    """What the runner's poll gets, and the turn ingest must record as handed out (if any).

    `runs` are every attempt's runs; `current` is the turn the runner says it is running (None = none).
    A projection of rows, never a policy of its own: close and deadlines are decided by `decide`.
    """
    done = {r.turn_no for r in runs if r.report is not None and r.report.status != "infra"}
    mine = [r for r in runs if r.attempt_no == attempt.ref.attempt_no]
    running = next((r for r in mine if r.report is None), None)
    if running is not None:
        later_interrupt = any(t.interrupt and t.turn_no > running.turn_no for t in turns)
        if attempt.close_reason is CloseReason.DEADLINE or later_interrupt:
            return Interrupt(turn_no=running.turn_no), None
        if current != running.turn_no:  # the runner lost it (restart, lost response): hand it out again
            turn = next(t for t in turns if t.turn_no == running.turn_no)
            return _run(spec, turn, turns, runs, mine), None
        return Wait(), None
    if attempt.close_reason is not None:
        return Close(reason=attempt.close_reason.value), None
    handed = {r.turn_no for r in mine}
    nxt = next((t for t in turns if t.turn_no not in done and t.turn_no not in handed), None)
    if nxt is None:
        return Wait(), None
    return _run(spec, nxt, turns, runs, mine), nxt


def _run(spec: TaskSpec, turn: TurnRow, turns: tuple[TurnRow, ...], runs: tuple[TurnRunRow, ...], mine: list[TurnRunRow]) -> RunTurn:
    """History briefs go only to an attempt's first turn after a retry: the agent's own session died."""
    history: tuple[TurnBrief, ...] = ()
    if not [r for r in mine if r.turn_no != turn.turn_no]:
        by_no = {t.turn_no: t for t in turns}
        history = tuple(
            TurnBrief(turn_no=r.turn_no, instruction=by_no[r.turn_no].instruction, summary=r.report.summary)
            for r in sorted(runs, key=lambda r: r.turn_no)
            if r.report is not None and r.report.status != "infra" and r.turn_no < turn.turn_no
        )
    return RunTurn(turn_no=turn.turn_no, instruction=turn.instruction, timeout_s=spec.limits.turn_timeout_s, history=history)


def accepts_follow_up(spec: TaskSpec, phase: TaskPhase, cancel_requested: bool, close_requested: bool, closing: bool) -> str | None:
    """Why the API refuses a follow-up turn, or None. Checked under the task row lock."""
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
