"""The task state machine as one pure function.

Every actor that can change a task (HTTP cancel, claim, runner result, Job watch, deadline sweep,
lease sweep, queue-TTL sweep) turns what it saw into a `Signal`, and the ledger feeds it through
`decide` under a row lock. That gives:

- One place where lifecycle rules live (no rule duplicated in a handler or the reconciler).
- Idempotency for free: a duplicate, late, or stale-attempt signal returns `None` (no-op).
- Fencing: every attempt-scoped signal carries `attempt`; a mismatch with the current attempt
  is a no-op, so a zombie pod from attempt 1 can never move a task that is on attempt 2.
- Exhaustive race tests without a cluster: (snapshot, signal) -> decision tables.

Effects are re-derivable from state, so losing them in a crash only delays convergence:
  - every Queued task must have a live launch  -> reconciler calls backend.ensure_started(all queued)
  - every live workload must map to an Active attempt -> reconciler terminates the rest
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from .domain import ArtifactRef, RunnerResult, TaskSnapshot, WorkloadRef, ProfileName, TaskId

# ---------------------------------------------------------------------------------------------
# Signals: facts observed by some actor. Past tense. Carry the attempt they are about.
# ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class CancelRequested:
    by: str  # subject from the caller's token, recorded in the state event


@dataclass(frozen=True)
class Claimed:
    attempt: int  # must equal Queued.next_attempt, else no-op (a duplicate ticket lost the race)
    workload: WorkloadRef
    lease_hash: bytes


@dataclass(frozen=True)
class RunnerStarted:
    attempt: int


@dataclass(frozen=True)
class ResultPosted:
    attempt: int
    result: RunnerResult
    patch: ArtifactRef | None  # resolved by the ledger from result.patch_sha256


class ExitReason(StrEnum):
    COMPLETED = "completed"  # Job Complete; if no result was posted first, the runner is buggy -> lost
    FAILED = "failed"  # pod failed: OOMKilled, crash, eviction, node loss
    DEADLINE_EXCEEDED = "deadline_exceeded"  # Job activeDeadlineSeconds backstop fired
    VANISHED = "vanished"  # Job gone on relist without us deleting it


@dataclass(frozen=True)
class WorkloadExited:
    attempt: int
    reason: ExitReason


@dataclass(frozen=True)
class LeaseStale:
    attempt: int  # no runner call for policy.lease_stale_after (hung pod, partition)


@dataclass(frozen=True)
class DeadlinePassed:
    attempt: int  # now > attempt.deadline_at + policy.deadline_grace


@dataclass(frozen=True)
class QueueTtlPassed:
    pass


Signal = (
    CancelRequested
    | Claimed
    | RunnerStarted
    | ResultPosted
    | WorkloadExited
    | LeaseStale
    | DeadlinePassed
    | QueueTtlPassed
)

# ---------------------------------------------------------------------------------------------
# Effects: what the shell must do after commit. Idempotent; safe to repeat; safe to lose.
# ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class EnsureStarted:
    task_id: TaskId
    attempt: int
    profile: ProfileName


@dataclass(frozen=True)
class Terminate:
    workload: WorkloadRef


Effect = EnsureStarted | Terminate


@dataclass(frozen=True)
class Decision:
    next: TaskSnapshot
    effects: tuple[Effect, ...]
    state_event: dict[str, object]  # body of the task.state event appended in the same tx


@dataclass(frozen=True)
class Policy:
    max_attempts: int = 2  # infra failures only; agent failures and timeouts are terminal
    lease_stale_after: timedelta = timedelta(seconds=90)  # runner heartbeats every 15s
    deadline_grace: timedelta = timedelta(seconds=30)  # runner self-stops at deadline - 20s


def decide(task: TaskSnapshot, signal: Signal, now: datetime, policy: Policy) -> Decision | None:
    """Pure transition function. `None` means no-op (duplicate, stale attempt, or terminal task).

    TODO transition table (anything not listed -> None):

      Queued   + Claimed(a == next_attempt)      -> Active(STARTING, attempt a, deadline = now + timeout)
      Queued   + Claimed(a != next_attempt)      -> None   (duplicate ticket; claim handler skips)
      Queued   + CancelRequested                 -> Terminal(CANCELLED, USER_CANCELLED)
                                                    no effect: the orphan ticket is skipped at claim
      Queued   + QueueTtlPassed                  -> Terminal(TIMED_OUT, QUEUE_TTL)

      Active(STARTING) + RunnerStarted(a)        -> Active(RUNNING)
      Active   + ResultPosted(a, succeeded)      -> Terminal(SUCCEEDED) + Terminate (fence; pod exits anyway)
      Active   + ResultPosted(a, failed)         -> Terminal(FAILED, AGENT_ERROR) + Terminate
      Active   + ResultPosted(a, capped)         -> Terminal(FAILED, AGENT_CAPPED) + Terminate
      Active   + ResultPosted(a, timed_out)      -> Terminal(TIMED_OUT, DEADLINE) + Terminate (keeps partial patch)
      Active   + CancelRequested                 -> Terminal(CANCELLED, USER_CANCELLED) + Terminate
      Active   + DeadlinePassed(a)               -> Terminal(TIMED_OUT, DEADLINE) + Terminate
      Active   + WorkloadExited(a, DEADLINE_EXCEEDED) -> Terminal(TIMED_OUT, DEADLINE)
      Active   + WorkloadExited(a, other) | LeaseStale(a):
                 a < max_attempts -> Queued(next_attempt = a + 1) + Terminate + EnsureStarted(a + 1)
                 else             -> Terminal(FAILED, INFRA_LOST) + Terminate

      Active   + any attempt-scoped signal with a != attempt.no -> None (fencing)
      Terminal + anything                        -> None (terminal states are immutable)

    Lease validity is derived, never stored as a flag: a lease authenticates iff its attempt is
    the task's current attempt and the task is Active. Every terminal or requeue transition
    therefore revokes the old lease with no extra write.
    """
    raise NotImplementedError
