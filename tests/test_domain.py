from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from aidlc.contracts import ExitCode, OutcomeDigest, RepoRef, RunnerReport
from aidlc.dispatch.domain import (
    LIVE_SANDBOX,
    AttemptRef,
    AttemptRow,
    DeleteSandbox,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    Limits,
    Observation,
    Outcome,
    OutcomeKind,
    Publish,
    RecordPhase,
    SandboxPhase,
    SetTaskPhase,
    TaskPhase,
    TaskRow,
    TaskSnapshot,
    TaskSpec,
    Terminate,
    TerminateReason,
    classify,
    decide,
    derive_run_state,
    soft_deadline_s,
)

TASK_ID = "01jbx3k9q2w8e5r7t6y4u1i0p9"
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
P = SandboxPhase
TP = TaskPhase
K = OutcomeKind


def ref(n: int = 1) -> AttemptRef:
    return AttemptRef(TASK_ID, n)


def spec(max_attempts: int = 2) -> TaskSpec:
    return TaskSpec(
        key="orders",
        repo=RepoRef(name="demo"),
        instruction="do it",
        limits=Limits(timeout_s=600, queue_timeout_s=1800),
        max_attempts=max_attempts,
    )


def task(phase: TaskPhase = TP.QUEUED, cancel: bool = False, max_attempts: int = 2) -> TaskRow:
    return TaskRow(
        task_id=TASK_ID,
        run_id="01jbx2aaaaaaaaaaaaaaaaaaaa",
        tenant="acme",
        spec=spec(max_attempts),
        cancel_requested_at=T0 if cancel else None,
        phase=phase,
        phase_reason="",
    )


def attempt(n=1, phase=None, reason=None, outcome=None, sha=None) -> AttemptRow:
    return AttemptRow(
        ref=ref(n), phase=phase, terminate_reason=reason, outcome=outcome, published_sha=sha, created_at=T0
    )


def digest(code: ExitCode, status: str, reason: str = "") -> OutcomeDigest:
    return OutcomeDigest(exit_code=code, status=status, reason=reason)


OK_DIGEST = digest(ExitCode.OK, "succeeded")
FAIL_DIGEST = digest(ExitCode.AGENT_FAILED, "agent_failed", "tests failed")
CAP_DIGEST = digest(ExitCode.CAPPED, "capped", "max turns")
INFRA_DIGEST = digest(ExitCode.INFRA, "infra", "gateway unreachable")
SIGTERM_DIGEST = digest(ExitCode.SIGTERM, "interrupted")


def report(d: OutcomeDigest = OK_DIGEST) -> RunnerReport:
    return RunnerReport(digest=d, base_sha="b" * 40, patch="diff --git a/x b/x\n", summary="done", files_changed=1)


def obs(phase: SandboxPhase, n: int = 1, d: OutcomeDigest | None = None, oom: bool = False) -> Observation:
    return Observation(ref_name=ref(n).name, phase=phase, digest=d, oom_killed=oom)


def snap(t: TaskRow, attempts=(), live=None, rep=None) -> TaskSnapshot:
    return TaskSnapshot(task=t, attempts=tuple(attempts), live=live, report=rep)


def outcome(kind: OutcomeKind, reason: str = "") -> Outcome:
    return Outcome(kind=kind, reason=reason)


LATER = T0 + timedelta(seconds=60)
PAST_QUEUE_TIMEOUT = T0 + timedelta(seconds=1801)

DECIDE_CASES = [
    ("new task starts attempt 1", snap(task()), LATER, [InsertAttempt(ref()), EnsureSandbox(ref())]),
    (
        "cancel before any attempt",
        snap(task(cancel=True)),
        LATER,
        [SetTaskPhase(TP.CANCELLED, "cancelled before start")],
    ),
    ("crash after InsertAttempt, before the Job", snap(task(), [attempt()]), LATER, [EnsureSandbox(ref())]),
    (
        "cancel after InsertAttempt, before the Job was ever seen",
        snap(task(cancel=True), [attempt()]),
        LATER,
        [Terminate(ref(), TerminateReason.CANCELLED)],
    ),
    (
        "terminated before its first observation: never re-created",
        snap(task(cancel=True), [attempt(reason=TerminateReason.CANCELLED)]),
        LATER,
        [
            RecordPhase(ref(), P.GONE),
            Finalize(ref(), outcome(K.CANCELLED, "cancel requested")),
            SetTaskPhase(TP.CANCELLED, "cancelled: cancel requested"),
        ],
    ),
    (
        "crash between Job and Secret create: first observation re-ensures",
        snap(task(), [attempt()], obs(P.PENDING_ADMISSION)),
        LATER,
        [EnsureSandbox(ref()), RecordPhase(ref(), P.PENDING_ADMISSION)],
    ),
    ("waiting for admission, nothing changed", snap(task(), [attempt(phase=P.PENDING_ADMISSION)], obs(P.PENDING_ADMISSION)), LATER, []),
    (
        "Kueue admitted",
        snap(task(), [attempt(phase=P.PENDING_ADMISSION)], obs(P.ADMITTED)),
        LATER,
        [RecordPhase(ref(), P.ADMITTED), SetTaskPhase(TP.SCHEDULED)],
    ),
    (
        "pod running",
        snap(task(TP.SCHEDULED), [attempt(phase=P.ADMITTED)], obs(P.RUNNING)),
        LATER,
        [RecordPhase(ref(), P.RUNNING), SetTaskPhase(TP.RUNNING)],
    ),
    (
        "Kueue preempted: back to queued",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.PENDING_ADMISSION)),
        LATER,
        [RecordPhase(ref(), P.PENDING_ADMISSION), SetTaskPhase(TP.QUEUED)],
    ),
    (
        "queue timeout fires",
        snap(task(), [attempt(phase=P.PENDING_ADMISSION)], obs(P.PENDING_ADMISSION)),
        PAST_QUEUE_TIMEOUT,
        [Terminate(ref(), TerminateReason.QUEUE_TIMEOUT)],
    ),
    (
        "queue timeout does not apply once admitted",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.RUNNING)),
        PAST_QUEUE_TIMEOUT,
        [],
    ),
    (
        "cancel while running",
        snap(task(TP.RUNNING, cancel=True), [attempt(phase=P.RUNNING)], obs(P.RUNNING)),
        LATER,
        [Terminate(ref(), TerminateReason.CANCELLED)],
    ),
    (
        "crash between setting terminate_reason and the delete",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING, reason=TerminateReason.QUEUE_TIMEOUT)], obs(P.RUNNING)),
        LATER,
        [Terminate(ref(), TerminateReason.QUEUE_TIMEOUT)],
    ),
    (
        "terminated sandbox gone",
        snap(task(TP.RUNNING, cancel=True), [attempt(phase=P.RUNNING, reason=TerminateReason.CANCELLED)]),
        LATER,
        [
            RecordPhase(ref(), P.GONE),
            Finalize(ref(), outcome(K.CANCELLED, "cancel requested")),
            SetTaskPhase(TP.CANCELLED, "cancelled: cancel requested"),
        ],
    ),
    (
        "terminated sandbox exited 143",
        snap(
            task(TP.RUNNING, cancel=True),
            [attempt(phase=P.RUNNING, reason=TerminateReason.CANCELLED)],
            obs(P.EXITED_ERROR, d=SIGTERM_DIGEST),
        ),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.CANCELLED, "cancel requested")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.CANCELLED, "cancelled: cancel requested"),
        ],
    ),
    (
        "queue-timed-out sandbox gone",
        snap(task(), [attempt(phase=P.PENDING_ADMISSION, reason=TerminateReason.QUEUE_TIMEOUT)]),
        PAST_QUEUE_TIMEOUT,
        [
            RecordPhase(ref(), P.GONE),
            Finalize(ref(), outcome(K.QUEUE_TIMEOUT, "not admitted within queue_timeout_s")),
            SetTaskPhase(TP.TIMED_OUT, "queue_timeout: not admitted within queue_timeout_s"),
        ],
    ),
    (
        "success: finalize, then publish",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_OK, d=OK_DIGEST), report()),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_OK),
            Finalize(ref(), outcome(K.SUCCEEDED)),
            SetTaskPhase(TP.PUBLISHING),
            DeleteSandbox(ref()),
            Publish(ref()),
        ],
    ),
    (
        "completion beats cancel",
        snap(task(TP.RUNNING, cancel=True), [attempt(phase=P.RUNNING)], obs(P.EXITED_OK, d=OK_DIGEST), report()),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_OK),
            Finalize(ref(), outcome(K.SUCCEEDED)),
            SetTaskPhase(TP.PUBLISHING),
            DeleteSandbox(ref()),
            Publish(ref()),
        ],
    ),
    (
        "termination message lost: report digest classifies success",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_OK), report()),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_OK),
            Finalize(ref(), outcome(K.SUCCEEDED)),
            SetTaskPhase(TP.PUBLISHING),
            DeleteSandbox(ref()),
            Publish(ref()),
        ],
    ),
    (
        "crash after Finalize, before Publish",
        snap(task(TP.RUNNING), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED))], obs(P.EXITED_OK), report()),
        LATER,
        [SetTaskPhase(TP.PUBLISHING), DeleteSandbox(ref()), Publish(ref())],
    ),
    (
        "crash after DeleteSandbox, before Publish",
        snap(task(TP.PUBLISHING), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED))], None, report()),
        LATER,
        [Publish(ref())],
    ),
    (
        "published: succeeded",
        snap(task(TP.PUBLISHING), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED), sha="c" * 40)], None, report()),
        LATER,
        [SetTaskPhase(TP.SUCCEEDED)],
    ),
    (
        "cancel during publishing does not stop the publish",
        snap(task(TP.PUBLISHING, cancel=True), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED))], None, report()),
        LATER,
        [Publish(ref())],
    ),
    (
        "exit 0 without a stored report retries",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_OK, d=OK_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_OK),
            Finalize(ref(), outcome(K.INFRA_FAILED, "exited 0 without a success digest and a stored report")),
            DeleteSandbox(ref()),
            InsertAttempt(ref(2)),
            EnsureSandbox(ref(2)),
            SetTaskPhase(TP.QUEUED, "retrying after infra_failed: exited 0 without a success digest and a stored report"),
        ],
    ),
    (
        "infra failure retries as attempt 2",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, d=INFRA_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.INFRA_FAILED, "gateway unreachable")),
            DeleteSandbox(ref()),
            InsertAttempt(ref(2)),
            EnsureSandbox(ref(2)),
            SetTaskPhase(TP.QUEUED, "retrying after infra_failed: gateway unreachable"),
        ],
    ),
    (
        "infra failure on the last attempt fails the task",
        snap(task(TP.RUNNING), [attempt(1, P.EXITED_ERROR, outcome=outcome(K.INFRA_FAILED)), attempt(2, P.RUNNING)], obs(P.EXITED_ERROR, 2)),
        LATER,
        [
            RecordPhase(ref(2), P.EXITED_ERROR),
            Finalize(ref(2), outcome(K.INFRA_FAILED, "exited with an error and no digest")),
            DeleteSandbox(ref(2)),
            SetTaskPhase(TP.FAILED, "infra_failed: exited with an error and no digest"),
        ],
    ),
    (
        "crash after Finalize of a retryable outcome, before InsertAttempt",
        snap(task(TP.RUNNING), [attempt(phase=P.EXITED_ERROR, outcome=outcome(K.INFRA_FAILED, "x"))]),
        LATER,
        [InsertAttempt(ref(2)), EnsureSandbox(ref(2)), SetTaskPhase(TP.QUEUED, "retrying after infra_failed: x")],
    ),
    (
        "agent failure is terminal",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, d=FAIL_DIGEST), report(FAIL_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.AGENT_FAILED, "tests failed")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.FAILED, "agent_failed: tests failed"),
        ],
    ),
    (
        "termination message lost: report digest classifies agent failure",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR), report(FAIL_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.AGENT_FAILED, "tests failed")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.FAILED, "agent_failed: tests failed"),
        ],
    ),
    (
        "cap hit is terminal",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, d=CAP_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.CAPPED, "max turns")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.FAILED, "capped: max turns"),
        ],
    ),
    (
        "OOM is terminal",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, oom=True)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.OOM, "runner container was OOM-killed")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.FAILED, "oom: runner container was OOM-killed"),
        ],
    ),
    (
        "runner soft deadline: timed out, partial patch not published",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, d=SIGTERM_DIGEST), report(SIGTERM_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.TIMED_OUT, "soft deadline")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.TIMED_OUT, "timed_out: soft deadline"),
        ],
    ),
    (
        "hard deadline",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)], obs(P.DEADLINE, d=SIGTERM_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.DEADLINE),
            Finalize(ref(), outcome(K.TIMED_OUT, "hard deadline exceeded")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.TIMED_OUT, "timed_out: hard deadline exceeded"),
        ],
    ),
    (
        "Job deleted out of band: lost, retried",
        snap(task(TP.RUNNING), [attempt(phase=P.RUNNING)]),
        LATER,
        [
            RecordPhase(ref(), P.GONE),
            Finalize(ref(), outcome(K.LOST, "sandbox vanished without a terminate request")),
            InsertAttempt(ref(2)),
            EnsureSandbox(ref(2)),
            SetTaskPhase(TP.QUEUED, "retrying after lost: sandbox vanished without a terminate request"),
        ],
    ),
    (
        "lost while cancel requested ends cancelled, not retried",
        snap(task(TP.RUNNING, cancel=True), [attempt(phase=P.RUNNING)]),
        LATER,
        [
            RecordPhase(ref(), P.GONE),
            Finalize(ref(), outcome(K.LOST, "sandbox vanished without a terminate request")),
            SetTaskPhase(TP.CANCELLED, "lost: sandbox vanished without a terminate request"),
        ],
    ),
    (
        "agent failure while cancel requested stays a failure",
        snap(task(TP.RUNNING, cancel=True), [attempt(phase=P.RUNNING)], obs(P.EXITED_ERROR, d=FAIL_DIGEST)),
        LATER,
        [
            RecordPhase(ref(), P.EXITED_ERROR),
            Finalize(ref(), outcome(K.AGENT_FAILED, "tests failed")),
            DeleteSandbox(ref()),
            SetTaskPhase(TP.FAILED, "agent_failed: tests failed"),
        ],
    ),
    (
        "terminal task with a live sandbox: terminate the orphan",
        snap(task(TP.FAILED), [attempt(phase=P.RUNNING, outcome=outcome(K.AGENT_FAILED))], obs(P.RUNNING)),
        LATER,
        [Terminate(ref(), TerminateReason.ORPHAN)],
    ),
    (
        "crash after terminal phase, before DeleteSandbox",
        snap(task(TP.SUCCEEDED), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED), sha="c" * 40)], obs(P.EXITED_OK)),
        LATER,
        [DeleteSandbox(ref())],
    ),
    ("terminal task, nothing left", snap(task(TP.CANCELLED, cancel=True)), LATER, []),
    (
        "terminal task ignores a later cancel",
        snap(task(TP.SUCCEEDED, cancel=True), [attempt(phase=P.EXITED_OK, outcome=outcome(K.SUCCEEDED), sha="c" * 40)]),
        LATER,
        [],
    ),
]


@pytest.mark.parametrize(("snapshot", "now", "expected"), [c[1:] for c in DECIDE_CASES], ids=[c[0] for c in DECIDE_CASES])
def test_decide(snapshot: TaskSnapshot, now: datetime, expected: list) -> None:
    assert decide(snapshot, now) == expected


CLASSIFY_CASES = [
    ("live is undecided", obs(P.RUNNING), None, None, None),
    ("pending is undecided even if terminating", obs(P.PENDING_ADMISSION), TerminateReason.CANCELLED, None, None),
    ("ok with digest and report", obs(P.EXITED_OK, d=OK_DIGEST), None, report(), K.SUCCEEDED),
    ("ok beats a terminate reason", obs(P.EXITED_OK, d=OK_DIGEST), TerminateReason.CANCELLED, report(), K.SUCCEEDED),
    ("ok without report", obs(P.EXITED_OK, d=OK_DIGEST), None, None, K.INFRA_FAILED),
    ("ok with failure digest", obs(P.EXITED_OK, d=FAIL_DIGEST), None, report(FAIL_DIGEST), K.INFRA_FAILED),
    ("orphan terminate classifies as cancelled", obs(P.GONE), TerminateReason.ORPHAN, None, K.CANCELLED),
    ("terminate reason beats deadline", obs(P.DEADLINE), TerminateReason.CANCELLED, None, K.CANCELLED),
    ("deadline", obs(P.DEADLINE), None, None, K.TIMED_OUT),
    ("oom beats the digest", obs(P.EXITED_ERROR, d=FAIL_DIGEST, oom=True), None, None, K.OOM),
    ("termination digest beats report digest", obs(P.EXITED_ERROR, d=CAP_DIGEST), None, report(FAIL_DIGEST), K.CAPPED),
    ("runner soft deadline", obs(P.EXITED_ERROR, d=SIGTERM_DIGEST), None, report(SIGTERM_DIGEST), K.TIMED_OUT),
    ("soft deadline digest only in the report", obs(P.EXITED_ERROR), None, report(SIGTERM_DIGEST), K.TIMED_OUT),
    ("our terminate beats the soft deadline", obs(P.EXITED_ERROR, d=SIGTERM_DIGEST), TerminateReason.CANCELLED, None, K.CANCELLED),
    ("exit 143 without any digest", obs(P.EXITED_ERROR), None, None, K.INFRA_FAILED),
    ("gone without our reason", obs(P.GONE), None, None, K.LOST),
]


@pytest.mark.parametrize(("o", "reason", "rep", "kind"), [c[1:] for c in CLASSIFY_CASES], ids=[c[0] for c in CLASSIFY_CASES])
def test_classify(o, reason, rep, kind) -> None:
    result = classify(o, reason, rep)
    assert (result.kind if result else None) == kind


@pytest.mark.parametrize(
    ("phases", "state"),
    [
        ([TP.SUCCEEDED, TP.RUNNING], "running"),
        ([TP.SUCCEEDED, TP.PUBLISHING], "running"),
        ([TP.SUCCEEDED, TP.SUCCEEDED], "succeeded"),
        ([TP.CANCELLED, TP.CANCELLED], "cancelled"),
        ([TP.CANCELLED, TP.FAILED, TP.TIMED_OUT], "failed"),
        ([TP.SUCCEEDED, TP.FAILED], "partial"),
    ],
)
def test_derive_run_state(phases, state) -> None:
    assert derive_run_state(phases) == state


def test_attempt_name_round_trips() -> None:
    assert AttemptRef.parse(ref(3).name) == ref(3)


@pytest.mark.parametrize("name", ["t-short-a1", f"t-{TASK_ID}-a0", f"t-{TASK_ID.upper()}-a1", f"t-{TASK_ID}-a100", f"x-{TASK_ID}-a1"])
def test_attempt_name_rejects(name: str) -> None:
    with pytest.raises(ValueError):
        AttemptRef.parse(name)


def test_soft_deadline_leaves_room_before_the_hard_one() -> None:
    assert soft_deadline_s(spec()) == 570


# --------------------------------------------------------------------------- simulated world


@dataclass
class Job:
    phase: SandboxPhase
    digest: OutcomeDigest | None = None
    oom: bool = False
    terminating: bool = False


@dataclass
class World:
    phase: TaskPhase = TP.QUEUED
    reason: str = ""
    cancel_at: datetime | None = None
    max_attempts: int = 2
    now: datetime = T0
    attempts: dict[int, dict] = field(default_factory=dict)
    reports: dict[int, RunnerReport] = field(default_factory=dict)
    jobs: dict[int, Job] = field(default_factory=dict)

    @property
    def latest(self) -> int | None:
        return max(self.attempts) if self.attempts else None

    def snapshot(self) -> TaskSnapshot:
        row = task(self.phase, max_attempts=self.max_attempts).model_copy(
            update={"cancel_requested_at": self.cancel_at, "phase_reason": self.reason}
        )
        rows = tuple(AttemptRow(ref=ref(n), **self.attempts[n]) for n in sorted(self.attempts))
        n = self.latest
        job = self.jobs.get(n) if n else None
        live = Observation(ref_name=ref(n).name, phase=job.phase, digest=job.digest, oom_killed=job.oom) if job else None
        return TaskSnapshot(task=row, attempts=rows, live=live, report=self.reports.get(n) if n else None)

    def key(self) -> str:
        return repr((self.phase, self.reason, self.attempts, self.reports, self.jobs))

    def apply(self, action) -> None:
        match action:
            case InsertAttempt(r):
                self.attempts.setdefault(
                    r.attempt_no,
                    {"phase": None, "terminate_reason": None, "outcome": None, "published_sha": None, "created_at": self.now},
                )
            case EnsureSandbox(r):
                self.jobs.setdefault(r.attempt_no, Job(P.PENDING_ADMISSION))
            case Terminate(r, why):
                row = self.attempts[r.attempt_no]
                row["terminate_reason"] = row["terminate_reason"] or why
                if r.attempt_no in self.jobs:
                    self.jobs[r.attempt_no].terminating = True
            case RecordPhase(r, phase):
                self.attempts[r.attempt_no]["phase"] = phase
            case Finalize(r, out):
                row = self.attempts[r.attempt_no]
                row["outcome"] = row["outcome"] or out
            case DeleteSandbox(r):
                self.jobs.pop(r.attempt_no, None)
            case Publish(r):
                assert r.attempt_no in self.reports, "publish needs a stored report"
                assert self.attempts[r.attempt_no]["outcome"].kind is K.SUCCEEDED, "only a success publishes"
                row = self.attempts[r.attempt_no]
                row["published_sha"] = row["published_sha"] or f"sha{r.attempt_no}"
            case SetTaskPhase(phase, why):
                if not self.phase.terminal:
                    self.phase, self.reason = phase, why

    def tick(self, crash_after: int | None = None) -> bool:
        before = self.key()
        actions = decide(self.snapshot(), self.now)
        for action in actions[:crash_after]:
            self.apply(action)
        return self.key() != before

    def settle(self) -> int:
        for rounds in range(10):
            if not self.tick():
                return rounds
        raise AssertionError("decide did not reach a fixpoint")

    def exit_job(self, phase: SandboxPhase, d: OutcomeDigest | None = None, rep: RunnerReport | None = None, oom=False):
        n = self.latest
        job = self.jobs.get(n) if n else None
        if job is None or job.phase not in (P.ADMITTED, P.RUNNING):
            return
        if rep is not None:
            self.reports[n] = rep
        job.phase, job.digest, job.oom = phase, d, oom

    def external(self, event: str) -> None:
        n = self.latest
        job = self.jobs.get(n) if n else None
        match event:
            case "admit" if job and job.phase is P.PENDING_ADMISSION and not job.terminating:
                job.phase = P.ADMITTED
            case "start" if job and job.phase is P.ADMITTED:
                job.phase = P.RUNNING
            case "finish_ok":
                self.exit_job(P.EXITED_OK, OK_DIGEST, report())
            case "finish_ok_message_lost":
                self.exit_job(P.EXITED_OK, None, report())
            case "finish_ok_report_lost":
                self.exit_job(P.EXITED_OK, OK_DIGEST)
            case "agent_fail":
                self.exit_job(P.EXITED_ERROR, FAIL_DIGEST, report(FAIL_DIGEST))
            case "capped":
                self.exit_job(P.EXITED_ERROR, CAP_DIGEST, report(CAP_DIGEST))
            case "infra":
                self.exit_job(P.EXITED_ERROR, INFRA_DIGEST)
            case "oom":
                self.exit_job(P.EXITED_ERROR, None, oom=True)
            case "deadline":
                self.exit_job(P.DEADLINE, SIGTERM_DIGEST)
            case "soft_deadline":
                self.exit_job(P.EXITED_ERROR, SIGTERM_DIGEST, report(SIGTERM_DIGEST))
            case "sigterm_exit" if job and job.terminating and job.phase in LIVE_SANDBOX:
                job.phase, job.digest = P.EXITED_ERROR, SIGTERM_DIGEST
            case "terminated_gone" if job and job.terminating:
                del self.jobs[n]
            case "vanish" if job:
                del self.jobs[n]
            case "ttl" if job and job.phase not in LIVE_SANDBOX:
                del self.jobs[n]
            case "cancel" if self.cancel_at is None and not self.phase.terminal:
                self.cancel_at = self.now
            case "wait":
                self.now += timedelta(hours=1)

    def drive_to_completion(self) -> None:
        for _ in range(60):
            self.settle()
            if self.phase.terminal:
                return
            n = self.latest
            job = self.jobs.get(n) if n else None
            if job is None:
                continue
            if job.terminating:
                self.external("terminated_gone")
            elif job.phase is P.PENDING_ADMISSION:
                self.external("admit")
            elif job.phase is P.ADMITTED:
                self.external("start")
            elif job.phase is P.RUNNING:
                self.external("finish_ok")
        raise AssertionError(f"task never reached a terminal phase: {self.phase} {self.attempts} {self.jobs}")

    def check_invariants(self, first_terminal: TaskPhase | None) -> TaskPhase | None:
        if first_terminal is not None:
            assert self.phase is first_terminal, "terminal phase changed"
        open_attempts = [n for n, row in self.attempts.items() if row["outcome"] is None]
        assert len(open_attempts) <= 1, "two attempts without an outcome"
        live_jobs = [n for n, j in self.jobs.items() if j.phase in LIVE_SANDBOX and not j.terminating]
        assert len(live_jobs) <= 1, "two live sandboxes"
        assert set(self.attempts) == set(range(1, len(self.attempts) + 1)), "attempt numbers have a gap"
        assert len(self.attempts) <= self.max_attempts
        n = self.latest
        if self.phase is TP.SUCCEEDED:
            assert self.attempts[n]["published_sha"] is not None, "succeeded before publish"
        if self.phase in (TP.PUBLISHING, TP.SUCCEEDED):
            assert self.attempts[n]["outcome"].kind is K.SUCCEEDED
        return self.phase if self.phase.terminal else None


EXTERNAL = [
    "admit", "start", "finish_ok", "finish_ok_message_lost", "finish_ok_report_lost", "agent_fail", "capped",
    "infra", "oom", "deadline", "soft_deadline", "sigterm_exit", "terminated_gone", "vanish", "ttl", "cancel", "wait",
]
STEP = st.one_of(
    st.sampled_from(EXTERNAL),
    st.just("tick"),
    st.tuples(st.just("crash"), st.integers(min_value=0, max_value=6)),
)


def run_steps(world: World, steps) -> None:
    terminal = None
    for step in steps:
        if step == "tick":
            world.tick()
        elif isinstance(step, tuple):
            world.tick(crash_after=step[1])
        else:
            world.external(step)
        terminal = world.check_invariants(terminal)


@settings(max_examples=400, deadline=None)
@given(steps=st.lists(STEP, max_size=40), max_attempts=st.integers(min_value=1, max_value=3))
def test_invariants_hold_and_every_history_terminates(steps, max_attempts) -> None:
    world = World(max_attempts=max_attempts)
    run_steps(world, steps)
    terminal = world.check_invariants(None)
    world.drive_to_completion()
    world.check_invariants(terminal)
    assert world.phase.terminal


@settings(max_examples=400, deadline=None)
@given(steps=st.lists(STEP, max_size=30))
def test_decide_is_idempotent(steps) -> None:
    world = World()
    run_steps(world, steps)
    actions = decide(world.snapshot(), world.now)
    once = copy.deepcopy(world)
    for action in actions:
        once.apply(action)
    twice = copy.deepcopy(once)
    for action in actions:
        twice.apply(action)
    assert twice.key() == once.key(), "applying the same actions twice differs from once"

    world.settle()
    fixpoint = world.key()
    for action in decide(world.snapshot(), world.now):
        world.apply(action)
    assert world.key() == fixpoint, "re-running decide at its fixpoint changed state"


@settings(max_examples=200, deadline=None)
@given(steps=st.lists(STEP, max_size=40))
def test_terminal_phase_never_changes(steps) -> None:
    world = World()
    run_steps(world, [*steps, "tick", "tick"])
    if not world.phase.terminal:
        world.drive_to_completion()
    final, reason = world.phase, world.reason
    for event in EXTERNAL:
        world.external(event)
        world.tick()
        assert (world.phase, world.reason) == (final, reason)
