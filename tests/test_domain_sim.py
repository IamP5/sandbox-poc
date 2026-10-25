"""Random crash histories against `decide` and `directive_for`, with a model of the world they drive.

Each tick the reconciler may crash after any action, and a sandbox create may land while its response is
lost (so a later claim makes a duplicate). The fake runner pulls directives exactly as ingest serves them.
Checks: one live attempt per task, grants only for bound sandboxes, no stray outlives the session, and
every history converges to the right terminal phase with every checkpoint published in order.
"""
from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from aidlc.contracts import Close, ExitCode, FinalReport, Interrupt, OutcomeDigest, RepoRef, RunTurn, TurnReport
from aidlc.dispatch.domain import (
    AttemptRef,
    AttemptRow,
    DeleteSandbox,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    Limits,
    ProbeRunner,
    Publish,
    RecordPhase,
    RequestClose,
    SandboxObservation,
    SandboxPhase,
    SetTaskPhase,
    StartRunner,
    TaskPhase,
    TaskRow,
    TaskSnapshot,
    TaskSpec,
    Terminate,
    TurnRow,
    TurnRunRow,
    decide,
    directive_for,
)

TASK = "01jbx3k9q2w8e5r7t6y4u1i0p9"
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)


class World:
    def __init__(self, rng: random.Random, interactive: bool, follow_ups: int, lose_sandbox_at: int | None) -> None:
        self.rng = rng
        self.now = T0
        self.spec = TaskSpec(key="k", repo=RepoRef(name="demo"), instruction="t1", interactive=interactive,
                             limits=Limits(idle_timeout_s=60, session_timeout_s=3600), max_attempts=3)
        self.task = TaskRow(task_id=TASK, run_id="r", tenant="acme", spec=self.spec, cancel_requested_at=None,
                            close_requested_at=None, phase=TaskPhase.QUEUED, phase_reason="", created_at=T0)
        self.attempts: list[AttemptRow] = []
        self.turns = [TurnRow(turn_no=1, instruction="t1", actor="app", interrupt=False, created_at=T0)]
        self.runs: list[TurnRunRow] = []
        self.finals: dict[int, FinalReport] = {}
        self.sandboxes: dict[str, SandboxObservation] = {}
        self.visible_at: dict[str, datetime] = {}  # the server's list lags a create by up to one tick
        self.granted: set[str] = set()
        self.runner: dict[str, int | None] = {}  # sandbox_id -> turn it is running
        self.follow_ups = follow_ups
        self.lose_sandbox_at = lose_sandbox_at
        self.ids = 0
        self.ticks = 0

    def _attempt(self, n: int) -> AttemptRow:
        return next(a for a in self.attempts if a.ref.attempt_no == n)

    def _set(self, n: int, **kw) -> None:
        i = next(i for i, a in enumerate(self.attempts) if a.ref.attempt_no == n)
        self.attempts[i] = self.attempts[i].model_copy(update=kw)

    def snapshot(self) -> TaskSnapshot:
        latest = self.attempts[-1] if self.attempts else None
        return TaskSnapshot(
            task=self.task, attempts=tuple(self.attempts), turns=tuple(self.turns), turn_runs=tuple(self.runs),
            final_report=self.finals.get(latest.ref.attempt_no) if latest else None,
            sandboxes=tuple(self.listed()), admitted=True,
        )

    def listed(self) -> list[SandboxObservation]:
        return [o for sid, o in self.sandboxes.items() if self.visible_at[sid] <= self.now]

    # ---------------------------------------------------------------- reconciler side

    def apply(self, action, crash_p: float) -> bool:
        """Apply one action. False = the reconciler crashed (here or in the middle of it)."""
        match action:
            case InsertAttempt(ref, start_sha):
                if all(a.outcome is not None for a in self.attempts) and ref.attempt_no not in [a.ref.attempt_no for a in self.attempts]:
                    self.attempts.append(AttemptRow(
                        ref=ref, start_sha=start_sha, sandbox_id=None, bound_at=None, phase=None, runner_started_at=None,
                        runner_exit_code=None, runner_ready_at=None, runner_seen_at=None, close_reason=None, closed_at=None,
                        terminate_reason=None, outcome=None, final_published_sha=None, created_at=self.now))
            case EnsureSandbox(ref):
                mine = sorted((o for o in self.listed() if o.ref == ref), key=lambda o: o.created_at)
                if not mine:
                    self.ids += 1
                    sid = f"sb-{self.ids}"
                    self.sandboxes[sid] = SandboxObservation(sandbox_id=sid, ref=ref, phase=SandboxPhase.RUNNING, created_at=self.now)
                    self.visible_at[sid] = self.now + timedelta(seconds=self.rng.choice([0, 8, 15]))
                    if self.rng.random() < 0.3:
                        return False  # response lost: the sandbox exists, nobody knows its id
                    mine = [self.sandboxes[sid]]
                if self._attempt(ref.attempt_no).sandbox_id is None:
                    self._set(ref.attempt_no, sandbox_id=mine[0].sandbox_id, bound_at=self.now)
            case RecordPhase(ref, phase):
                self._set(ref.attempt_no, phase=phase)
            case StartRunner(ref):
                sid = self._attempt(ref.attempt_no).sandbox_id
                assert sid is not None, "grant minted for an unbound attempt"
                self.granted.add(sid)
                self.runner.setdefault(sid, None)
                if self.rng.random() < crash_p:
                    return False
                if self._attempt(ref.attempt_no).runner_started_at is None:
                    self._set(ref.attempt_no, runner_started_at=self.now)
            case ProbeRunner(ref):
                sid = self._attempt(ref.attempt_no).sandbox_id
                if sid not in self.runner:
                    self._set(ref.attempt_no, runner_exit_code=-1)
            case RequestClose(ref, reason):
                a = self._attempt(ref.attempt_no)
                if a.close_reason is None:
                    self._set(ref.attempt_no, close_reason=reason, closed_at=self.now)
            case Terminate(ref, reason):
                a = self._attempt(ref.attempt_no)
                if a.terminate_reason is None:
                    self._set(ref.attempt_no, terminate_reason=reason)
                if a.sandbox_id:
                    self._delete(a.sandbox_id)
            case Finalize(ref, outcome):
                if self._attempt(ref.attempt_no).outcome is None:
                    self._set(ref.attempt_no, outcome=outcome)
            case Publish(attempt_no, turn_no, parent):
                sha = f"c{attempt_no}.{turn_no}<{parent}"
                if turn_no is None:
                    self._set(attempt_no, final_published_sha=sha)
                else:
                    i = next(i for i, t in enumerate(self.turns) if t.turn_no == turn_no)
                    if self.turns[i].published_sha is None:
                        self.turns[i] = self.turns[i].model_copy(update={"published_sha": sha})
            case DeleteSandbox(sid):
                self._delete(sid)
            case SetTaskPhase(phase, reason):
                if not self.task.phase.terminal:
                    self.task = self.task.model_copy(update={"phase": phase, "phase_reason": reason})
        return self.rng.random() >= crash_p

    def _delete(self, sid: str) -> None:
        self.sandboxes.pop(sid, None)
        self.runner.pop(sid, None)

    # ---------------------------------------------------------------- runner and user side

    def runners_poll(self) -> None:
        for sid, current in list(self.runner.items()):
            a = next((a for a in self.attempts if a.sandbox_id == sid), None)
            if a is None or a.outcome is not None:
                continue
            self._set(a.ref.attempt_no, runner_seen_at=self.now, runner_ready_at=a.runner_ready_at or self.now)
            a = self._attempt(a.ref.attempt_no)
            if current is not None:  # finish the turn it was running
                self.runs = [r.model_copy(update={"report": TurnReport(turn_no=current, status="succeeded", base_sha="b", patch=f"p{current}"),
                                                  "received_at": self.now})
                             if r.attempt_no == a.ref.attempt_no and r.turn_no == current and r.report is None else r for r in self.runs]
                self.runner[sid] = None
                continue
            directive, handed = directive_for(self.spec, a, tuple(self.turns), tuple(self.runs), current)
            if handed is not None:
                self.runs.append(TurnRunRow(turn_no=handed.turn_no, attempt_no=a.ref.attempt_no, started_at=self.now))
            if isinstance(directive, RunTurn):
                self.runner[sid] = directive.turn_no
            elif isinstance(directive, Close):
                self.finals[a.ref.attempt_no] = FinalReport(base_sha="b", patch="final",
                                                            digest=OutcomeDigest(exit_code=ExitCode.OK, status="closed"))
                del self.runner[sid]
            elif isinstance(directive, Interrupt):
                raise AssertionError("no interrupts in these histories")

    def user(self) -> None:
        latest = self.attempts[-1] if self.attempts else None
        done = {r.turn_no for r in self.runs if r.report}
        if self.spec.interactive and self.follow_ups and latest and latest.close_reason is None and len(done) == len(self.turns):
            no = len(self.turns) + 1
            self.turns.append(TurnRow(turn_no=no, instruction=f"t{no}", actor="u", interrupt=False, created_at=self.now))
            self.follow_ups -= 1

    def chaos(self) -> None:
        if self.lose_sandbox_at is not None and self.ticks == self.lose_sandbox_at and self.attempts:
            sid = self.attempts[-1].sandbox_id
            if sid:
                self._delete(sid)

    def tick(self, crash_p: float) -> None:
        self.ticks += 1
        self.now += timedelta(seconds=7)
        self.chaos()
        for action in decide(self.snapshot(), self.now):
            if not self.apply(action, crash_p):
                break
        self.check_invariants()
        self.runners_poll()
        self.user()

    def check_invariants(self) -> None:
        assert sum(a.outcome is None for a in self.attempts) <= 1
        bound_ids = {a.sandbox_id for a in self.attempts if a.sandbox_id}
        assert self.granted <= bound_ids, "a grant reached a sandbox that was never bound"


@settings(max_examples=300, deadline=None)
@given(seed=st.integers(0, 2**32), interactive=st.booleans(), follow_ups=st.integers(0, 3),
       lose=st.one_of(st.none(), st.integers(2, 25)), crash_p=st.sampled_from([0.0, 0.1, 0.3]))
def test_every_crash_history_converges(seed, interactive, follow_ups, lose, crash_p):
    w = World(random.Random(seed), interactive, follow_ups, lose)
    for _ in range(400):
        w.tick(crash_p)
        if w.task.phase.terminal and not w.sandboxes:
            break
    for _ in range(10):  # a calm tail: no crashes, so tidy-up must finish
        w.tick(0.0)
    assert w.task.phase is TaskPhase.SUCCEEDED, (w.task, w.attempts)
    assert not w.sandboxes, "a sandbox outlived its terminal task"
    published = [t.published_sha for t in w.turns]
    assert all(published), "a succeeded turn was never published"
    for prev, cur in zip(published, published[1:]):
        assert cur.endswith(f"<{prev}"), "checkpoints published out of order"
    if interactive:
        assert w.attempts[-1].final_published_sha is not None
