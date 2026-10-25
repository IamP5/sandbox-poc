"""Random crash histories against `decide` and `directive_for`, with a model of the world they drive.

Each tick the reconciler may crash after any action, and a sandbox create may land while its response is
lost (so a later claim makes a duplicate). The fake runner pulls directives exactly as ingest serves them.
Checks: one live attempt per task, grants only for bound sandboxes, no stray outlives the session, and
every history converges to the right terminal phase with every checkpoint published in order.

Subscription histories add the owner and the vendor: a turn marked [stub:limit] or [stub:401] ends blocked,
a 401 also signs the runner out, and the owner signs in again and resumes. A fleet of tasks on one rotating
seat goes through the reconciler's own admission.
"""
from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from aidlc.contracts import (
    AgentKind,
    AgentSpec,
    AuthMode,
    Blocker,
    Close,
    ExitCode,
    FinalReport,
    Interrupt,
    OutcomeDigest,
    RepoRef,
    RunTurn,
    TurnReport,
)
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
    seat_of,
    task_blocker,
)
from aidlc.dispatch.reconciler import snapshots
from aidlc.dispatch.store import LoadedTask

TASK = "01jbx3k9q2w8e5r7t6y4u1i0p9"
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
OWNER = "u-17"
SUB = AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION)  # rotating, one live attempt per seat


class World:
    def __init__(self, rng: random.Random, interactive: bool, follow_ups: int, lose_sandbox_at: int | None,
                 *, agent: AgentSpec = AgentSpec(), markers: tuple[str, ...] = (), signin_after: int | None = 0,
                 limits: Limits = Limits(idle_timeout_s=60, session_timeout_s=3600), task_id: str = TASK,
                 resets_in_s: tuple[int, ...] = (20, 60), owner_resumes: bool = True) -> None:
        self.rng = rng
        self.now = T0
        sub = agent.auth is AuthMode.SUBSCRIPTION
        self.spec = TaskSpec(key="k", repo=RepoRef(name="demo"), instruction=self._instruction(1, markers), interactive=interactive,
                             limits=limits, max_attempts=3, agent=agent, owner=OWNER if sub else "app")
        self.task = TaskRow(task_id=task_id, run_id="r", tenant="acme", spec=self.spec, cancel_requested_at=None,
                            close_requested_at=None, phase=TaskPhase.QUEUED, phase_reason="", created_at=T0)
        self.attempts: list[AttemptRow] = []
        self.turns = [TurnRow(turn_no=1, instruction=self.spec.instruction, actor=self.spec.owner, interrupt=False, created_at=T0)]
        self.markers = markers
        self.subscription = sub
        self.signin_after = signin_after  # ticks until the owner signs in at the terminal; None = never
        self.signed_in = False  # the vendor credential in the sandbox is usable
        self.resume_after: int | None = None  # ticks until the owner resumes a blocked turn
        self.blocks_left: dict[int, int] = {}  # turn -> how many more times the vendor refuses it
        self.resets_in_s = resets_in_s
        self.owner_resumes = owner_resumes
        self.rehands = 0
        self.phases: list[TaskPhase] = []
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

    def _instruction(self, no: int, markers: tuple[str, ...]) -> str:
        return " ".join([f"t{no}", *(m for m in markers if self.rng.random() < 0.5)])

    def snapshot(self, admitted: bool = True) -> TaskSnapshot:
        latest = self.attempts[-1] if self.attempts else None
        return TaskSnapshot(
            task=self.task, attempts=tuple(self.attempts), turns=tuple(self.turns), turn_runs=tuple(self.runs),
            final_report=self.finals.get(latest.ref.attempt_no) if latest else None,
            sandboxes=tuple(self.listed()), admitted=admitted,
        )

    def loaded(self) -> LoadedTask:
        latest = self.attempts[-1] if self.attempts else None
        return LoadedTask(task=self.task, attempts=tuple(self.attempts), turns=tuple(self.turns), turn_runs=tuple(self.runs),
                          final_report=self.finals.get(latest.ref.attempt_no) if latest else None, tenant_quota=10,
                          controller_until=None)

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
                    sid = f"sb-{self.task.task_id[-4:]}-{self.ids}"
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
            if self.subscription and a.signed_in != self.signed_in:
                self._set(a.ref.attempt_no, signed_in=self.signed_in, signed_in_changed_at=self.now)
            a = self._attempt(a.ref.attempt_no)
            if current is not None:  # finish the turn it was running
                self._report(a.ref.attempt_no, current, self._outcome(current))
                self.runner[sid] = None
                continue
            directive, handed = directive_for(self.spec, a, tuple(self.turns), tuple(self.runs), current,
                                              now=self.now, resume_requested_at=self.task.resume_requested_at)
            if handed is not None and self.subscription:
                assert a.signed_in, "a turn was handed out with nobody signed in"
            if handed is not None and handed.retry:
                i, row = next((i, r) for i, r in enumerate(self.runs)
                              if r.attempt_no == a.ref.attempt_no and r.turn_no == handed.turn_no)
                assert row.report is not None and row.report.status == "blocked", "re-handed a turn that was not blocked"
                resumed = self.task.resume_requested_at is not None and self.task.resume_requested_at > row.received_at
                assert resumed or self.now >= row.report.blocker.resets_at, "re-handed before resets_at without a resume"
                self.runs[i] = row.model_copy(update={"report": None, "received_at": None, "started_at": self.now,
                                                      "tries": row.tries + 1})
                self.rehands += 1
            elif handed is not None:
                self.runs.append(TurnRunRow(turn_no=handed.turn_no, attempt_no=a.ref.attempt_no, started_at=self.now))
            if isinstance(directive, RunTurn):
                self.runner[sid] = directive.turn_no
            elif isinstance(directive, Close):
                self.finals[a.ref.attempt_no] = FinalReport(base_sha="b", patch="final",
                                                            digest=OutcomeDigest(exit_code=ExitCode.OK, status="closed"))
                del self.runner[sid]
            elif isinstance(directive, Interrupt):
                raise AssertionError("no interrupts in these histories")

    def _outcome(self, turn_no: int) -> TurnReport:
        """The vendor's answer to one run of a turn: refused while the turn has blocks left, else succeeded."""
        instruction = next(t.instruction for t in self.turns if t.turn_no == turn_no)
        if turn_no not in self.blocks_left:
            self.blocks_left[turn_no] = self.rng.choice([1, 2]) if "[stub:" in instruction else 0
        if self.blocks_left[turn_no] > 0:
            self.blocks_left[turn_no] -= 1
            if "[stub:401]" in instruction:
                self.signed_in = False
                self.signin_after, self.resume_after = self.rng.randint(1, 4), None
                return TurnReport(turn_no=turn_no, status="blocked", blocker=Blocker(kind="credential_expired"))
            resets = self.now + timedelta(seconds=self.rng.choice(self.resets_in_s))
            self.resume_after = self.rng.choice([None, 1, 3]) if self.owner_resumes else None  # sometimes early
            return TurnReport(turn_no=turn_no, status="blocked", blocker=Blocker(kind="limit_reached", resets_at=resets))
        return TurnReport(turn_no=turn_no, status="succeeded", base_sha="b", patch=f"p{turn_no}")

    def _report(self, attempt_no: int, turn_no: int, report: TurnReport) -> None:
        self.runs = [r.model_copy(update={"report": report, "received_at": self.now})
                     if r.attempt_no == attempt_no and r.turn_no == turn_no and r.report is None else r for r in self.runs]

    def user(self) -> None:
        latest = self.attempts[-1] if self.attempts else None
        if self.signin_after is not None and not self.signed_in and latest and latest.runner_ready_at:
            self.signin_after -= 1
            if self.signin_after < 0:
                self.signed_in = True
                self.signin_after = None
                if self.owner_resumes and any(r.report is not None and r.report.status == "blocked" for r in self.runs):
                    self.resume_after = self.rng.randint(0, 2)
        if self.resume_after is not None and self.signed_in:
            self.resume_after -= 1
            if self.resume_after < 0:
                self.task = self.task.model_copy(update={"resume_requested_at": self.now})
                self.resume_after = None
        done = {r.turn_no for r in self.runs if r.report and r.report.status != "blocked"}
        if self.spec.interactive and self.follow_ups and latest and latest.close_reason is None and len(done) == len(self.turns):
            no = len(self.turns) + 1
            self.turns.append(TurnRow(turn_no=no, instruction=self._instruction(no, self.markers), actor=self.spec.owner,
                                      interrupt=False, created_at=self.now))
            self.follow_ups -= 1

    def chaos(self) -> None:
        if self.lose_sandbox_at is not None and self.ticks == self.lose_sandbox_at and self.attempts:
            sid = self.attempts[-1].sandbox_id
            if sid:
                self._delete(sid)

    def tick(self, crash_p: float) -> None:
        self.advance()
        self.step(crash_p, self.snapshot())

    def advance(self) -> None:
        self.ticks += 1
        self.now += timedelta(seconds=7)
        self.chaos()

    def step(self, crash_p: float, snapshot: TaskSnapshot) -> None:
        for action in decide(snapshot, self.now):
            if not self.apply(action, crash_p):
                break
        self.check_invariants()
        if not self.phases or self.phases[-1] is not self.task.phase:
            self.phases.append(self.task.phase)
        self.runners_poll()
        self.user()

    def run_to_end(self, crash_p: float, ticks: int = 600) -> None:
        for _ in range(ticks):
            self.tick(crash_p)
            if self.task.phase.terminal and not self.sandboxes:
                break
        for _ in range(10):  # a calm tail: no crashes, so tidy-up must finish
            self.tick(0.0)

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


def _assert_published_in_order(w: World) -> None:
    published = [t.published_sha for t in w.turns]
    assert all(published), "a succeeded turn was never published"
    for prev, cur in zip(published, published[1:]):
        assert cur.endswith(f"<{prev}"), "checkpoints published out of order"


@settings(max_examples=200, deadline=None)
@given(seed=st.integers(0, 2**32), interactive=st.booleans(), follow_ups=st.integers(0, 3),
       markers=st.sampled_from([("[stub:limit]",), ("[stub:401]",), ("[stub:limit]", "[stub:401]")]),
       signin_after=st.integers(0, 4), crash_p=st.sampled_from([0.0, 0.1, 0.3]))
def test_blocked_turns_rerun_in_the_same_attempt(seed, interactive, follow_ups, markers, signin_after, crash_p):
    w = World(random.Random(seed), interactive, follow_ups, None, agent=SUB, markers=markers, signin_after=signin_after,
              limits=Limits(idle_timeout_s=120, session_timeout_s=3600, signin_timeout_s=120))
    w.run_to_end(crash_p)
    assert w.task.phase is TaskPhase.SUCCEEDED, (w.task, w.attempts, w.runs)
    assert len(w.attempts) == 1, "a blocked turn burned an attempt"
    if signin_after and crash_p == 0.0:  # a crash may land before SetTaskPhase, skipping a phase
        assert TaskPhase.AWAITING_CREDENTIAL in w.phases
    assert not w.sandboxes
    blocked_turns = sum(1 for n in w.blocks_left if any(t.turn_no == n and "[stub:" in t.instruction for t in w.turns))
    assert w.rehands >= blocked_turns, "a blocked turn finished without being handed out again"
    _assert_published_in_order(w)


@settings(max_examples=50, deadline=None)
@given(seed=st.integers(0, 2**32), crash_p=st.sampled_from([0.0, 0.1, 0.3]))
def test_batch_blocked_past_its_deadline_fails_with_the_blocker(seed, crash_p):
    w = World(random.Random(seed), False, 0, None, agent=SUB, markers=("[stub:limit]",), resets_in_s=(7200,),
              owner_resumes=False, limits=Limits(idle_timeout_s=60, session_timeout_s=600, signin_timeout_s=120))
    w.turns = [w.turns[0].model_copy(update={"instruction": "t1 [stub:limit]"})]
    w.run_to_end(crash_p, ticks=400)
    assert w.task.phase in (TaskPhase.FAILED, TaskPhase.TIMED_OUT), w.task
    assert len(w.attempts) == 1
    blocker = task_blocker(w.snapshot())
    assert blocker is not None and blocker.kind == "limit_reached"
    if w.task.phase is TaskPhase.FAILED:
        assert w.task.phase_reason == "blocked: limit_reached"


@settings(max_examples=50, deadline=None)
@given(seed=st.integers(0, 2**32), interactive=st.booleans(), crash_p=st.sampled_from([0.0, 0.1, 0.3]))
def test_nobody_signing_in_fails_credential_required(seed, interactive, crash_p):
    w = World(random.Random(seed), interactive, 0, None, agent=SUB, signin_after=None,
              limits=Limits(idle_timeout_s=60, session_timeout_s=3600, signin_timeout_s=120))
    w.run_to_end(crash_p)
    assert w.task.phase is TaskPhase.FAILED, w.task
    assert w.task.phase_reason.startswith("credential_required")
    assert task_blocker(w.snapshot()).kind == "credential_required"
    assert not w.runs, "a turn was handed out with nobody signed in"
    assert len(w.attempts) == 1


@settings(max_examples=150, deadline=None)
@given(seed=st.integers(0, 2**32), n_tasks=st.integers(2, 4), crash_p=st.sampled_from([0.0, 0.1, 0.3]),
       lose=st.one_of(st.none(), st.integers(2, 25)))
def test_a_rotating_seat_never_has_two_live_attempts(seed, n_tasks, crash_p, lose):
    rng = random.Random(seed)
    fleet = [World(random.Random(rng.random()), rng.random() < 0.5, rng.randint(0, 1), lose if i == 0 else None,
                   agent=SUB, task_id=f"{TASK[:-1]}{i}",
                   limits=Limits(idle_timeout_s=60, session_timeout_s=7200, queue_timeout_s=7200, signin_timeout_s=120))
             for i in range(n_tasks)]
    seat = seat_of("acme", fleet[0].spec)
    for _ in range(1500):
        for w in fleet:
            w.advance()
        observed = [o for w in fleet for o in w.listed()]
        by_task = {s.task.task_id: s for s in snapshots([w.loaded() for w in fleet], observed)}
        for w in rng.sample(fleet, len(fleet)):  # a random apply order every tick
            w.step(crash_p, by_task[w.task.task_id])
        live = [a for w in fleet for a in w.attempts if a.sandbox_id is not None and a.outcome is None]
        assert all(seat_of("acme", w.spec) == seat for w in fleet)
        assert len(live) <= 1, f"two live attempts on one rotating seat: {live}"
        if all(w.task.phase.terminal and not w.sandboxes for w in fleet):
            break
    assert all(w.task.phase is TaskPhase.SUCCEEDED for w in fleet), [w.task for w in fleet]
