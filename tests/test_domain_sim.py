"""Random crash histories against `decide` and `directives_for`, with a model of the world they drive.

Each tick the reconciler may crash after any action, and a sandbox create may land while its response is
lost (so a later claim makes a duplicate). The fake runner pulls directives exactly as ingest serves them.
Checks: one live attempt per task, grants only for bound sandboxes, no stray outlives the session, and
every history converges to the right terminal phase with every checkpoint published in order.

Live histories add people and the link: a turn marked [stub:ask] blocks its agent on a permission prompt,
two people answer, steer, interrupt, switch modes and pass the driver lease through `plan_command`, and the
runner's link drops events and acks, so ingest replays batches and the runner sees directive sets again.

Subscription histories add the owner and the vendor: a turn marked [stub:limit] or [stub:401] ends blocked,
a 401 also signs the runner out, and the owner signs in again and resumes. A fleet of tasks on one rotating
seat goes through the reconciler's own admission.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from aidlc.contracts import (
    AgentKind,
    AgentSpec,
    AllowRule,
    AuthMode,
    Blocker,
    Close,
    DirectiveSet,
    ExitCode,
    FinalReport,
    Interrupt,
    LivePolicy,
    OutcomeDigest,
    Purpose,
    RepoRef,
    RunnerEvent,
    RunTurn,
    TurnReport,
)
from aidlc.dispatch.domain import (
    Actor,
    AttemptRef,
    AttemptRow,
    AttemptView,
    CommandContext,
    DeleteSandbox,
    Denied,
    DriverLease,
    DropLease,
    EnsureSandbox,
    Finalize,
    InsertAllowRule,
    InsertAnswer,
    InsertAttempt,
    InsertSteer,
    InsertTurn,
    Limits,
    MarkInterrupt,
    OpenRequest,
    PermissionAnswerRow,
    PermissionRequestRow,
    ProbeRunner,
    Publish,
    RecordPhase,
    RequestClose,
    ResolveRequest,
    SandboxObservation,
    SeatKey,
    SandboxPhase,
    SetLease,
    SetSettings,
    SetTaskPhase,
    SettingsApplied,
    StartRunner,
    SteerDelivered,
    SteerRow,
    TaskPhase,
    TaskRow,
    TaskSnapshot,
    TaskSpec,
    Terminate,
    TurnRow,
    TurnRunRow,
    decide,
    directives_for,
    ingest_rows,
    initial_settings,
    needs_of,
    outstanding_run,
    plan_command,
    request_fate,
    seat_of,
    task_blocker,
)
from aidlc.live_protocol import AnswerRequest, Command, Configure, InterruptTurn, Release, Send, TakeControl
from aidlc.dispatch.reconciler import snapshots
from aidlc.dispatch.store import LoadedTask
from aidlc.seats import GrantFacts, Seat, SeatEvent, SeatState, Step, checkin, checkout, expire, next_state

TASK = "01jbx3k9q2w8e5r7t6y4u1i0p9"
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
OWNER = "u-17"
OWNER_ACCOUNT = ("acct-FAKE-u-17", None, None)
SUB = AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION)  # rotating, one live attempt per seat
ALICE, BOB = Actor("alice"), Actor("bob")
ASK_TITLE = "Run `npm test`"  # what a [stub:ask] turn asks to do; an allow-always answer remembers "Run `npm"


@dataclass
class FakeRunner:
    """One runner daemon's live state. It keys every directive item by its identity, like the real one."""

    turn: int | None = None
    mode: str = "auto"
    applied_rev: int = -1
    rules: tuple[AllowRule, ...] = ()
    asked: set[int] = field(default_factory=set)
    open: dict[str, datetime] = field(default_factory=dict)  # request_id -> when it denies by itself
    resolved: set[str] = field(default_factory=set)
    steered: set[str] = field(default_factory=set)
    seq: int = 0
    unacked: list[RunnerEvent] = field(default_factory=list)


class World:
    def __init__(self, rng: random.Random, interactive: bool, follow_ups: int, lose_sandbox_at: int | None,
                 *, agent: AgentSpec = AgentSpec(), markers: tuple[str, ...] = (), signin_after: int | None = 0,
                 limits: Limits = Limits(idle_timeout_s=60, session_timeout_s=3600), task_id: str = TASK,
                 resets_in_s: tuple[int, ...] = (20, 60), owner_resumes: bool = True, live: bool = False,
                 permission_timeout_s: int | None = None, answer_p: float = 0.4, interrupts: bool = False) -> None:
        self.rng = rng
        self.now = T0
        sub = agent.auth is AuthMode.SUBSCRIPTION
        self.spec = TaskSpec(key="k", repo=RepoRef(name="demo"), instruction=self._instruction(1, markers), interactive=interactive,
                             limits=limits, max_attempts=3, agent=agent, owner=OWNER if sub else "app",
                             live=LivePolicy(permission_timeout_s=permission_timeout_s))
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
        self.runner: dict[str, FakeRunner] = {}  # sandbox_id -> its daemon
        # live rows, each with the one writer the schema gives it: commands (API) or ingest_rows (ingest)
        self.live = live
        self.answer_p = answer_p
        self.interrupts = interrupts
        self.settings, self.settings_rev = initial_settings(self.spec), 0
        self.steers: list[SteerRow] = []
        self.requests: list[PermissionRequestRow] = []
        self.answers: list[PermissionAnswerRow] = []
        self.rules: list[AllowRule] = []
        self.applied_rev: dict[int, int] = {}
        self.lease: DriverLease | None = None
        self.last_command_at: datetime | None = None
        self.commands = 0
        self.denials: list[str] = []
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
            driver_until=self.lease.until if self.lease else None, last_command_at=self.last_command_at,
            requests=tuple(r for r in self.requests if latest and r.attempt_no == latest.ref.attempt_no),
        )

    def view(self, a: AttemptRow) -> AttemptView:
        n = a.ref.attempt_no
        return AttemptView(self.spec, a, tuple(self.turns), tuple(self.runs), self.task.resume_requested_at, self.settings,
                           self.settings_rev, tuple(self.rules), tuple(self.steers),
                           tuple(r for r in self.requests if r.attempt_no == n), tuple(x for x in self.answers if x.attempt_no == n))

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
                self.runner.setdefault(sid, FakeRunner())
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
        for sid, rn in list(self.runner.items()):
            a = next((a for a in self.attempts if a.sandbox_id == sid), None)
            if a is None or a.outcome is not None:
                continue
            self._set(a.ref.attempt_no, runner_seen_at=self.now, runner_ready_at=a.runner_ready_at or self.now)
            if self.subscription and a.signed_in != self.signed_in:
                self._set(a.ref.attempt_no, signed_in=self.signed_in, signed_in_changed_at=self.now)
            a = self._attempt(a.ref.attempt_no)
            dset, handed = directives_for(self.view(a), rn.turn, now=self.now)
            if self.live:
                self.apply_set(rn, dset)
                if self.rng.random() < 0.2:  # the link reconnected and pushed the same set again
                    assert self.apply_set(rn, dset) == 0, "a resent directive set did something"
            if rn.turn is not None:
                self.progress(a, rn, dset)
            else:
                self.idle(a, sid, rn, dset, handed)
            self.ingest(a, rn)

    def idle(self, a: AttemptRow, sid: str, rn: FakeRunner, dset: DirectiveSet, handed) -> None:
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
        match dset.turn:
            case RunTurn(turn_no=no, instruction=text):
                rn.turn = no
                self.emit(rn, "user.message", {"source": "turn", "actor": "alice", "text": text}, no)
            case Close():
                self.finals[a.ref.attempt_no] = FinalReport(base_sha="b", patch="final",
                                                            digest=OutcomeDigest(exit_code=ExitCode.OK, status="closed"))
                del self.runner[sid]
            case Interrupt():
                raise AssertionError("an interrupt for a turn nobody runs")

    def progress(self, a: AttemptRow, rn: FakeRunner, dset: DirectiveSet) -> None:
        """One poll of a running turn: finish it, or, live, ask a person first and wait for the answer."""
        no = rn.turn
        if self.live and dset.turn == Interrupt(turn_no=no):
            return self.end_turn(a, rn, TurnReport(turn_no=no, status="interrupted", base_sha="b", patch=f"i{no}"))
        instruction = next(t.instruction for t in self.turns if t.turn_no == no)
        if self.live and "[stub:ask]" in instruction and no not in rn.asked:
            rn.asked.add(no)
            if rn.mode != "auto" and not any(r.matches("execute", ASK_TITLE) for r in rn.rules):
                rid = f"r-{a.ref.attempt_no}-{no}"
                timeout = self.spec.live.permission_timeout_s
                rn.open[rid] = self.now + timedelta(seconds=timeout)
                self.emit(rn, "request.opened", {
                    "request_id": rid, "kind": "permission", "title": ASK_TITLE, "tool_kind": "execute",
                    "rule_prefix": "Run `npm", "timeout_s": timeout,
                    "options": [{"option_id": "y", "kind": "allow_once", "label": "Allow"},
                                {"option_id": "yy", "kind": "allow_always", "label": "Always"},
                                {"option_id": "n", "kind": "reject_once", "label": "Reject"}]}, no)
                return None
        for rid, deadline in list(rn.open.items()):
            if self.now >= deadline:
                self.resolve(rn, rid, {"outcome": "denied", "option_id": "n", "by": "timeout"})
        if rn.open:
            return None  # the agent waits on a person
        return self.end_turn(a, rn, self._outcome(no))

    def end_turn(self, a: AttemptRow, rn: FakeRunner, report: TurnReport) -> None:
        for rid in list(rn.open):
            self.resolve(rn, rid, {"outcome": "cancelled", "by": "turn_end"})
        self._report(a.ref.attempt_no, report.turn_no, report)
        rn.turn = None

    def apply_set(self, rn: FakeRunner, dset: DirectiveSet) -> int:
        """Apply the live items of one pushed set. Returns how many events that emitted."""
        before = rn.seq
        assert dset.settings.rev >= rn.applied_rev, "the desired settings rev went back"
        if dset.settings.rev > rn.applied_rev:
            rn.applied_rev, rn.mode = dset.settings.rev, dset.settings.settings.mode
            self.emit(rn, "session.settings", {"rev": rn.applied_rev, "settings": dset.settings.settings.model_dump(),
                                               "applied": True}, rn.turn)
            if rn.mode == "auto":  # the policy runs again over what is open, and auto asks nobody
                for rid in list(rn.open):
                    self.resolve(rn, rid, {"outcome": "allowed", "option_id": "yy", "by": "policy"})
        rn.rules = dset.rules
        for answer in dset.answers:
            assert answer.request_id in rn.open or answer.request_id in rn.resolved, "an answer to a request it never opened"
            if answer.request_id in rn.open:
                outcome = "denied" if answer.decision == "deny" else "allowed"
                self.resolve(rn, answer.request_id, {"outcome": outcome, "option_id": answer.option_id, "by": "person",
                                                     "answer_id": answer.answer_id, "actor": answer.actor})
        for steer in dset.steers:
            assert steer.turn_no == rn.turn, "a steer for a turn the runner is not running"
            if steer.steer_id not in rn.steered:
                rn.steered.add(steer.steer_id)
                self.emit(rn, "user.message", {"source": "steer", "steer_id": steer.steer_id, "actor": steer.actor,
                                               "text": steer.text}, rn.turn)
        return rn.seq - before

    def resolve(self, rn: FakeRunner, rid: str, how: dict) -> None:
        assert rid not in rn.resolved, "a request resolved twice"
        turn_no = int(rid.rsplit("-", 1)[1])
        del rn.open[rid]
        rn.resolved.add(rid)
        self.emit(rn, "request.resolved", {"request_id": rid, **how}, turn_no)

    def emit(self, rn: FakeRunner, type_: str, data: dict, turn_no: int | None) -> None:
        rn.unacked.append(RunnerEvent(seq=rn.seq, ts=self.now.isoformat(), type=type_, turn_no=turn_no, data=data))
        rn.seq += 1

    def ingest(self, a: AttemptRow, rn: FakeRunner) -> None:
        """The link up: a batch commits with its projection, or the link is down and the runner keeps its buffer.
        A lost ack makes the runner send the same batch again, which must project to nothing new."""
        if not rn.unacked or self.rng.random() < 0.15:
            return
        n = a.ref.attempt_no
        for effect in (e for row in ingest_rows(n, rn.unacked, self.now) for e in row.effects):
            match effect:
                case OpenRequest(row) if all(r.request_id != row.request_id for r in self.requests):
                    self.requests.append(row)
                case ResolveRequest(rid, at, resolution):
                    self.requests = [r.model_copy(update={"resolved_at": at, "resolution": resolution})
                                     if r.request_id == rid and r.resolved_at is None else r for r in self.requests]
                case SteerDelivered(steer_id, attempt_no, at):
                    self.steers = [x.model_copy(update={"delivered_at": at, "delivered_attempt": attempt_no})
                                   if x.steer_id == steer_id and (x.delivered_attempt or 0) < attempt_no else x
                                   for x in self.steers]
                case SettingsApplied(rev):
                    self.applied_rev[n] = max(self.applied_rev.get(n, -1), rev)
        if self.rng.random() < 0.7:
            rn.unacked = []

    # ---------------------------------------------------------------- people, through plan_command

    def live_attempt(self) -> AttemptRow | None:
        latest = self.attempts[-1] if self.attempts else None
        return latest if latest is not None and latest.outcome is None else None

    def command(self, actor: Actor, cmd: Command):
        """POST /commands: plan under the row lock, then apply every effect in one transaction."""
        live = self.live_attempt()
        snap = self.snapshot()
        running = outstanding_run(snap) if live else None
        ctx = CommandContext(
            spec=self.spec, phase=self.task.phase, cancel_requested=False,
            close_requested=self.task.close_requested_at is not None, closing=bool(live and live.close_reason),
            settings=self.settings, settings_rev=self.settings_rev, lease=self.lease,
            live_attempt=live.ref.attempt_no if live else None, running_turn=running.turn_no if running else None,
            requests=tuple(self.requests), answers=tuple(self.answers))
        result = plan_command(ctx, actor, cmd, self.now)
        if isinstance(result, Denied):
            self.denials.append(result.code)
            if result.code == "not_driver":
                assert self.lease.actor != actor.id and self.lease.until > self.now
            return result
        self.commands += 1
        self.last_command_at = self.now
        for effect in result:
            match effect:
                case SetLease(holder, until):
                    self.lease = DriverLease(holder, until)
                case DropLease():
                    self.lease = None
                case InsertTurn(text, interrupt):
                    self.turns.append(TurnRow(turn_no=len(self.turns) + 1, instruction=text, actor=actor.id,
                                              interrupt=interrupt, created_at=self.now))
                case InsertSteer(turn_no, text):
                    self.steers.append(SteerRow(steer_id=f"s{self.commands}", turn_no=turn_no, text=text, actor=actor.id,
                                                created_at=self.now))
                case MarkInterrupt(turn_no):
                    self.turns = [t.model_copy(update={"interrupt_requested_at": self.now})
                                  if t.turn_no == turn_no and t.interrupt_requested_at is None else t for t in self.turns]
                case InsertAnswer(attempt_no, rid, decision, option_id, values, reason):
                    assert all(x.request_id != rid for x in self.answers), "two answers to one request"
                    self.answers.append(PermissionAnswerRow(attempt_no=attempt_no, request_id=rid, answer_id=f"c{self.commands}",
                                                            decision=decision, option_id=option_id, values=values,
                                                            reason=reason, actor=actor.id, created_at=self.now))
                case InsertAllowRule(rule) if rule not in self.rules:
                    self.rules.append(rule)
                case SetSettings(settings, rev):
                    assert rev == self.settings_rev + 1, "a settings write skipped a rev"
                    self.settings, self.settings_rev = settings, rev
        return result

    def people(self) -> None:
        live = self.live_attempt()
        if not self.live or live is None:
            return
        rng = self.rng
        driver = self.lease.actor if self.lease and self.lease.until > self.now else "alice"
        anyone = rng.choice([ALICE, ALICE, BOB])
        by_request = {x.request_id: x for x in self.answers}
        for r in self.requests:
            fate = request_fate(r, by_request.get(r.request_id), r.attempt_no == live.ref.attempt_no)
            if fate == "pending" and rng.random() < self.answer_p:
                self.command(anyone, AnswerRequest(request_id=r.request_id,
                                                   decision=rng.choice(["allow_once", "allow_always", "deny"])))
            elif fate == "expired" and rng.random() < 0.2:
                denied = self.command(Actor(driver), AnswerRequest(request_id=r.request_id, decision="allow_once"))
                assert isinstance(denied, Denied) and denied.code in ("expired", "batch"), denied
        running = outstanding_run(self.snapshot())
        if running is not None and rng.random() < 0.15:
            self.command(anyone, Send(text="also handle refunds", dispatch="steer"))
        if rng.random() < 0.1:
            self.command(anyone, Configure(mode=rng.choice(["auto", "ask", "edits", "plan"])))
        if self.interrupts and running is not None and rng.random() < 0.05:
            self.command(anyone, InterruptTurn())
        if rng.random() < 0.05:
            self.command(BOB, TakeControl())
        if rng.random() < 0.05:
            self.command(rng.choice([ALICE, BOB]), Release())

    def _outcome(self, turn_no: int) -> TurnReport:
        """The vendor's answer to one run of a turn: refused while the turn has blocks left, else succeeded."""
        instruction = next(t.instruction for t in self.turns if t.turn_no == turn_no)
        if turn_no not in self.blocks_left:
            blocks = "[stub:limit]" in instruction or "[stub:401]" in instruction
            self.blocks_left[turn_no] = self.rng.choice([1, 2]) if blocks else 0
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
            text = self._instruction(no, self.markers)
            if not self.live:
                self.turns.append(TurnRow(turn_no=no, instruction=text, actor=self.spec.owner, interrupt=False, created_at=self.now))
                self.follow_ups -= 1
            else:
                driver = self.lease.actor if self.lease and self.lease.until > self.now else "alice"
                if not isinstance(self.command(Actor(driver), Send(text=text)), Denied):
                    self.follow_ups -= 1
        self.people()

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


@settings(max_examples=300, deadline=None)
@given(seed=st.integers(0, 2**32), interactive=st.booleans(), follow_ups=st.integers(0, 3),
       lose=st.one_of(st.none(), st.integers(2, 25)), crash_p=st.sampled_from([0.0, 0.1, 0.3]),
       answer_p=st.sampled_from([0.0, 0.4]), interrupts=st.booleans())
def test_live_histories_converge(seed, interactive, follow_ups, lose, crash_p, answer_p, interrupts):
    """answer_p 0 is a person who closed the laptop: every prompt waits out its 120 s, twice the turn's own budget,
    so these histories converge only because waiting on a person stops the turn clock."""
    w = World(random.Random(seed), interactive, follow_ups, lose, markers=("[stub:ask]",), live=True,
              limits=Limits(turn_timeout_s=60, idle_timeout_s=60, session_timeout_s=3600), permission_timeout_s=120,
              answer_p=answer_p, interrupts=interrupts)
    w.run_to_end(crash_p)
    assert w.task.phase is TaskPhase.SUCCEEDED, (w.task, w.attempts, w.runs)
    assert not w.sandboxes
    finished = {r.turn_no: r.report.status for r in w.runs if r.report is not None and r.report.status != "infra"}
    assert set(finished) == {t.turn_no for t in w.turns}, "a turn never finished"
    published = [t for t in w.turns if t.published_sha]
    assert {t.turn_no for t in published} == {n for n, status in finished.items() if status == "succeeded"}
    for prev, cur in zip(published, published[1:]):
        assert cur.published_sha.endswith(f"<{prev.published_sha}"), "checkpoints published out of order"
    outcomes = {a.ref.attempt_no: a.outcome for a in w.attempts}
    for r in w.requests:
        assert request_fate(r, None, attempt_live=False) in ("resolved", "expired")
        if outcomes[r.attempt_no].kind.value == "closed":
            assert r.resolved_at is not None, "a cleanly closed attempt left a prompt open"
    assert needs_of(w.requests, w.answers, None) is None
    for steer in w.steers:
        assert steer.delivered_attempt is None or any(r.turn_no == steer.turn_no and r.attempt_no == steer.delivered_attempt
                                                      for r in w.runs), "a steer reached an attempt that never ran its turn"
    if not interactive:
        assert set(w.denials) <= {"batch"} and not w.requests and not w.answers, "batch runs auto and takes no command"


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


# --------------------------------------------------------------------------- seat histories

CODEX_SEAT = SeatKey("acme", OWNER, AgentKind.CODEX)
Token = tuple[int, int]  # (sign-in session, rotation number)


@dataclass(eq=False)
class SeatRunner:
    task_id: str
    purpose: Purpose
    uses_left: int
    epoch: int  # revokes before it started
    checked_out: bool = False
    base: int = 0
    token: Token | None = None
    unsaved: bool = False  # the CLI rotated (or the owner signed in) and the runner has not checked the token in yet
    zombie: bool = False  # its attempt ended, but the process still runs and still calls


class SeatWorld:
    """One rotating seat driven through the broker's rules (seats.checkout / checkin / expire), applied the way the
    broker's store applies a Step, against a vendor that rotates refresh tokens per sign-in session and accepts only
    the newest of each. Runners crash anywhere, notably between a rotation and its check-in, and a crashed runner may
    keep calling as a zombie. Admission sometimes lets two attempts overlap. The owner revokes, sometimes between a
    runner's liveness read and its write, and signs in again at a work session's terminal after a 401, while that
    session's expired(generation) call arrives late."""

    def __init__(self, rng: random.Random, crash_p: float, zombie_p: float, overlap_p: float, revoke_p: float) -> None:
        self.rng, self.crash_p, self.zombie_p, self.overlap_p, self.revoke_p = rng, crash_p, zombie_p, overlap_p, revoke_p
        self.seat = Seat()
        self.stored: Token | None = None
        self.vendor: dict[int, int] = {}
        self.live: dict[str, bool] = {}
        self.runners: list[SeatRunner] = []
        self.late: list[tuple[SeatRunner, int]] = []  # expired(generation) calls still in flight
        self.epoch = 0
        self.lost_rotations = 0
        self.clean_finishes = 0

    def valid(self, token: Token | None) -> bool:
        return token is not None and self.vendor.get(token[0]) == token[1]

    def facts(self, r: SeatRunner) -> GrantFacts:
        return GrantFacts(CODEX_SEAT, r.task_id, 1, r.purpose, live_and_bound=self.live[r.task_id])

    def view(self) -> Seat:
        h = self.seat.holder
        return replace(self.seat, holder=replace(h, live=self.live[h.task_id]) if h else None)

    def apply(self, r: SeatRunner, g: GrantFacts, step: Step, material: Token | None = None) -> None:
        assert g.live_and_bound, f"an ended attempt changed the seat: {step}"
        if step.wrote:
            assert step.seat.generation == self.seat.generation + 1, "a write skipped the generation fence"
            assert step.seat.holder and step.seat.holder.task_id == r.task_id, "a write by someone not holding the lease"
            assert r.epoch == self.epoch, "an attempt from before a revoke wrote the credential back"
            self.stored = material
        else:
            assert step.seat.generation == self.seat.generation
        self.seat = step.seat

    def drop(self, r: SeatRunner) -> None:
        if r in self.runners:
            self.runners.remove(r)

    def end(self, r: SeatRunner, *, crashed: bool = False) -> None:
        if r.zombie or not self.live[r.task_id]:
            return self.drop(r)
        self.live[r.task_id] = False
        if crashed and r.unsaved:
            self.lost_rotations += 1
        if crashed and self.rng.random() < self.zombie_p:
            r.zombie = True
        else:
            self.drop(r)
        return None

    def start(self) -> None:
        purpose = Purpose.WORK if self.seat.state is SeatState.CONNECTED else Purpose.ENROLL
        r = SeatRunner(f"t{len(self.live)}", purpose, uses_left=self.rng.randint(1, 4), epoch=self.epoch)
        self.live[r.task_id] = True
        self.runners.append(r)

    def revoke(self) -> None:
        """As dispatch-api does it: shred, bump the generation, hard-cancel the owner's live attempts."""
        if self.seat.state not in (SeatState.CONNECTED, SeatState.EXPIRED):
            return
        self.seat = replace(self.seat, state=next_state(self.seat.state, SeatEvent.REVOKE, True),
                            generation=self.seat.generation + 1)
        self.stored = None
        self.epoch += 1
        for r in [r for r in self.runners if self.live[r.task_id]]:
            self.end(r, crashed=True)

    def sign_in(self, r: SeatRunner) -> None:
        session = len(self.vendor)
        self.vendor[session] = 0
        r.token, r.unsaved = (session, 0), True

    def act(self, r: SeatRunner) -> None:
        if self.live[r.task_id] and not r.zombie and self.rng.random() < self.crash_p:
            return self.end(r, crashed=True)
        g = self.facts(r)
        if self.rng.random() < self.revoke_p:
            self.revoke()  # lands after the broker read the attempt's liveness, before it locked the seat
        seat = self.view()
        if not r.checked_out:
            step = checkout(g, seat)
            if isinstance(step, str):
                return self.end(r)
            self.apply(r, g, step)
            r.checked_out, r.base = True, self.seat.generation
            if r.purpose is Purpose.WORK:
                r.token = self.stored
            else:
                self.sign_in(r)  # the owner signs in at the enrollment's terminal
            return None
        if r.unsaved:
            step = checkin(g, seat, r.base, OWNER_ACCOUNT, OWNER_ACCOUNT)  # every sign-in here is the owner's
            if isinstance(step, str):
                return self.end(r)
            self.apply(r, g, step, r.token)
            r.base, r.unsaved = self.seat.generation, False
            return self.end(r) if r.purpose is Purpose.ENROLL else None
        if not self.valid(r.token):  # the vendor answers 401
            if r.purpose is Purpose.WORK and self.live[r.task_id] and self.rng.random() < 0.5:
                self.late.append((r, r.base))
                return self.sign_in(r)  # the owner signs in again at this session's terminal
            step = expire(g, seat, r.base)
            if not isinstance(step, str):
                self.apply(r, g, step)
            return self.end(r)
        if self.rng.random() < 0.6:  # this turn's CLI refreshed, and the vendor rotated the token
            session, n = r.token
            self.vendor[session] = n + 1
            r.token, r.unsaved = (session, n + 1), True
            return None
        r.uses_left -= 1
        if r.uses_left <= 0 and self.live[r.task_id] and not r.zombie:
            self.clean_finishes += 1
            self.end(r)
        return None

    def deliver_late(self) -> None:
        r, generation = self.late.pop(self.rng.randrange(len(self.late)))
        g = self.facts(r)
        step = expire(g, self.view(), generation)
        if not isinstance(step, str):
            self.apply(r, g, step)

    def check(self) -> None:
        holding = [r for r in self.runners if self.live[r.task_id] and r.checked_out]
        assert len(holding) <= 1, f"two live attempts hold one rotating seat: {holding}"
        if self.seat.state is SeatState.EXPIRED:
            assert not self.valid(self.stored), "a seat expired a token the vendor still accepts"
        if self.seat.state is not SeatState.NOT_CONNECTED:
            assert (self.seat.state is SeatState.REVOKED) == (self.stored is None)

    def event(self) -> None:
        if not any(self.live[r.task_id] for r in self.runners):
            self.start()
            if self.rng.random() < self.overlap_p:
                self.start()
        if self.rng.random() < self.revoke_p:
            self.revoke()
        if self.late and self.rng.random() < 0.3:
            self.deliver_late()
        elif self.runners:
            self.act(self.rng.choice(self.runners))
        self.check()


@settings(max_examples=300, deadline=None)
@given(seed=st.integers(0, 2**32), crash_p=st.sampled_from([0.0, 0.1, 0.3]), zombie_p=st.sampled_from([0.0, 0.5]),
       overlap_p=st.sampled_from([0.0, 0.3]), revoke_p=st.sampled_from([0.0, 0.02]))
def test_seat_histories_with_crashes_between_rotation_and_check_in(seed, crash_p, zombie_p, overlap_p, revoke_p):
    w = SeatWorld(random.Random(seed), crash_p, zombie_p, overlap_p, revoke_p)
    for _ in range(300):
        w.event()
    # The sandboxes are gone and nothing crashes any more: the owner's sessions bring the seat back to a sign-in
    # the vendor accepts, signing in again where a lost rotation left a dead token behind.
    w.runners, w.late = [r for r in w.runners if not r.zombie], []
    w.crash_p = w.overlap_p = w.revoke_p = 0.0
    finished = w.clean_finishes
    for _ in range(400):
        w.event()
        if w.clean_finishes > finished and not any(w.live[r.task_id] for r in w.runners):
            break
    assert w.seat.state is SeatState.CONNECTED and w.valid(w.stored), (w.seat, w.stored, w.vendor)
