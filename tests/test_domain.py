from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from aidlc.contracts import (
    EVENTS_PER_BATCH_MAX,
    AgentKind,
    AgentSpec,
    AllowRule,
    Answer,
    AuthMode,
    Close,
    ExitCode,
    FinalReport,
    Interrupt,
    LivePolicy,
    LiveSettings,
    OutcomeDigest,
    Purpose,
    RepoRef,
    RequestOption,
    RequestResolved,
    RunnerEvent,
    RunTurn,
    Steer,
    TurnReport,
)
from aidlc.dispatch.domain import (
    DRIVER_LEASE_S,
    HEARTBEAT_STALE,
    LIST_LAG_GRACE,
    Act,
    Actor,
    AttemptRef,
    AttemptRow,
    AttemptView,
    CloseReason,
    DeleteSandbox,
    Denied,
    DriverLease,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    Limits,
    Outcome,
    OutcomeKind,
    PermissionAnswerRow,
    PermissionRequestRow,
    ProbeRunner,
    Publish,
    RecordPhase,
    RequestClose,
    SandboxObservation,
    SandboxPhase,
    SetTaskPhase,
    StartRunner,
    SteerRow,
    TaskPhase,
    TaskRow,
    TaskSnapshot,
    TaskSpec,
    Terminate,
    TerminateReason,
    TurnRow,
    TurnRunRow,
    Waiting,
    accepts_follow_up,
    admit,
    decide,
    derive_run_state,
    directives_for,
    head_sha,
    initial_settings,
    last_activity,
    live_policy,
    publish_queue,
    turn_deadline,
)
from aidlc.dispatch.live_domain import (
    CommandContext,
    DropLease,
    InsertAllowRule,
    InsertAnswer,
    InsertSteer,
    InsertTurn,
    MarkInterrupt,
    OpenRequest,
    ResolveRequest,
    SetLease,
    SetSettings,
    SettingsApplied,
    SteerDelivered,
    acts_for,
    ingest_rows,
    needs_of,
    plan_command,
    request_fate,
    steer_fate,
    terminal_control_allowed,
)
from aidlc.live_protocol import AnswerRequest, Configure, InterruptTurn, Release, Send, TakeControl

def replace(m, **kw):
    return m.model_copy(update=kw)


TASK_ID = "01jbx3k9q2w8e5r7t6y4u1i0p9"
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
P = SandboxPhase
TP = TaskPhase
K = OutcomeKind


def ref(n: int = 1) -> AttemptRef:
    return AttemptRef(TASK_ID, n)


def spec(interactive: bool = False, max_attempts: int = 2) -> TaskSpec:
    return TaskSpec(
        key="orders",
        repo=RepoRef(name="demo"),
        instruction="do it",
        interactive=interactive,
        limits=Limits(turn_timeout_s=600, session_timeout_s=3600, idle_timeout_s=300, queue_timeout_s=900),
        max_attempts=max_attempts,
    )


def task(phase: TP = TP.QUEUED, interactive: bool = False, **kw) -> TaskRow:
    return TaskRow(
        task_id=TASK_ID, run_id="run", tenant="acme", spec=kw.pop("spec", spec(interactive)),
        cancel_requested_at=kw.pop("cancel", None), close_requested_at=kw.pop("close", None),
        phase=phase, phase_reason="", created_at=T0,
    )


def attempt(n: int = 1, **kw) -> AttemptRow:
    base = dict(
        ref=ref(n), start_sha=None, sandbox_id=None, bound_at=None, phase=None, runner_started_at=None,
        runner_exit_code=None, runner_ready_at=None, runner_seen_at=None, close_reason=None, closed_at=None,
        terminate_reason=None, outcome=None, final_published_sha=None, created_at=T0,
    )
    return AttemptRow(**{**base, **kw})


def bound(n: int = 1, sid: str = "sb-1", **kw) -> AttemptRow:
    base = dict(sandbox_id=sid, bound_at=T0, phase=P.RUNNING, runner_started_at=T0, runner_ready_at=T0, runner_seen_at=T0)
    return attempt(n, **{**base, **kw})


def obs(sid: str = "sb-1", n: int = 1, phase: P = P.RUNNING, at: datetime = T0) -> SandboxObservation:
    return SandboxObservation(sandbox_id=sid, ref=ref(n), phase=phase, created_at=at)


def turn(no: int = 1, at: datetime = T0, interrupt: bool = False, published: str | None = None) -> TurnRow:
    return TurnRow(turn_no=no, instruction=f"turn {no}", actor="app", interrupt=interrupt, created_at=at, published_sha=published)


def report(no: int = 1, status: str = "succeeded", patch: str | None = "diff", summary: str = "") -> TurnReport:
    return TurnReport(turn_no=no, status=status, base_sha="base", patch=patch, summary=summary or f"did {no}")


def run(no: int = 1, n: int = 1, status: str | None = "succeeded", at: datetime = T0) -> TurnRunRow:
    rep = report(no, status) if status else None
    return TurnRunRow(turn_no=no, attempt_no=n, started_at=at, report=rep, received_at=at if rep else None)


def final(status: str = "closed") -> FinalReport:
    code = ExitCode.OK if status == "closed" else ExitCode.INFRA
    return FinalReport(base_sha="base", patch="diff", digest=OutcomeDigest(exit_code=code, status=status))


def snap(t: TaskRow, attempts=(), turns=(turn(),), runs=(), fin=None, sandboxes=(), admitted=True, controller=None,
         **live) -> TaskSnapshot:
    return TaskSnapshot(task=t, attempts=tuple(attempts), turns=tuple(turns), turn_runs=tuple(runs), final_report=fin,
                        sandboxes=tuple(sandboxes), admitted=admitted, controller_until=controller, **live)


def phases(actions) -> list[TP]:
    return [a.phase for a in actions if isinstance(a, SetTaskPhase)]


# --------------------------------------------------------------------------- start and admission


def test_new_task_inserts_first_attempt_from_base():
    assert decide(snap(task()), T0) == [InsertAttempt(ref(1), None)]


def test_cancel_before_any_attempt():
    assert decide(snap(task(cancel=T0)), T0) == [SetTaskPhase(TP.CANCELLED, "cancelled before start")]


def test_unbound_claims_only_when_admitted():
    assert decide(snap(task(), [attempt()]), T0) == [EnsureSandbox(ref(1))]
    assert decide(snap(task(), [attempt()], admitted=False), T0) == []


def test_queue_timeout_ends_timed_out_even_when_never_admitted():
    late = T0 + timedelta(seconds=901)
    actions = decide(snap(task(), [attempt()], admitted=False), late)
    assert Finalize(ref(1), Outcome(kind=K.QUEUE_TIMEOUT, reason="no sandbox within queue_timeout_s")) in actions
    assert phases(actions) == [TP.TIMED_OUT]


def test_admit_is_fifo_per_tenant_within_quota():
    waiting = [Waiting("a", "t3", T0 + timedelta(3)), Waiting("a", "t1", T0), Waiting("a", "t2", T0 + timedelta(1)),
               Waiting("b", "t4", T0)]
    assert admit(waiting, live={"a": 1}, quota={"a": 3, "b": 0}) == {"t1", "t2"}


# --------------------------------------------------------------------------- runner start


def test_bound_running_sandbox_starts_runner():
    a = attempt(sandbox_id="sb-1", bound_at=T0)
    actions = decide(snap(task(), [a], sandboxes=[obs()]), T0)
    assert actions == [RecordPhase(ref(1), P.RUNNING), StartRunner(ref(1)), SetTaskPhase(TP.STARTING)]


def test_bound_but_not_yet_listed_waits_within_grace_then_is_lost():
    a = attempt(sandbox_id="sb-1", bound_at=T0)
    assert decide(snap(task(TP.STARTING), [a]), T0 + timedelta(seconds=5)) == []
    late = decide(snap(task(TP.STARTING), [a]), T0 + LIST_LAG_GRACE + timedelta(seconds=1))
    assert any(isinstance(x, Finalize) and x.outcome.kind is K.LOST for x in late)


def test_stale_heartbeat_probes_runner_and_recorded_exit_is_infra_retry():
    a = bound()
    stale = T0 + HEARTBEAT_STALE + timedelta(seconds=1)
    assert ProbeRunner(ref(1)) in decide(snap(task(TP.WORKING), [a], sandboxes=[obs()]), stale)
    dead = bound(runner_exit_code=-1)
    actions = decide(snap(task(TP.WORKING), [dead], sandboxes=[obs()]), stale)
    assert actions[0].outcome.kind is K.INFRA_FAILED
    assert DeleteSandbox("sb-1") in actions and InsertAttempt(ref(2), None) in actions


# --------------------------------------------------------------------------- batch


def test_batch_turn_succeeded_publishes_and_closes():
    actions = decide(snap(task(TP.WORKING), [bound()], runs=[run()], sandboxes=[obs()]), T0)
    assert Publish(1, 1, None) in actions
    assert RequestClose(ref(1), CloseReason.BATCH_DONE) in actions
    assert phases(actions) == [TP.CLOSING]


def test_batch_closed_succeeds_only_after_publish():
    a = bound(close_reason=CloseReason.BATCH_DONE, closed_at=T0)
    unpublished = decide(snap(task(TP.CLOSING), [a], runs=[run()], fin=final(), sandboxes=[obs()]), T0)
    assert unpublished[:2] == [Finalize(ref(1), Outcome(kind=K.CLOSED)), DeleteSandbox("sb-1")]
    assert Publish(1, 1, None) in unpublished and TP.SUCCEEDED not in phases(unpublished)
    done = replace(a, outcome=Outcome(kind=K.CLOSED))
    after = decide(snap(task(TP.CLOSING), [done], turns=[turn(published="c1")], runs=[run()], fin=final()), T0)
    assert after == [SetTaskPhase(TP.SUCCEEDED, "")]


def test_batch_agent_failure_never_publishes_and_fails():
    runs = [run(status="agent_failed")]
    assert publish_queue(snap(task(), [bound()], runs=runs)) == []
    done = bound(close_reason=CloseReason.BATCH_DONE, outcome=Outcome(kind=K.CLOSED))
    assert phases(decide(snap(task(TP.CLOSING), [done], runs=runs, fin=final()), T0)) == [TP.FAILED]


def test_batch_rejects_follow_ups():
    assert accepts_follow_up(spec(False), TP.WORKING, False, False, False) == "batch tasks take no follow-up turns"
    assert accepts_follow_up(spec(True), TP.IDLE, False, False, False) is None
    assert accepts_follow_up(spec(True), TP.IDLE, False, True, False) == "session is closing"


# --------------------------------------------------------------------------- interactive sessions


def test_interactive_idle_waits_then_closes_on_idle():
    t = task(TP.IDLE, interactive=True)
    s = snap(t, [bound(runner_seen_at=T0 + timedelta(seconds=300))], runs=[run()], turns=[turn(published="c1")], sandboxes=[obs()])
    assert decide(s, T0 + timedelta(seconds=200)) == []
    assert RequestClose(ref(1), CloseReason.IDLE) in decide(s, T0 + timedelta(seconds=301))


def test_live_controller_keeps_session_open():
    t = task(TP.IDLE, interactive=True)
    s = snap(t, [bound(runner_seen_at=T0 + timedelta(seconds=390))], runs=[run()], turns=[turn(published="c1")], sandboxes=[obs()],
             controller=T0 + timedelta(seconds=290))
    assert decide(s, T0 + timedelta(seconds=400)) == []


def test_follow_up_pending_is_working_not_idle_and_never_closes_for_idle():
    t = task(TP.IDLE, interactive=True)
    s = snap(t, [bound(runner_seen_at=T0 + timedelta(seconds=990))], runs=[run()], turns=[turn(published="c1"), turn(2)], sandboxes=[obs()])
    assert decide(s, T0 + timedelta(seconds=999)) == [SetTaskPhase(TP.WORKING)]


def test_user_close_waits_for_running_turn():
    t = task(TP.WORKING, interactive=True, close=T0)
    running = snap(t, [bound()], runs=[run(status=None)], sandboxes=[obs()])
    assert not any(isinstance(a, RequestClose) for a in decide(running, T0))
    finished = snap(t, [bound()], runs=[run()], sandboxes=[obs()])
    assert RequestClose(ref(1), CloseReason.USER) in decide(finished, T0)


def test_session_deadline_interrupts_running_turn_then_hard_stops():
    t = task(TP.WORKING, interactive=True)
    s = snap(t, [bound()], runs=[run(status=None, at=T0 + timedelta(seconds=3500))], sandboxes=[obs()])
    assert RequestClose(ref(1), CloseReason.DEADLINE) in decide(s, T0 + timedelta(seconds=3601))
    closing = snap(t, [bound(close_reason=CloseReason.DEADLINE, closed_at=T0 + timedelta(seconds=3601))],
                   runs=[run(status=None, at=T0 + timedelta(seconds=3500))], sandboxes=[obs()])
    assert decide(closing, T0 + timedelta(seconds=3601 + 121)) == [Terminate(ref(1), TerminateReason.SESSION_DEADLINE)]


def test_turn_hard_deadline_terminates_and_times_out():
    s = snap(task(TP.WORKING), [bound()], runs=[run(status=None)], sandboxes=[obs()])
    assert decide(s, T0 + timedelta(seconds=600 + 61)) == [Terminate(ref(1), TerminateReason.TURN_DEADLINE)]
    gone = snap(task(TP.WORKING), [bound(terminate_reason=TerminateReason.TURN_DEADLINE)], runs=[run(status=None)])
    actions = decide(gone, T0 + timedelta(seconds=700))
    assert actions[0].outcome.kind is K.TIMED_OUT and phases(actions) == [TP.TIMED_OUT]


def test_interactive_close_publishes_turns_then_final_snapshot_chained():
    t = task(TP.CLOSING, interactive=True)
    a = bound(close_reason=CloseReason.USER, closed_at=T0, outcome=Outcome(kind=K.CLOSED))
    runs = [run(1), run(2, status="agent_failed"), run(3)]
    turns = [turn(1, published="c1"), turn(2), turn(3)]
    s = snap(t, [a], turns=turns, runs=runs, fin=final())
    assert publish_queue(s) == [Publish(1, 3, "c1"), Publish(1, None, None)]
    assert decide(s, T0) == [Publish(1, 3, "c1"), ]
    published = snap(t, [replace(a, final_published_sha="f1")], turns=[turn(1, published="c1"), turn(2), turn(3, published="c3")], runs=runs, fin=final())
    assert head_sha(published) == "f1"
    assert decide(published, T0) == [SetTaskPhase(TP.SUCCEEDED, "closed: user")]


# --------------------------------------------------------------------------- duplicates, loss, retry, cancel


def test_duplicate_of_bound_sandbox_is_reaped_but_unbound_candidates_are_kept():
    dup = obs("sb-2")
    actions = decide(snap(task(TP.WORKING), [bound()], runs=[run(status=None)], sandboxes=[obs(), dup]), T0)
    assert actions == [DeleteSandbox("sb-2")]
    unbound = decide(snap(task(), [attempt()], sandboxes=[obs("sb-1"), obs("sb-2")]), T0)
    assert unbound == [EnsureSandbox(ref(1))]


def test_old_attempt_and_terminal_task_sandboxes_are_reaped():
    assert decide(snap(task(TP.QUEUED), [attempt(1, outcome=Outcome(kind=K.LOST)), attempt(2)], sandboxes=[obs("old", 1)]), T0)[0] == DeleteSandbox("old")
    assert decide(snap(task(TP.FAILED), [bound()], sandboxes=[obs()]), T0) == [DeleteSandbox("sb-1")]


def test_lost_sandbox_publishes_backlog_then_retries_from_head():
    t = task(TP.WORKING, interactive=True)
    runs = [run(1), run(2, status=None)]
    s = snap(t, [bound()], turns=[turn(1), turn(2)], runs=runs)
    first = decide(s, T0 + timedelta(seconds=1))
    assert first[0] == Finalize(ref(1), Outcome(kind=K.LOST, reason="sandbox vanished without a terminate request"))
    assert first[1:] == [Publish(1, 1, None), SetTaskPhase(TP.CLOSING)]
    lost = bound(outcome=Outcome(kind=K.LOST))
    after = decide(snap(t, [lost], turns=[turn(1, published="c1"), turn(2)], runs=runs), T0)
    assert after[0] == InsertAttempt(ref(2), "c1")


def test_retry_exhausted_fails():
    s = snap(task(TP.WORKING, spec=spec(max_attempts=1)), [bound(outcome=Outcome(kind=K.LOST))], runs=[run(status=None)])
    assert phases(decide(s, T0)) == [TP.FAILED]


def test_cancel_terminates_live_then_ends_cancelled_without_publishing():
    t = task(TP.WORKING, interactive=True, cancel=T0)
    live = snap(t, [bound()], runs=[run()], sandboxes=[obs()])
    assert decide(live, T0) == [Terminate(ref(1), TerminateReason.CANCELLED)]
    gone = snap(t, [bound(terminate_reason=TerminateReason.CANCELLED)], runs=[run()])
    actions = decide(gone, T0)
    assert not any(isinstance(a, Publish) for a in actions)
    assert phases(actions) == [TP.CANCELLED]


def test_infra_final_report_retries():
    s = snap(task(TP.WORKING), [bound()], runs=[run(status="infra")], fin=final("infra"), sandboxes=[obs()])
    actions = decide(s, T0)
    assert actions[0].outcome.kind is K.INFRA_FAILED and InsertAttempt(ref(2), None) in actions


def test_terminal_task_is_immutable():
    for p in (TP.SUCCEEDED, TP.FAILED, TP.TIMED_OUT, TP.CANCELLED):
        assert decide(snap(task(p, cancel=T0), [bound()]), T0) == []


def _dir(attempt_row, turns, runs, current=None, s=None):
    s = s or spec(True)
    view = AttemptView(s, attempt_row, tuple(turns), tuple(runs), None, initial_settings(s))
    dset, handed = directives_for(view, current, now=T0)
    return dset.turn, handed


def test_directive_hands_out_turns_in_order_and_waits_while_one_runs():
    d, handed = _dir(bound(), [turn(1), turn(2)], [])
    assert isinstance(d, RunTurn) and d.turn_no == 1 and handed.turn_no == 1 and d.history == ()
    assert _dir(bound(), [turn(1), turn(2)], [run(1, status=None)], current=1) == (None, None)
    d2, handed2 = _dir(bound(), [turn(1), turn(2)], [run(1)])
    assert d2.turn_no == 2 and handed2.turn_no == 2


def test_directive_reissues_a_turn_the_runner_lost():
    d, handed = _dir(bound(), [turn(1)], [run(1, status=None)], current=None)
    assert isinstance(d, RunTurn) and d.turn_no == 1 and handed is None


def test_directive_interrupts_when_a_later_turn_asks():
    assert _dir(bound(), [turn(1), turn(2, interrupt=True)], [run(1, status=None)], current=1)[0] == Interrupt(turn_no=1)


def test_directive_hands_a_turn_out_again_before_interrupting_a_runner_that_never_took_it():
    turns = [turn(1), turn(2, interrupt=True)]
    d, handed = _dir(bound(), turns, [run(1, status=None)], current=None)
    assert isinstance(d, RunTurn) and d.turn_no == 1 and handed is None
    assert _dir(bound(), turns, [run(1, status=None)], current=1)[0] == Interrupt(turn_no=1)
    deadline = bound(close_reason=CloseReason.DEADLINE)
    assert isinstance(_dir(deadline, [turn(1)], [run(1, status=None)], current=None)[0], RunTurn)


def test_directive_close_only_after_running_turn_reports():
    closing = bound(close_reason=CloseReason.USER)
    assert _dir(closing, [turn(1)], [run(1, status=None)], current=1)[0] is None
    assert _dir(closing, [turn(1), turn(2)], [run(1)])[0] == Close(reason="user")
    deadline = bound(close_reason=CloseReason.DEADLINE)
    assert _dir(deadline, [turn(1)], [run(1, status=None)], current=1)[0] == Interrupt(turn_no=1)


def test_directive_on_retry_reruns_unfinished_turn_with_history():
    runs = [run(1, 1), run(2, 1, status="infra")]
    d, handed = _dir(bound(2, "sb-2"), [turn(1), turn(2)], runs)
    assert d.turn_no == 2 and handed.turn_no == 2
    assert [b.turn_no for b in d.history] == [1] and d.history[0].summary == "did 1"


def test_run_state_derivation():
    assert derive_run_state([TP.WORKING, TP.SUCCEEDED]) == "running"
    assert derive_run_state([TP.SUCCEEDED, TP.FAILED]) == "partial"


@pytest.mark.parametrize("phase", list(TP))
def test_decide_is_stable_on_its_own_output_snapshot(phase):
    s = snap(task(phase), [bound()], runs=[run(status=None)], sandboxes=[obs()])
    assert decide(s, T0) == decide(s, T0)


ALICE, BOB = Actor("alice"), Actor("bob")
OPTIONS = (RequestOption(option_id="ok1", kind="allow_once", label="Allow"),
           RequestOption(option_id="okA", kind="allow_always", label="Always allow"),
           RequestOption(option_id="no1", kind="reject_once", label="Reject"))
NPM = AllowRule(tool_kind="execute", title_prefix="Run `npm")


def request(rid: str = "r-1", n: int = 1, turn_no: int = 1, kind: str = "permission", opened: datetime = T0,
            resolved: datetime | None = None, deadline: datetime | None = None) -> PermissionRequestRow:
    return PermissionRequestRow(
        attempt_no=n, request_id=rid, kind=kind, turn_no=turn_no, title="Run `npm test`", tool_kind="execute",
        rule_prefix="Run `npm", options=OPTIONS if kind == "permission" else (), opened_at=opened, deadline=deadline,
        resolved_at=resolved, resolution=RequestResolved(request_id=rid, outcome="allowed", by="policy") if resolved else None)


def answer_row(rid: str = "r-1", n: int = 1) -> PermissionAnswerRow:
    return PermissionAnswerRow(attempt_no=n, request_id=rid, answer_id=f"cmd-{rid}", decision="allow_once", option_id="ok1",
                               actor="alice", created_at=T0)


def steer_row(sid: str, turn_no: int = 1, delivered_attempt: int | None = None) -> SteerRow:
    return SteerRow(steer_id=sid, turn_no=turn_no, text=f"steer {sid}", actor="alice", created_at=T0,
                    delivered_at=T0 if delivered_attempt else None, delivered_attempt=delivered_attempt)


def live_view(attempt_row: AttemptRow | None = None, turns=(turn(1),), runs=(), s: TaskSpec | None = None, **kw) -> AttemptView:
    s = s or spec(True)
    settings = kw.pop("settings", initial_settings(s))
    return AttemptView(s, attempt_row or bound(), tuple(turns), tuple(runs), None, settings, **kw)


def test_directive_set_always_carries_the_desired_settings_and_every_rule():
    dset, handed = directives_for(live_view(settings=LiveSettings(mode="plan"), settings_rev=3, rules=(NPM,)), None, now=T0)
    assert (dset.settings.rev, dset.settings.settings.mode) == (3, "plan")
    assert dset.rules == (NPM,) and isinstance(dset.turn, RunTurn) and handed.turn_no == 1


def test_resending_the_same_rows_gives_the_same_set():
    v = live_view(runs=[run(1, status=None)], steers=(steer_row("s-1"),), requests=(request(),), answers=(answer_row(),))
    assert directives_for(v, 1, now=T0) == directives_for(v, 1, now=T0 + timedelta(seconds=5))


def test_bare_interrupt_stops_the_running_turn_and_the_queue_runs_on():
    stopped = turn(1).model_copy(update={"interrupt_requested_at": T0})
    dset, _ = directives_for(live_view(turns=[stopped, turn(2)], runs=[run(1, status=None)]), 1, now=T0)
    assert dset.turn == Interrupt(turn_no=1)
    dset, handed = directives_for(live_view(turns=[stopped, turn(2)], runs=[run(1, status="interrupted")]), None, now=T0)
    assert dset.turn.turn_no == 2 and handed.turn_no == 2


def test_answers_go_out_only_for_this_attempts_open_requests():
    v = live_view(runs=[run(1, status=None)], requests=(request("r-1"), request("r-2", resolved=T0)),
                  answers=(answer_row("r-1"), answer_row("r-2")))
    dset, _ = directives_for(v, 1, now=T0)
    assert dset.answers == (Answer(answer_id="cmd-r-1", request_id="r-1", decision="allow_once", option_id="ok1", actor="alice"),)
    retried = live_view(bound(2, "sb-2"), runs=[run(1, 2, status=None)], requests=(request("r-1"),), answers=(answer_row("r-1"),))
    assert directives_for(retried, 1, now=T0)[0].answers == ()


def test_steers_reach_the_running_turn_once_per_attempt():
    steers = (steer_row("new"), steer_row("heard-in-1", delivered_attempt=1), steer_row("heard-in-2", delivered_attempt=2),
              steer_row("for-2", turn_no=2))
    rerun = live_view(bound(2, "sb-2"), turns=[turn(1), turn(2)], runs=[run(1, 1, status="infra"), run(1, 2, status=None)],
                      steers=steers)
    dset, _ = directives_for(rerun, 1, now=T0)
    assert [x.steer_id for x in dset.steers] == ["new", "heard-in-1"]
    assert dset.steers[0] == Steer(steer_id="new", turn_no=1, text="steer new", actor="alice")
    idle = live_view(turns=[turn(1), turn(2)], runs=[run(1)], steers=steers)
    assert directives_for(idle, None, now=T0)[0].steers == ()


def test_steer_fate_is_derived():
    runs = [run(1), run(2, status=None)]
    assert steer_fate(steer_row("a", 1, delivered_attempt=1), runs) == "delivered"
    assert steer_fate(steer_row("b", 1), runs) == "missed"
    assert steer_fate(steer_row("c", 2), runs) == "pending"


def test_request_fate_is_a_derived_state_machine():
    assert request_fate(request(), None, attempt_live=True) == "pending"
    assert request_fate(request(), answer_row(), attempt_live=True) == "answered"
    assert request_fate(request(resolved=T0), answer_row(), attempt_live=True) == "resolved"
    assert request_fate(request(), answer_row(), attempt_live=False) == "expired"
    assert request_fate(request(resolved=T0), None, attempt_live=False) == "resolved"


def test_needs_an_answer_only_while_a_live_request_waits_on_nobody_yet():
    assert needs_of([request()], [], live_attempt=1) == "answer"
    assert needs_of([request()], [answer_row()], live_attempt=1) is None
    assert needs_of([request()], [], live_attempt=2) is None
    assert needs_of([request(resolved=T0)], [], live_attempt=1) is None


def test_turn_clock_pauses_while_the_agent_waits_on_a_person():
    r = run(1, status=None)
    at = lambda s: T0 + timedelta(seconds=s)  # noqa: E731
    assert turn_deadline(r, [], 600, at(400)) == at(600)
    assert turn_deadline(r, [request(opened=at(100))], 600, at(400)) == at(900)
    assert turn_deadline(r, [request(opened=at(100), resolved=at(150))], 600, at(400)) == at(650)
    assert turn_deadline(r, [request(opened=at(100), deadline=at(200))], 600, at(400)) == at(700), "no pause past its deadline"
    overlap = [request("a", opened=at(100), resolved=at(300)), request("b", opened=at(200), resolved=at(400))]
    assert turn_deadline(r, overlap, 600, at(500)) == at(900), "overlapping waits count once"
    other = [request(turn_no=2, opened=at(100)), request(n=2, opened=at(100))]
    assert turn_deadline(r, other, 600, at(400)) == at(600)
    rehanded = run(1, status=None, at=at(500))
    assert turn_deadline(rehanded, [request(opened=at(100), resolved=at(300))], 600, at(600)) == at(1100), "an earlier try"

    s = snap(task(TP.WORKING, interactive=True), [bound()], runs=[r], sandboxes=[obs()])
    late = at(600 + 61 + 1000)
    assert decide(s, late) == [Terminate(ref(1), TerminateReason.TURN_DEADLINE)]
    waiting = snap(task(TP.WORKING, interactive=True), [bound(runner_seen_at=late)], runs=[r], sandboxes=[obs()],
                   requests=(request(opened=at(10)),))
    assert decide(waiting, late) == []


def test_live_commands_keep_the_session_open():
    t = task(TP.IDLE, interactive=True)
    a = bound(runner_seen_at=T0 + timedelta(seconds=390))
    base = dict(runs=[run()], turns=[turn(published="c1")], sandboxes=[obs()])
    assert RequestClose(ref(1), CloseReason.IDLE) in decide(snap(t, [a], **base), T0 + timedelta(seconds=400))
    s = snap(t, [a], **base, last_command_at=T0 + timedelta(seconds=290))
    assert last_activity(s, a) == T0 + timedelta(seconds=290)
    assert decide(s, T0 + timedelta(seconds=400)) == []



def test_ingest_projects_requests_steers_and_settings_and_a_replay_is_the_same_projection():
    def ev(seq: int, type_: str, data: dict, turn_no: int | None = 1) -> RunnerEvent:
        return RunnerEvent(seq=seq, ts="2026-10-25T12:00:00+00:00", type=type_, turn_no=turn_no, data=data)

    events = [
        ev(0, "agent.text", {"stream": "m:1", "offset": 0, "text": "hi"}),
        ev(1, "request.opened", {"request_id": "r-1", "kind": "permission", "title": "Run `npm test`", "tool_kind": "execute",
                                 "rule_prefix": "Run `npm", "options": [o.model_dump() for o in OPTIONS], "timeout_s": 60}),
        ev(2, "request.resolved", {"request_id": "r-1", "outcome": "allowed", "option_id": "ok1", "by": "person",
                                   "answer_id": "cmd-1", "actor": "alice"}),
        ev(3, "user.message", {"source": "steer", "steer_id": "s-1", "actor": "alice", "text": "also refunds"}),
        ev(4, "user.message", {"source": "turn", "actor": "alice", "text": "turn 2"}),
        ev(5, "session.settings", {"rev": 2, "settings": {"mode": "plan"}, "applied": True}),
        ev(6, "session.settings", {"rev": 3, "settings": {"mode": "edits"}, "applied": False}),
    ]
    rows = ingest_rows(1, events, T0)
    assert [r.seq for r in rows] == list(range(7)) and all(r.type == e.type for r, e in zip(rows, events, strict=True))
    effects = [effect for r in rows for effect in r.effects]
    assert [type(e) for e in effects] == [OpenRequest, ResolveRequest, SteerDelivered, SettingsApplied]
    opened = effects[0].row
    assert (opened.attempt_no, opened.turn_no, opened.opened_at, opened.deadline) == (1, 1, T0, T0 + timedelta(seconds=60))
    assert effects[1].resolution.answer_id == "cmd-1" and effects[2] == SteerDelivered("s-1", 1, T0)
    assert effects[3] == SettingsApplied(2)
    assert ingest_rows(1, events, T0) == rows


def test_ingest_refuses_a_bad_event_alone_and_records_why_at_its_seq():
    def ev(seq: int, type_: str, data: dict, turn_no: int | None = 1, ts: str = "2026-10-25T12:00:00+00:00") -> RunnerEvent:
        return RunnerEvent(seq=seq, ts=ts, type=type_, turn_no=turn_no, data=data)

    good = ev(0, "agent.text", {"stream": "m:1", "offset": 0, "text": "hi"})
    naive = ev(1, "turn.started", {}, ts="2026-10-25T12:00:00")
    unparseable = ev(2, "request.opened", {"request_id": "r-2", "kind": "permission", "title": "x"}, turn_no=None)
    rows = ingest_rows(1, [good, naive, unparseable], T0)
    assert (rows[0].type, rows[0].data) == ("agent.text", good.data)
    for row, seq, why in ((rows[1], 1, "UTC offset"), (rows[2], 2, "turn_no")):
        assert (row.seq, row.type, row.ts, row.effects) == (seq, "runner.error", T0, ())
        assert row.data["seq"] == seq and why in row.data["reason"]
    many = ingest_rows(1, [ev(i, "agent.message", {"text": str(i)}) for i in range(EVENTS_PER_BATCH_MAX + 2)], T0)
    assert [r.type for r in many].count("runner.error") == 2 and many[EVENTS_PER_BATCH_MAX].type == "runner.error"


def cctx(s: TaskSpec | None = None, lease: DriverLease | None = None, running: int | None = 1, **kw) -> CommandContext:
    s = s or spec(True)
    return CommandContext(
        spec=s, phase=kw.pop("phase", TP.WORKING), cancel_requested=False, close_requested=kw.pop("close", False), closing=False,
        settings=kw.pop("settings", initial_settings(s)), settings_rev=kw.pop("rev", 0), lease=lease,
        live_attempt=kw.pop("live_attempt", 1), running_turn=running, requests=tuple(kw.pop("requests", ())),
        answers=tuple(kw.pop("answers", ())))


TAKE = SetLease("alice", T0 + timedelta(seconds=DRIVER_LEASE_S), changed_hands=True)


def subscription_spec(kind: AgentKind = AgentKind.STUB) -> TaskSpec:
    return TaskSpec(key="orders", repo=RepoRef(name="demo"), instruction="do it", interactive=True, owner="alice",
                    agent=AgentSpec(kind=kind, auth=AuthMode.SUBSCRIPTION))


def enrollment_spec() -> TaskSpec:
    return TaskSpec(key="enroll", purpose=Purpose.ENROLL, interactive=True, owner="alice",
                    agent=AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION))


def test_the_first_command_takes_the_free_lease():
    assert plan_command(cctx(), ALICE, Send(text="next"), T0) == (TAKE, InsertTurn("next", interrupt=False))
    assert plan_command(cctx(), ALICE, Send(text="now", dispatch="interrupt"), T0) == (TAKE, InsertTurn("now", interrupt=True))


def test_another_person_is_not_driver_until_they_take_control_or_the_lease_lapses():
    held = DriverLease("alice", T0 + timedelta(seconds=10))
    denied = plan_command(cctx(lease=held), BOB, Send(text="mine"), T0)
    assert isinstance(denied, Denied) and denied.code == "not_driver"
    assert plan_command(cctx(lease=held), BOB, TakeControl(), T0) == (SetLease("bob", TAKE.until, changed_hands=True),)
    renew = SetLease("alice", TAKE.until, changed_hands=False)
    assert plan_command(cctx(lease=held), ALICE, InterruptTurn(), T0) == (renew, MarkInterrupt(1)), "the holder renews"
    lapsed = DriverLease("alice", T0)
    assert plan_command(cctx(lease=lapsed), BOB, Send(text="mine"), T0)[0] == SetLease("bob", TAKE.until, changed_hands=True)
    assert plan_command(cctx(lease=lapsed), ALICE, Send(text="back"), T0)[0] == TAKE, "a lapsed lease taken again is news"


def test_release_drops_only_your_own_lease():
    held = DriverLease("alice", T0 + timedelta(seconds=10))
    assert plan_command(cctx(lease=held), ALICE, Release(), T0) == (DropLease(),)
    assert plan_command(cctx(lease=held), BOB, Release(), T0) == ()


def test_a_refused_command_writes_nothing_not_even_the_lease():
    for c, cmd, code in [
        (cctx(close=True), Send(text="x"), "refused"),
        (cctx(phase=TP.SUCCEEDED), Configure(mode="plan"), "refused"),
        (cctx(spec(False)), Send(text="x"), "batch"),
        (cctx(running=None), Send(text="x", dispatch="steer"), "not_running"),
        (cctx(running=None), InterruptTurn(), "not_running"),
        (cctx(), InterruptTurn(turn_no=2), "not_running"),
    ]:
        denied = plan_command(c, ALICE, cmd, T0)
        assert isinstance(denied, Denied) and denied.code == code, (cmd, denied)


def test_on_a_subscription_only_the_owner_drives_answers_and_configures():
    s = subscription_spec()
    for cmd in (Send(text="x"), Send(text="x", dispatch="steer"), InterruptTurn(), Configure(mode="plan"), TakeControl(),
                AnswerRequest(request_id="r-1", decision="allow_once")):
        denied = plan_command(cctx(s, requests=[request()]), BOB, cmd, T0)
        assert isinstance(denied, Denied) and denied.code == "not_owner", cmd
        assert not isinstance(plan_command(cctx(s, requests=[request()]), ALICE, cmd, T0), Denied), cmd
    assert Act.DRIVE in acts_for(Configure(mode="plan")) and acts_for(Release()) == ()


def test_steer_joins_the_running_turn_where_the_agent_can_steer():
    assert plan_command(cctx(), ALICE, Send(text="also refunds", dispatch="steer"), T0) == (TAKE, InsertSteer(1, "also refunds"))
    claude_plan = cctx(subscription_spec(AgentKind.CLAUDE_CODE))
    assert plan_command(claude_plan, ALICE, Send(text="x", dispatch="steer"), T0) == (TAKE, InsertSteer(1, "x"))
    assert plan_command(cctx(enrollment_spec()), ALICE, Send(text="x", dispatch="steer"), T0).code == "steer_unsupported"


def test_an_answer_by_decision_picks_the_agents_own_option():
    c = cctx(requests=[request()])
    always = plan_command(c, ALICE, AnswerRequest(request_id="r-1", decision="allow_always"), T0)
    assert always == (TAKE, InsertAnswer(1, "r-1", "allow_always", "okA", None, ""), InsertAllowRule(NPM))
    deny = plan_command(c, ALICE, AnswerRequest(request_id="r-1", decision="deny", reason="not on main"), T0)
    assert deny == (TAKE, InsertAnswer(1, "r-1", "deny", "no1", None, "not on main"))
    by_option = plan_command(c, ALICE, AnswerRequest(request_id="r-1", option_id="ok1"), T0)
    assert by_option == (TAKE, InsertAnswer(1, "r-1", "allow_once", "ok1", None, ""))
    for bad in (AnswerRequest(request_id="r-1", option_id="nope"), AnswerRequest(request_id="r-1", decision="answer", values={})):
        assert plan_command(c, ALICE, bad, T0).code == "bad_answer"
    question = cctx(requests=[request(kind="question")])
    assert plan_command(question, ALICE, AnswerRequest(request_id="r-1", decision="answer", values={"name": "x"}), T0) == (
        TAKE, InsertAnswer(1, "r-1", "answer", None, {"name": "x"}, ""))
    assert plan_command(question, ALICE, AnswerRequest(request_id="r-1", decision="allow_once"), T0).code == "bad_answer"


def test_an_answer_lands_once_and_never_on_a_gone_agent():
    cmd = AnswerRequest(request_id="r-1", decision="allow_once")
    assert plan_command(cctx(requests=[request()], answers=[answer_row()]), ALICE, cmd, T0).code == "already_answered"
    assert plan_command(cctx(requests=[request(resolved=T0)]), ALICE, cmd, T0).code == "already_answered"
    assert plan_command(cctx(requests=[request()], live_attempt=2), ALICE, cmd, T0).code == "expired"
    assert plan_command(cctx(), ALICE, cmd, T0).code == "unknown_request"


def test_configure_respects_the_agents_caps_and_an_unchanged_setting_writes_only_the_lease():
    copilot = TaskSpec(key="orders", repo=RepoRef(name="demo"), instruction="do it", interactive=True,
                       agent=AgentSpec(kind=AgentKind.COPILOT))
    assert plan_command(cctx(copilot), ALICE, Configure(mode="plan"), T0).code == "unsupported"
    assert plan_command(cctx(copilot), ALICE, Configure(mode="edits", model="m2"), T0) == (
        TAKE, SetSettings(LiveSettings(mode="edits", model="m2"), 1))
    assert plan_command(cctx(copilot, rev=4), ALICE, Configure(mode="ask"), T0) == (TAKE,)
    assert plan_command(cctx(subscription_spec(AgentKind.CLAUDE_CODE)), ALICE, Configure(mode="plan"), T0) == (
        TAKE, SetSettings(LiveSettings(mode="plan", model=None), 1))
    assert plan_command(cctx(enrollment_spec()), ALICE, Configure(mode="plan"), T0).code == "unsupported"


def test_terminal_control_follows_the_driver():
    held = DriverLease("alice", T0 + timedelta(seconds=10))
    assert terminal_control_allowed(None, BOB, T0) and terminal_control_allowed(held, ALICE, T0)
    assert not terminal_control_allowed(held, BOB, T0)
    assert terminal_control_allowed(DriverLease("alice", T0), BOB, T0)


def test_live_policy_and_the_specs_live_rules():
    assert live_policy(spec(False)) == LivePolicy(mode="auto")
    assert live_policy(spec(True)) == LivePolicy(mode="ask")
    assert live_policy(subscription_spec(AgentKind.CLAUDE_CODE)) == LivePolicy(mode="ask"), "the SDK on the owner's login"
    assert live_policy(enrollment_spec()) is None, "an enrollment has no turn to run live"
    assert live_policy(subscription_spec()) == LivePolicy(mode="ask")
    with pytest.raises(ValueError, match="batch task runs auto"):
        TaskSpec(key="k", repo=RepoRef(name="demo"), instruction="x", live=LivePolicy(mode="ask"))
    with pytest.raises(ValueError, match="no plan mode"):
        TaskSpec(key="k", repo=RepoRef(name="demo"), instruction="x", interactive=True, live=LivePolicy(mode="plan"),
                 agent=AgentSpec(kind=AgentKind.COPILOT))
