from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from aidlc.contracts import Close, ExitCode, FinalReport, Interrupt, OutcomeDigest, RepoRef, RunTurn, TurnReport, Wait
from aidlc.dispatch.domain import (
    HEARTBEAT_STALE,
    LIST_LAG_GRACE,
    AttemptRef,
    AttemptRow,
    CloseReason,
    DeleteSandbox,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    Limits,
    Outcome,
    OutcomeKind,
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
    TerminateReason,
    TurnRow,
    TurnRunRow,
    Waiting,
    accepts_follow_up,
    admit,
    decide,
    derive_run_state,
    directive_for,
    head_sha,
    publish_queue,
)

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


def snap(t: TaskRow, attempts=(), turns=(turn(),), runs=(), fin=None, sandboxes=(), admitted=True, controller=None) -> TaskSnapshot:
    return TaskSnapshot(task=t, attempts=tuple(attempts), turns=tuple(turns), turn_runs=tuple(runs), final_report=fin,
                        sandboxes=tuple(sandboxes), admitted=admitted, controller_until=controller)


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


# --------------------------------------------------------------------------- directive_for


def _dir(attempt_row, turns, runs, current=None, s=None):
    return directive_for(s or spec(True), attempt_row, tuple(turns), tuple(runs), current, now=T0, resume_requested_at=None)


def test_directive_hands_out_turns_in_order_and_waits_while_one_runs():
    d, handed = _dir(bound(), [turn(1), turn(2)], [])
    assert isinstance(d, RunTurn) and d.turn_no == 1 and handed.turn_no == 1 and d.history == ()
    assert _dir(bound(), [turn(1), turn(2)], [run(1, status=None)], current=1) == (Wait(), None)
    d2, handed2 = _dir(bound(), [turn(1), turn(2)], [run(1)])
    assert d2.turn_no == 2 and handed2.turn_no == 2


def test_directive_reissues_a_turn_the_runner_lost():
    d, handed = _dir(bound(), [turn(1)], [run(1, status=None)], current=None)
    assert isinstance(d, RunTurn) and d.turn_no == 1 and handed is None


def test_directive_interrupts_when_a_later_turn_asks():
    assert _dir(bound(), [turn(1), turn(2, interrupt=True)], [run(1, status=None)], current=1)[0] == Interrupt(turn_no=1)


def test_directive_close_only_after_running_turn_reports():
    closing = bound(close_reason=CloseReason.USER)
    assert _dir(closing, [turn(1)], [run(1, status=None)], current=1)[0] == Wait()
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
