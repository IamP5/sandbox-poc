"""The three Postgres stores against a real database: idempotency, set-once fields, the turn queue,
the API/reconciler close race, ingest, column ownership per role, and terminal attach."""
from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from aidlc.contracts import (
    AgentKind,
    AgentSpec,
    AuthMode,
    Blocker,
    Close,
    ExitCode,
    FinalReport,
    Interrupt,
    LivePolicy,
    OutcomeDigest,
    Purpose,
    RunTurn,
    TurnReport,
    Wait,
)
from aidlc.dispatch.domain import (
    Actor,
    AttemptRef,
    CloseReason,
    Outcome,
    OutcomeKind,
    SandboxPhase,
    SeatKey,
    TaskPhase,
    TaskSpec,
    TerminateReason,
    last_activity,
)
from aidlc.dispatch.live_domain import EventRow
from aidlc.dispatch.live_store import LiveStore
from aidlc.dispatch.reconciler import snapshots
from aidlc.dispatch.store import (
    AttachStore,
    AttemptGone,
    IdempotencyMismatch,
    ReconcilerStore,
    ReportFrozen,
    UnknownTask,
    create_pool,
    new_ulid,
    ticket_sha256,
)
from aidlc.live_protocol import Receipt, Release, Send
from aidlc.seats import SeatState

pytest_plugins = ["test_cp_pg"]

SHA = "a" * 40


def spec(key: str = "orders", *, interactive: bool = True, instruction: str | None = None) -> TaskSpec:
    return TaskSpec.model_validate({
        "key": key, "repo": {"name": "demo"}, "instruction": instruction or f"build {key}", "interactive": interactive,
    })


def report(turn_no: int = 1, status: str = "succeeded", *, patch: str = "diff --git a/x b/x", summary: str = "did it") -> TurnReport:
    return TurnReport(turn_no=turn_no, status=status, summary=summary, patch=patch, base_sha=SHA, files_changed=1)


def final(status: str = "closed", *, patch: str = "diff --git a/x b/x") -> FinalReport:
    code = ExitCode.OK if status == "closed" else ExitCode.INFRA
    return FinalReport(digest=OutcomeDigest(exit_code=code, status=status), patch=patch, base_sha=SHA)


@pytest.fixture
def api(api_pool) -> LiveStore:
    return LiveStore(api_pool)


@pytest.fixture
def rec(reconciler_pool) -> ReconcilerStore:
    return ReconcilerStore(reconciler_pool)


@pytest.fixture
def att(attach_pool) -> AttachStore:
    return AttachStore(attach_pool)


@pytest.fixture
async def keda_pool(clean):
    pool = await create_pool(clean["keda"], min_size=1, max_size=2)
    yield pool
    await pool.close()


@pytest.fixture
async def admin(clean):
    conn = await asyncpg.connect(clean["admin"])
    yield conn
    await conn.close()


async def make_task(api: LiveStore, *, tenant: str = "acme", interactive: bool = True, key: str = "orders") -> str:
    run_id, _ = await api.create_run(tenant, new_ulid(), new_ulid(), {}, [spec(key, interactive=interactive)])
    run = await api.run(tenant, run_id)
    return run.tasks[0].id


async def make_attempt(rec: ReconcilerStore, task_id: str, attempt_no: int = 1, *, sandbox_id: str | None = "sb-1",
                       start_sha: str | None = None) -> AttemptRef:
    ref = AttemptRef(task_id, attempt_no)
    await rec.insert_attempt(ref, start_sha)
    if sandbox_id:
        assert await rec.bind(ref, sandbox_id)
    return ref


async def loaded(rec: ReconcilerStore, task_id: str):
    return next(t for t in await rec.load([task_id]) if t.task.task_id == task_id)


async def attempt_of(rec: ReconcilerStore, ref: AttemptRef):
    return (await loaded(rec, ref.task_id)).attempts[ref.attempt_no - 1]


async def add_turn(api: LiveStore, task_id: str, text: str, actor: str = "ana", interrupt: bool = False, key: str = "k",
                   tenant: str = "acme") -> Receipt:
    """A follow-up through the one command path, as POST /turns sends it."""
    cmd = Send(text=text, dispatch="interrupt" if interrupt else "queue")
    return await api.submit(tenant, task_id, Actor(actor), None, key, cmd, datetime.now(UTC))


async def poll(api: LiveStore, task_id: str, attempt_no: int, current: int | None, ready: bool,
               signed_in: bool | None = None) -> RunTurn | Interrupt | Close | Wait:
    """A runner link's steps: take the next epoch, say hello, and read the turn slot of the set it is pushed."""
    epoch = await api.open_link(task_id, attempt_no)
    await api.record_link(task_id, attempt_no, ready, signed_in)
    return (await api.link_directives(task_id, attempt_no, epoch, current, datetime.now(UTC))).turn or Wait()


async def run_turn(api: LiveStore, ref: AttemptRef, status: str = "succeeded") -> int:
    """What a runner does for one turn: take the directive, then report."""
    directive = await poll(api, ref.task_id, ref.attempt_no, None, True)
    assert isinstance(directive, RunTurn), directive
    await api.put_turn_report(ref.task_id, ref.attempt_no, directive.turn_no, report(directive.turn_no, status))
    return directive.turn_no


# --------------------------------------------------------------------------- ULIDs


def test_ulid_is_26_lowercase_crockford_chars():
    for _ in range(50):
        assert re.fullmatch(r"[0-9a-hjkmnp-tv-z]{26}", new_ulid())


async def test_ulids_sort_by_creation_time_and_do_not_collide():
    first = new_ulid()
    await asyncio.sleep(0.005)
    second = new_ulid()
    assert first < second
    assert len({new_ulid() for _ in range(2000)}) == 2000


# --------------------------------------------------------------------------- create_run


async def test_create_run_gives_each_task_turn_1_with_its_instruction(api):
    run_id, created = await api.create_run(
        "acme", "k1", "sha-1", {"intent": "x"}, [spec("a", instruction="do a"), spec("b", instruction="do b", interactive=False)]
    )
    assert created
    run = await api.run("acme", run_id)
    assert run.labels == {"intent": "x"}
    by_key = {t.key: t for t in run.tasks}
    assert by_key["a"].interactive and not by_key["b"].interactive
    for key, instruction in (("a", "do a"), ("b", "do b")):
        turns = by_key[key].turns
        assert [(u.turn_no, u.actor, u.instruction, u.state) for u in turns] == [(1, "app", instruction, "pending")]
        assert by_key[key].phase is TaskPhase.QUEUED


async def test_create_run_replays_the_same_key_and_body(api):
    first = await api.create_run("acme", "k1", "sha-1", {}, [spec()])
    again = await api.create_run("acme", "k1", "sha-1", {}, [spec()])
    assert first[1] is True and again == (first[0], False)
    assert len((await api.run("acme", first[0])).tasks) == 1


async def test_create_run_with_a_different_body_under_the_same_key_is_a_mismatch(api):
    await api.create_run("acme", "k1", "sha-1", {}, [spec()])
    with pytest.raises(IdempotencyMismatch):
        await api.create_run("acme", "k1", "sha-2", {}, [spec()])


async def test_idempotency_keys_are_per_tenant(api):
    a = await api.create_run("acme", "k1", "sha-1", {}, [spec()])
    g = await api.create_run("globex", "k1", "sha-1", {}, [spec()])
    assert a[0] != g[0] and a[1] and g[1]


async def test_concurrent_duplicate_creates_make_one_run(api):
    results = await asyncio.gather(*(api.create_run("acme", "dup", "sha", {}, [spec("a"), spec("b")]) for _ in range(8)))
    assert len({run_id for run_id, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    assert len((await api.run("acme", results[0][0])).tasks) == 2


async def test_existing_run_and_reads_are_tenant_scoped(api):
    run_id, _ = await api.create_run("acme", "k1", "sha-1", {}, [spec()])
    assert await api.existing_run("acme", "k1") == (run_id, "sha-1")
    assert await api.existing_run("globex", "k1") is None
    assert await api.run("globex", run_id) is None
    task_id = (await api.run("acme", run_id)).tasks[0].id
    assert await api.task("globex", task_id) is None


# --------------------------------------------------------------------------- follow-ups through submit


async def test_follow_up_turns_are_numbered_from_2_and_carry_instruction_and_actor(api):
    task_id = await make_task(api)
    assert (await add_turn(api, task_id, "second", "ana", key="k2")).turn_no == 2
    assert (await api.submit("acme", task_id, Actor("ana"), None, "r", Release(), datetime.now(UTC))).ok
    assert (await add_turn(api, task_id, "third", "bob", True, key="k3")).turn_no == 3
    turns = (await api.task("acme", task_id)).turns
    assert [(u.turn_no, u.actor, u.instruction) for u in turns] == [(1, "app", "build orders"), (2, "ana", "second"), (3, "bob", "third")]


async def test_replayed_turn_key_returns_the_same_turn_and_adds_nothing(api):
    task_id = await make_task(api)
    first = await add_turn(api, task_id, "second", key="k2")
    assert await add_turn(api, task_id, "second", key="k2") == first
    assert len((await api.task("acme", task_id)).turns) == 2


async def test_concurrent_follow_ups_get_distinct_consecutive_numbers(api):
    task_id = await make_task(api)
    receipts = await asyncio.gather(*(add_turn(api, task_id, f"t{i}", key=f"k{i}") for i in range(6)))
    assert sorted(r.turn_no for r in receipts) == [2, 3, 4, 5, 6, 7]


async def test_follow_up_on_another_tenants_task_is_unknown(api):
    task_id = await make_task(api)
    with pytest.raises(UnknownTask):
        await add_turn(api, task_id, "hi", "eve", tenant="globex")


async def test_batch_tasks_take_no_follow_up(api):
    task_id = await make_task(api, interactive=False)
    assert (await add_turn(api, task_id, "more")).error == "batch"


async def test_follow_up_refused_after_cancel(api):
    task_id = await make_task(api)
    assert await api.request_cancel("acme", task_id=task_id) == 1
    assert (await add_turn(api, task_id, "more")).error == "refused"


async def test_follow_up_refused_after_close_requested(api):
    task_id = await make_task(api)
    assert await api.request_close("acme", task_id)
    assert (await add_turn(api, task_id, "more")).error == "refused"


async def test_follow_up_refused_once_the_attempt_has_a_close_reason(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert await rec.request_close(ref, CloseReason.DEADLINE)
    assert (await add_turn(api, task_id, "more")).error == "refused"


async def test_follow_up_refused_on_a_terminal_task(api, rec):
    task_id = await make_task(api)
    await rec.set_task_phase(task_id, TaskPhase.SUCCEEDED, "")
    assert (await add_turn(api, task_id, "more")).error == "refused"


# --------------------------------------------------------------------------- close vs follow-up


async def test_idle_close_is_refused_until_every_turn_has_a_done_report(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert await rec.request_close(ref, CloseReason.IDLE) is False  # turn 1 not even handed out
    d = await poll(api, task_id, 1, None, True)
    assert isinstance(d, RunTurn)
    assert await rec.request_close(ref, CloseReason.IDLE) is False  # handed out, no report
    await api.put_turn_report(task_id, 1, 1, report(1, "infra"))
    assert await rec.request_close(ref, CloseReason.IDLE) is False  # an infra report is not done
    assert (await attempt_of(rec, ref)).close_reason is None


async def test_idle_close_succeeds_once_the_turn_report_is_done_and_not_before_a_new_turn(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    await run_turn(api, ref, "agent_failed")  # any non-infra status is done
    await add_turn(api, task_id, "again", key="k2")
    assert await rec.request_close(ref, CloseReason.IDLE) is False
    await run_turn(api, ref)
    assert await rec.request_close(ref, CloseReason.IDLE) is True
    assert (await attempt_of(rec, ref)).close_reason is CloseReason.IDLE


async def test_non_idle_close_does_not_wait_for_reports(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert await rec.request_close(ref, CloseReason.USER) is True


async def test_close_reason_is_set_once(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert await rec.request_close(ref, CloseReason.USER) is True
    assert await rec.request_close(ref, CloseReason.DEADLINE) is False
    assert (await attempt_of(rec, ref)).close_reason is CloseReason.USER


async def test_a_follow_up_racing_an_idle_close_is_accepted_xor_the_close_wins(api, rec):
    outcomes = set()
    for i in range(15):
        task_id = await make_task(api, key=f"t{i}")
        ref = await make_attempt(rec, task_id, sandbox_id=f"sb-{i}")
        await run_turn(api, ref)
        turn, close = await asyncio.gather(
            add_turn(api, task_id, "more", key="k2"),
            rec.request_close(ref, CloseReason.IDLE),
            return_exceptions=True,
        )
        close_reason = (await attempt_of(rec, ref)).close_reason
        turns = (await api.task("acme", task_id)).turns
        if turn.ok:
            assert turn.turn_no == 2
            assert close is False and close_reason is None and len(turns) == 2
            outcomes.add("turn")
        else:
            assert turn.error == "refused" and close is True and close_reason is CloseReason.IDLE and len(turns) == 1
            outcomes.add("close")
    assert outcomes <= {"turn", "close"}


# --------------------------------------------------------------------------- reconciler writes


async def test_bind_is_set_once(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id, sandbox_id=None)
    assert await rec.bound_sandbox(ref) is None
    assert await rec.bind(ref, "sb-1") is True
    assert await rec.bind(ref, "sb-2") is False
    assert await rec.bind(ref, "sb-1") is False
    assert await rec.bound_sandbox(ref) == "sb-1"
    row = await attempt_of(rec, ref)
    assert row.sandbox_id == "sb-1" and row.bound_at is not None


async def test_two_attempts_cannot_share_a_sandbox_id(api, rec):
    first = await make_task(api, key="a")
    second = await make_task(api, key="b")
    await make_attempt(rec, first, sandbox_id="sb-1")
    ref = await make_attempt(rec, second, sandbox_id=None)
    with pytest.raises(asyncpg.UniqueViolationError):
        await rec.bind(ref, "sb-1")


async def test_a_task_has_at_most_one_attempt_without_an_outcome(api, rec, admin):
    task_id = await make_task(api)
    first = await make_attempt(rec, task_id)
    await rec.insert_attempt(AttemptRef(task_id, 2), None)
    assert [a.ref.attempt_no for a in (await loaded(rec, task_id)).attempts] == [1]
    with pytest.raises(asyncpg.UniqueViolationError):
        await admin.execute("INSERT INTO attempt (task_id, attempt_no) VALUES ($1, 2)", task_id)
    await rec.finalize(first, Outcome(kind=OutcomeKind.INFRA_FAILED, reason="boom"))
    await rec.insert_attempt(AttemptRef(task_id, 2), "b" * 40)
    attempts = (await loaded(rec, task_id)).attempts
    assert [(a.ref.attempt_no, a.start_sha) for a in attempts] == [(1, None), (2, "b" * 40)]


async def test_insert_attempt_replay_changes_nothing(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id, start_sha=None)
    await rec.insert_attempt(ref, "c" * 40)
    assert (await attempt_of(rec, ref)).start_sha is None


async def test_runner_started_is_set_once(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await rec.set_runner_started(ref)
    first = (await attempt_of(rec, ref)).runner_started_at
    assert first is not None
    await asyncio.sleep(0.01)
    await rec.set_runner_started(ref)
    assert (await attempt_of(rec, ref)).runner_started_at == first


async def test_runner_exit_code_is_set_once(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await rec.set_runner_exit(ref, 4)
    await rec.set_runner_exit(ref, 0)
    assert (await attempt_of(rec, ref)).runner_exit_code == 4


async def test_terminate_reason_is_set_once(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await rec.set_terminate_reason(ref, TerminateReason.CANCELLED)
    await rec.set_terminate_reason(ref, TerminateReason.ORPHAN)
    assert (await attempt_of(rec, ref)).terminate_reason is TerminateReason.CANCELLED


async def test_outcome_is_set_once(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST, reason="later"))
    row = await attempt_of(rec, ref)
    assert row.outcome == Outcome(kind=OutcomeKind.CLOSED)


async def test_published_shas_are_set_once(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    await rec.set_turn_published(task_id, 1, "1" * 40)
    await rec.set_turn_published(task_id, 1, "2" * 40)
    await rec.set_final_published(ref, "3" * 40)
    await rec.set_final_published(ref, "4" * 40)
    loaded_task = await loaded(rec, task_id)
    assert loaded_task.turns[0].published_sha == "1" * 40
    assert loaded_task.attempts[0].final_published_sha == "3" * 40


async def test_record_phase_is_visible_to_the_reconciler(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    assert (await attempt_of(rec, ref)).phase is None
    await rec.record_phase(ref, SandboxPhase.RUNNING)
    assert (await attempt_of(rec, ref)).phase is SandboxPhase.RUNNING


async def test_set_task_phase_reports_change_and_stops_at_terminal(api, rec):
    task_id = await make_task(api)
    assert await rec.set_task_phase(task_id, TaskPhase.WORKING, "") is True
    assert await rec.set_task_phase(task_id, TaskPhase.WORKING, "") is False
    assert await rec.set_task_phase(task_id, TaskPhase.WORKING, "why") is True
    assert await rec.set_task_phase(task_id, TaskPhase.FAILED, "boom") is True
    assert await rec.set_task_phase(task_id, TaskPhase.WORKING, "") is False
    record = await api.task("acme", task_id)
    assert (record.phase, record.phase_reason, record.terminal_at is not None) == (TaskPhase.FAILED, "boom", True)


async def test_load_returns_open_tasks_and_terminal_ones_only_on_request(api, rec):
    open_task = await make_task(api, key="a")
    done_task = await make_task(api, key="b")
    await rec.set_task_phase(done_task, TaskPhase.SUCCEEDED, "")
    assert {t.task.task_id for t in await rec.load()} == {open_task}
    assert {t.task.task_id for t in await rec.load([done_task])} == {open_task, done_task}
    t = await loaded(rec, open_task)
    assert t.tenant_quota == 2 and t.task.tenant == "acme" and t.turns[0].instruction == "build a"


async def test_load_carries_the_latest_attempts_final_report(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert (await loaded(rec, task_id)).final_report is None
    await api.put_final_report(task_id, 1, final())
    assert (await loaded(rec, task_id)).final_report.digest.status == "closed"
    assert ref.attempt_no == 1


# --------------------------------------------------------------------------- cancel / close requests


async def test_cancel_is_set_once_and_scoped_to_the_tenant(api):
    run_id, _ = await api.create_run("acme", "k", "s", {}, [spec("a"), spec("b")])
    assert await api.request_cancel("globex", run_id=run_id) == 0
    assert await api.request_cancel("acme", run_id=run_id) == 2
    assert await api.request_cancel("acme", run_id=run_id) == 0
    assert all(t.cancel_requested_at for t in (await api.run("acme", run_id)).tasks)


async def test_cancel_skips_terminal_tasks(api, rec):
    run_id, _ = await api.create_run("acme", "k", "s", {}, [spec("a"), spec("b")])
    tasks = (await api.run("acme", run_id)).tasks
    await rec.set_task_phase(tasks[0].id, TaskPhase.SUCCEEDED, "")
    assert await api.request_cancel("acme", run_id=run_id) == 1


async def test_close_request_is_set_once_and_refused_on_terminal(api, rec):
    first = await make_task(api, key="a")
    assert await api.request_close("acme", first) is True
    assert await api.request_close("acme", first) is False
    assert await api.request_close("globex", first) is False
    second = await make_task(api, key="b")
    await rec.set_task_phase(second, TaskPhase.SUCCEEDED, "")
    assert await api.request_close("acme", second) is False


# --------------------------------------------------------------------------- ingest: the link's directives


async def test_link_records_heartbeat_and_ready_once(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    row = await attempt_of(rec, ref)
    assert row.runner_seen_at is None and row.runner_ready_at is None
    await poll(api, ref.task_id, 1, None, False)
    row = await attempt_of(rec, ref)
    assert row.runner_seen_at is not None and row.runner_ready_at is None
    await poll(api, ref.task_id, 1, None, True)
    ready = (await attempt_of(rec, ref)).runner_ready_at
    assert ready is not None
    await asyncio.sleep(0.01)
    await poll(api, ref.task_id, 1, 1, True)
    row = await attempt_of(rec, ref)
    assert row.runner_ready_at == ready and row.runner_seen_at > ready


async def test_link_for_an_unknown_attempt_raises(api):
    task_id = await make_task(api)
    with pytest.raises(UnknownTask):
        await poll(api, task_id, 1, None, False)


async def test_link_hands_out_turn_1_once(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    first = await poll(api, task_id, 1, None, True)
    assert isinstance(first, RunTurn) and (first.turn_no, first.instruction, first.history) == (1, "build orders", ())
    assert [(r.turn_no, r.attempt_no) for r in (await loaded(rec, task_id)).turn_runs] == [(1, 1)]
    assert (await api.task("acme", task_id)).turns[0].state == "running"
    again = await poll(api, task_id, 1, 1, True)
    assert isinstance(again, Wait)
    assert len((await loaded(rec, task_id)).turn_runs) == 1
    assert ref.attempt_no == 1


async def test_link_re_hands_a_turn_the_runner_lost_without_a_second_row(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    await poll(api, task_id, 1, None, True)
    again = await poll(api, task_id, 1, None, True)
    assert isinstance(again, RunTurn) and again.turn_no == 1
    assert len((await loaded(rec, task_id)).turn_runs) == 1


async def test_link_waits_when_there_is_nothing_to_run(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await run_turn(api, ref)
    assert isinstance(await poll(api, ref.task_id, 1, None, True), Wait)


async def test_link_hands_out_a_follow_up_after_the_previous_turn_is_reported(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await run_turn(api, ref)
    await add_turn(api, ref.task_id, "next please", key="k2")
    d = await poll(api, ref.task_id, 1, None, True)
    assert isinstance(d, RunTurn) and (d.turn_no, d.instruction) == (2, "next please")


async def test_link_does_not_start_turn_2_while_turn_1_runs(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await poll(api, ref.task_id, 1, None, True)
    await add_turn(api, ref.task_id, "queued", key="k2")
    assert isinstance(await poll(api, ref.task_id, 1, 1, True), Wait)


async def test_link_interrupts_the_running_turn_for_a_later_interrupt_turn(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await poll(api, ref.task_id, 1, None, True)
    await add_turn(api, ref.task_id, "stop that", interrupt=True, key="k2")
    d = await poll(api, ref.task_id, 1, 1, True)
    assert isinstance(d, Interrupt) and d.turn_no == 1


async def test_link_answers_close_once_the_attempt_has_a_close_reason(api, rec):
    ref = await make_attempt(rec, await make_task(api))
    await run_turn(api, ref)
    assert isinstance(await poll(api, ref.task_id, 1, None, True), Wait)
    await rec.request_close(ref, CloseReason.USER)
    d = await poll(api, ref.task_id, 1, None, True)
    assert isinstance(d, Close) and d.reason == "user"


async def test_a_retry_attempt_re_runs_an_infra_turn_with_history_of_finished_turns(api, rec):
    task_id = await make_task(api)
    first = await make_attempt(rec, task_id)
    await run_turn(api, first)
    await add_turn(api, task_id, "second", key="k2")
    await run_turn(api, first, "infra")
    await rec.finalize(first, Outcome(kind=OutcomeKind.INFRA_FAILED, reason="gateway"))
    second = await make_attempt(rec, task_id, 2, sandbox_id="sb-2", start_sha=SHA)
    d = await poll(api, task_id, 2, None, True)
    assert isinstance(d, RunTurn) and d.turn_no == 2
    assert [(h.turn_no, h.instruction, h.summary) for h in d.history] == [(1, "build orders", "did it")]
    assert second.attempt_no == 2


# --------------------------------------------------------------------------- ingest: liveness, input


async def test_check_live_accepts_only_the_latest_attempt_without_an_outcome(api, rec):
    task_id = await make_task(api)
    first = await make_attempt(rec, task_id)
    await api.check_live(task_id, 1)
    await rec.finalize(first, Outcome(kind=OutcomeKind.LOST))
    with pytest.raises(AttemptGone):
        await api.check_live(task_id, 1)
    await make_attempt(rec, task_id, 2, sandbox_id="sb-2")
    await api.check_live(task_id, 2)
    with pytest.raises(AttemptGone):
        await api.check_live(task_id, 1)
    with pytest.raises(UnknownTask):
        await api.check_live(task_id, 3)
    with pytest.raises(UnknownTask):
        await api.check_live(new_ulid(), 1)


async def test_runner_input_carries_the_spec_and_the_attempts_start_sha(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id, start_sha=SHA)
    runner_input = await api.runner_input(task_id, 1)
    assert (runner_input.task_id, runner_input.attempt_no, runner_input.start_sha) == (task_id, 1, SHA)
    assert runner_input.repo.name == "demo" and runner_input.agent.kind == "stub"
    with pytest.raises(UnknownTask):
        await api.runner_input(task_id, 2)


# --------------------------------------------------------------------------- ingest: reports


async def test_turn_report_put_is_idempotent_and_upserts_until_published(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    await poll(api, task_id, 1, None, True)
    await api.put_turn_report(task_id, 1, 1, report(summary="v1"))
    await api.put_turn_report(task_id, 1, 1, report(summary="v1"))
    await api.put_turn_report(task_id, 1, 1, report(summary="v2"))
    runs = (await loaded(rec, task_id)).turn_runs
    assert len(runs) == 1 and runs[0].report.summary == "v2" and runs[0].received_at is not None
    assert ref.attempt_no == 1


async def test_turn_report_is_frozen_once_the_turn_is_published(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    await poll(api, task_id, 1, None, True)
    await api.put_turn_report(task_id, 1, 1, report(summary="v1"))
    await rec.set_turn_published(task_id, 1, SHA)
    await api.put_turn_report(task_id, 1, 1, report(summary="v1"))  # same body still fine
    with pytest.raises(ReportFrozen):
        await api.put_turn_report(task_id, 1, 1, report(summary="v2"))
    assert (await loaded(rec, task_id)).turn_runs[0].report.summary == "v1"


async def test_turn_report_for_a_turn_never_handed_out_is_unknown(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    with pytest.raises(UnknownTask):
        await api.put_turn_report(task_id, 1, 1, report())


async def test_turn_view_state_follows_the_report(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    assert (await api.task("acme", task_id)).turns[0].state == "pending"
    await poll(api, task_id, 1, None, True)
    assert (await api.task("acme", task_id)).turns[0].state == "running"
    await api.put_turn_report(task_id, 1, 1, report(status="agent_failed", summary="nope"))
    turn = (await api.task("acme", task_id)).turns[0]
    assert (turn.state, turn.summary) == ("agent_failed", "nope")


async def test_final_report_is_idempotent_and_frozen_after_the_outcome(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    await api.put_final_report(task_id, 1, final(patch="p1"))
    await api.put_final_report(task_id, 1, final(patch="p1"))
    await api.put_final_report(task_id, 1, final(patch="p2"))  # allowed until the outcome is set
    assert (await loaded(rec, task_id)).final_report.patch == "p2"
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    await api.put_final_report(task_id, 1, final(patch="p2"))
    with pytest.raises(ReportFrozen):
        await api.put_final_report(task_id, 1, final(patch="p3"))
    assert (await loaded(rec, task_id)).final_report.patch == "p2"


async def test_patch_is_the_newest_checkpoint_and_tenant_scoped(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    assert await api.patch("acme", task_id) is None
    await poll(api, task_id, 1, None, True)
    await api.put_turn_report(task_id, 1, 1, report(patch="turn-patch"))
    assert await api.patch("acme", task_id) == "turn-patch"
    assert await api.patch("globex", task_id) is None
    await api.put_final_report(task_id, 1, final(patch="final-patch"))
    assert await api.patch("acme", task_id) == "final-patch"


async def test_head_sha_follows_published_checkpoints(api, rec):
    task_id = await make_task(api)
    ref = await make_attempt(rec, task_id)
    assert (await api.task("acme", task_id)).head_sha is None
    await rec.set_turn_published(task_id, 1, "1" * 40)
    assert (await api.task("acme", task_id)).head_sha == "1" * 40
    await rec.set_final_published(ref, "2" * 40)
    assert (await api.task("acme", task_id)).head_sha == "2" * 40


# --------------------------------------------------------------------------- ingest: events


def ev(seq: int, type_: str = "agent.message", turn_no: int | None = 1, **data) -> EventRow:
    return EventRow(seq, datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=seq), type_, turn_no, data or {"n": seq})


async def test_events_are_idempotent_by_seq_and_carry_turn_no(api, rec):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    run_id = (await api.task("acme", task_id)).run_id
    assert await api.append_events(task_id, 1, [ev(0, "runner.started", None), ev(1, "turn.started"), ev(2)]) == 3
    assert await api.append_events(task_id, 1, [ev(1, "turn.started"), ev(2)]) == 0
    assert await api.append_events(task_id, 1, [ev(2), ev(3)]) == 1
    events = await api.events_after(run_id, 0)
    assert [(e.seq, e.type, e.turn_no, e.attempt_no) for e in events] == [
        (0, "runner.started", None, 1), (1, "turn.started", 1, 1), (2, "agent.message", 1, 1), (3, "agent.message", 1, 1)]
    assert [e.id for e in events] == sorted(e.id for e in events)
    assert events[2].data == {"n": 2} and events[2].ts == datetime(2026, 1, 1, 0, 0, 2, tzinfo=UTC)


async def test_seq_is_scoped_to_the_attempt(api, rec):
    task_id = await make_task(api)
    first = await make_attempt(rec, task_id)
    await api.append_events(task_id, 1, [ev(0)])
    await rec.finalize(first, Outcome(kind=OutcomeKind.LOST))
    await make_attempt(rec, task_id, 2, sandbox_id="sb-2")
    assert await api.append_events(task_id, 2, [ev(0)]) == 1


async def test_events_after_resumes_from_a_cursor_and_filters_by_task(api, rec):
    run_id, _ = await api.create_run("acme", "k", "s", {}, [spec("a"), spec("b")])
    a, b = (await api.run("acme", run_id)).tasks
    await make_attempt(rec, a.id, sandbox_id="sb-a")
    await make_attempt(rec, b.id, sandbox_id="sb-b")
    await api.append_events(a.id, 1, [ev(0), ev(1)])
    await api.append_events(b.id, 1, [ev(0)])
    everything = await api.events_after(run_id, 0)
    assert len(everything) == 3
    assert [e.id for e in await api.events_after(run_id, everything[0].id)] == [e.id for e in everything[1:]]
    assert {e.task_id for e in await api.events_after(run_id, 0, b.id)} == {b.id}
    assert len(await api.events_after(run_id, 0, limit=2)) == 2


async def test_events_for_an_unknown_task_raise(api):
    with pytest.raises(UnknownTask):
        await api.append_events(new_ulid(), 1, [ev(0)])


# --------------------------------------------------------------------------- column ownership

SEED_TICKET = "INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, expires_at) VALUES ('{h}', 'TASK', 'acme', 'a', 'view', now())"

DENIED = [
    ("api", "UPDATE task SET phase = 'failed' WHERE id = 'TASK'"),
    ("api", "UPDATE task SET phase_reason = 'x' WHERE id = 'TASK'"),
    ("api", "UPDATE task SET terminal_at = now() WHERE id = 'TASK'"),
    ("api", "UPDATE task SET spec = '{}' WHERE id = 'TASK'"),
    ("api", "UPDATE attempt SET outcome = '{\"kind\": \"closed\"}' WHERE task_id = 'TASK'"),
    ("api", "UPDATE attempt SET close_reason = 'user' WHERE task_id = 'TASK'"),
    ("api", "UPDATE attempt SET sandbox_id = 'evil' WHERE task_id = 'TASK'"),
    ("api", "UPDATE attempt SET runner_exit_code = 0 WHERE task_id = 'TASK'"),
    ("api", "UPDATE attempt SET final_published_sha = 'x' WHERE task_id = 'TASK'"),
    ("api", "INSERT INTO attempt (task_id, attempt_no) VALUES ('TASK', 9)"),
    ("api", "UPDATE turn SET published_sha = 'x' WHERE task_id = 'TASK'"),
    ("api", "UPDATE turn SET instruction = 'x' WHERE task_id = 'TASK'"),
    ("api", "DELETE FROM turn WHERE task_id = 'TASK'"),
    ("api", "UPDATE tenant SET max_concurrent = 99"),
    ("api", "UPDATE attach_ticket SET used_at = now()"),
    ("api", "INSERT INTO terminal (task_id, attempt_no, pty_session_id) VALUES ('TASK', 1, 'p')"),
    ("api", "INSERT INTO terminal_lease (task_id, conn_id, actor, lease_until) VALUES ('TASK', 'c', 'a', now())"),
    ("api", "INSERT INTO terminal_audit (task_id, attempt_no, actor, mode, action) VALUES ('TASK', 1, 'a', 'view', 'attached')"),
    ("reconciler", "INSERT INTO turn (task_id, turn_no, instruction, actor, idempotency_key) VALUES ('TASK', 9, 'x', 'a', 'k9')"),
    ("reconciler", "UPDATE turn SET instruction = 'x' WHERE task_id = 'TASK'"),
    ("reconciler", "UPDATE task SET cancel_requested_at = now() WHERE id = 'TASK'"),
    ("reconciler", "UPDATE task SET close_requested_at = now() WHERE id = 'TASK'"),
    ("reconciler", "UPDATE task SET spec = '{}' WHERE id = 'TASK'"),
    ("reconciler", "INSERT INTO run (id, tenant_id, idempotency_key, request_sha256) VALUES ('r', 'acme', 'k', 's')"),
    ("reconciler", "INSERT INTO turn_run (task_id, turn_no, attempt_no) VALUES ('TASK', 1, 1)"),
    ("reconciler", "UPDATE turn_run SET report = '{}' WHERE task_id = 'TASK'"),
    ("reconciler", "INSERT INTO attempt_report (task_id, attempt_no, report) VALUES ('TASK', 1, '{}')"),
    ("reconciler", "INSERT INTO event (task_id, attempt_no, seq, ts, type, data) VALUES ('TASK', 1, 1, now(), 'x', '{}')"),
    ("reconciler", "INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, expires_at) VALUES ('h', 'TASK', 'acme', 'a', 'view', now())"),
    ("reconciler", "INSERT INTO terminal_lease (task_id, conn_id, actor, lease_until) VALUES ('TASK', 'c', 'a', now())"),
    ("reconciler", "UPDATE tenant SET max_concurrent = 99"),
    ("attach", "UPDATE attempt SET outcome = '{\"kind\": \"closed\"}' WHERE task_id = 'TASK'"),
    ("attach", "UPDATE attempt SET runner_seen_at = now() WHERE task_id = 'TASK'"),
    ("attach", "INSERT INTO attempt (task_id, attempt_no) VALUES ('TASK', 9)"),
    ("attach", "INSERT INTO turn (task_id, turn_no, instruction, actor, idempotency_key) VALUES ('TASK', 9, 'x', 'a', 'k9')"),
    ("attach", "UPDATE turn SET published_sha = 'x' WHERE task_id = 'TASK'"),
    ("attach", "UPDATE task SET phase = 'failed' WHERE id = 'TASK'"),
    ("attach", "UPDATE task SET cancel_requested_at = now() WHERE id = 'TASK'"),
    ("attach", "INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, expires_at) VALUES ('h', 'TASK', 'acme', 'a', 'view', now())"),
    ("attach", "UPDATE attach_ticket SET expires_at = now() + interval '1 day'"),
    ("attach", "UPDATE attach_ticket SET mode = 'control'"),
    ("attach", "INSERT INTO event (task_id, attempt_no, seq, ts, type, data) VALUES ('TASK', 1, 1, now(), 'x', '{}')"),
    ("attach", "UPDATE tenant SET terminal_control = true"),
    ("keda", "SELECT * FROM task"),
    ("keda", "SELECT * FROM attempt"),
    ("keda", "UPDATE attempt SET outcome = '{}'"),
    ("api", "SELECT sealed FROM seat_credential"),
    ("api", "SELECT wrapped_dek FROM seat_credential"),
    ("api", "SELECT * FROM seat_credential"),
    ("api", "INSERT INTO seat_credential (tenant_id, owner, agent, state) VALUES ('acme', 'u', 'kiro', 'revoked')"),
    ("api", "SELECT * FROM seat_lease"),
    ("api", "SELECT * FROM deposit_ticket"),
    ("api", "UPDATE deposit_ticket SET used_at = now()"),
    ("api", "UPDATE credential_audit SET action = 'denied'"),
    ("api", "DELETE FROM credential_audit"),
    ("api", "UPDATE seat_consent SET disclosure_version = 'x'"),
    ("reconciler", "SELECT * FROM seat_credential"),
    ("reconciler", "SELECT * FROM tenant_subscription"),
    ("reconciler", "UPDATE task SET resume_requested_at = now() WHERE id = 'TASK'"),
    ("reconciler", "UPDATE attempt SET signed_in = true WHERE task_id = 'TASK'"),
    ("attach", "SELECT * FROM seat_credential"),
    ("attach", "SELECT * FROM deposit_ticket"),
    ("keda", "SELECT * FROM seat_credential"),
    ("broker", "SELECT spec FROM task"),
    ("broker", "SELECT * FROM turn"),
    ("broker", "SELECT * FROM event"),
    ("broker", "UPDATE task SET cancel_requested_at = now() WHERE id = 'TASK'"),
    ("broker", "UPDATE attempt SET outcome = '{}'"),
    ("broker", "UPDATE credential_audit SET action = 'denied'"),
    ("broker", "DELETE FROM credential_audit"),
    ("broker", "INSERT INTO deposit_ticket (ticket_sha256, tenant_id, owner, agent, expires_at) VALUES ('h', 'acme', 'u', 'kiro', now())"),
    ("broker", "UPDATE deposit_ticket SET expires_at = now() + interval '1 day'"),
    ("broker", "INSERT INTO seat_consent (tenant_id, owner, agent, disclosure_version) VALUES ('acme', 'u', 'kiro', 'v')"),
    ("broker", "UPDATE tenant_subscription SET enabled = true"),
]

ALLOWED = [
    ("api", "INSERT INTO run (id, tenant_id, idempotency_key, request_sha256) VALUES ('r2', 'acme', 'k2', 's')"),
    ("api", "UPDATE task SET cancel_requested_at = now() WHERE id = 'TASK'"),
    ("api", "UPDATE task SET close_requested_at = now() WHERE id = 'TASK'"),
    ("api", "INSERT INTO turn (task_id, turn_no, instruction, actor, idempotency_key) VALUES ('TASK', 9, 'x', 'a', 'k9')"),
    ("api", "UPDATE attempt SET runner_seen_at = now(), runner_ready_at = now() WHERE task_id = 'TASK'"),
    ("api", "INSERT INTO turn_run (task_id, turn_no, attempt_no) VALUES ('TASK', 1, 1)"),
    ("api", "INSERT INTO attempt_report (task_id, attempt_no, report) VALUES ('TASK', 1, '{}')"),
    ("api", "INSERT INTO event (task_id, attempt_no, seq, ts, type, data) VALUES ('TASK', 1, 1, now(), 'x', '{}')"),
    ("api", "INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, expires_at) VALUES ('h', 'TASK', 'acme', 'a', 'view', now())"),
    ("api", "SELECT * FROM terminal_audit"),
    ("reconciler", "UPDATE task SET phase = 'working', phase_reason = 'x', terminal_at = now() WHERE id = 'TASK'"),
    ("reconciler", "UPDATE turn SET published_sha = 'x' WHERE task_id = 'TASK'"),
    ("reconciler", "UPDATE attempt SET outcome = '{\"kind\": \"closed\"}', finished_at = now(), close_reason = 'user' WHERE task_id = 'TASK'"),
    ("reconciler", "INSERT INTO attempt (task_id, attempt_no) VALUES ('TASK', 1) ON CONFLICT DO NOTHING"),
    ("reconciler", "SELECT * FROM terminal_lease"),
    ("attach", "UPDATE attach_ticket SET used_at = now()"),
    ("attach", "INSERT INTO terminal (task_id, attempt_no, pty_session_id) VALUES ('TASK', 1, 'p')"),
    ("attach", "INSERT INTO terminal_lease (task_id, conn_id, actor, lease_until) VALUES ('TASK', 'c', 'a', now())"),
    ("attach", "INSERT INTO terminal_audit (task_id, attempt_no, actor, mode, action) VALUES ('TASK', 1, 'a', 'view', 'attached')"),
    ("attach", "SELECT * FROM attempt"),
    ("keda", "SELECT n FROM keda_active_attempts"),
    ("api", "SELECT tenant_id, owner, agent, state, generation, hint, connected_at, last_used_at FROM seat_credential"),
    ("api", "UPDATE task SET resume_requested_at = now() WHERE id = 'TASK'"),
    ("api", "UPDATE attempt SET signed_in = true, signed_in_changed_at = now() WHERE task_id = 'TASK'"),
    ("api", "INSERT INTO tenant_subscription (tenant_id, agent, enabled) VALUES ('acme', 'kiro', true)"),
    ("api", "INSERT INTO seat_consent (tenant_id, owner, agent, disclosure_version) VALUES ('acme', 'u', 'kiro', 'v')"),
    ("api", "INSERT INTO deposit_ticket (ticket_sha256, tenant_id, owner, agent, expires_at) VALUES ('h', 'acme', 'u', 'kiro', now())"),
    ("api", "SELECT * FROM credential_audit"),
    ("broker", "INSERT INTO seat_credential (tenant_id, owner, agent, state, kek_id, wrapped_dek, nonce, sealed) VALUES ('acme', 'u', 'kiro', 'connected', 'k', 'd', 'n', 's')"),
    ("broker", "SELECT sealed, wrapped_dek, generation FROM seat_credential"),
    ("broker", "SELECT task_id, attempt_no, sandbox_id, outcome FROM attempt"),
    ("broker", "SELECT id, tenant_id, owner, agent, auth, cancel_requested_at, terminal_at FROM task"),
    ("broker", "INSERT INTO seat_lease (tenant_id, owner, agent, task_id, attempt_no) VALUES ('acme', 'u', 'kiro', 'TASK', 1)"),
    ("broker", "INSERT INTO credential_audit (tenant_id, owner, agent, action) VALUES ('acme', 'u', 'kiro', 'checked_out')"),
    ("broker", "UPDATE deposit_ticket SET used_at = now()"),
    ("broker", "SELECT * FROM tenant_subscription"),
]


@pytest.fixture
async def broker_pool(clean):
    pool = await create_pool(clean["broker"], min_size=1, max_size=2)
    yield pool
    await pool.close()


@pytest.fixture
async def role_pools(api_pool, reconciler_pool, attach_pool, keda_pool, broker_pool):
    return {"api": api_pool, "reconciler": reconciler_pool, "attach": attach_pool, "keda": keda_pool, "broker": broker_pool}


@pytest.fixture
async def seeded(api, rec) -> str:
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    return task_id


@pytest.mark.parametrize(("role", "sql"), DENIED, ids=[f"{r}:{s[:60]}" for r, s in DENIED])
async def test_a_role_cannot_write_another_roles_columns(role_pools, seeded, role, sql):
    with pytest.raises(asyncpg.InsufficientPrivilegeError):
        await role_pools[role].execute(sql.replace("TASK", seeded))


@pytest.mark.parametrize(("role", "sql"), ALLOWED, ids=[f"{r}:{s[:60]}" for r, s in ALLOWED])
async def test_a_role_can_write_its_own_columns(role_pools, seeded, role, sql):
    await role_pools[role].execute(sql.replace("TASK", seeded))


# --------------------------------------------------------------------------- KEDA view


async def test_keda_counts_attempts_without_an_outcome(api, rec, keda_pool):
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 0
    a = await make_attempt(rec, await make_task(api, key="a"), sandbox_id=None)  # unbound still counts
    b = await make_attempt(rec, await make_task(api, key="b"), sandbox_id="sb-b")
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 2
    await rec.finalize(a, Outcome(kind=OutcomeKind.QUEUE_TIMEOUT))
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 1
    await rec.finalize(b, Outcome(kind=OutcomeKind.CLOSED))
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 0


# --------------------------------------------------------------------------- attach: tickets


async def test_ticket_is_stored_hashed_and_redeems_once(api, att, admin):
    task_id = await make_task(api)
    ticket = await api.create_ticket(task_id, "acme", "ana", "control", True)
    rows = await admin.fetch("SELECT * FROM attach_ticket")
    assert [r["ticket_sha256"] for r in rows] == [ticket_sha256(ticket)]
    assert all(ticket not in str(v) for v in dict(rows[0]).values())
    redeemed = await att.redeem(ticket)
    assert (redeemed.task_id, redeemed.tenant_id, redeemed.actor, redeemed.mode, redeemed.takeover) == (task_id, "acme", "ana", "control", True)
    assert await att.redeem(ticket) is None
    assert await att.redeem("not-a-ticket") is None


async def test_expired_ticket_does_not_redeem(api, att, admin):
    task_id = await make_task(api)
    ticket = await api.create_ticket(task_id, "acme", "ana", "view", False)
    await admin.execute("UPDATE attach_ticket SET expires_at = now() - interval '1 second'")
    assert await att.redeem(ticket) is None


async def test_ticket_lives_about_a_minute(api, admin):
    task_id = await make_task(api)
    await api.create_ticket(task_id, "acme", "ana", "view", False)
    left = await admin.fetchval("SELECT extract(epoch FROM expires_at - now()) FROM attach_ticket")
    assert 50 < left <= 60


async def test_concurrent_redemptions_of_one_ticket_have_one_winner(api, att):
    task_id = await make_task(api)
    ticket = await api.create_ticket(task_id, "acme", "ana", "view", False)
    results = await asyncio.gather(*(att.redeem(ticket) for _ in range(6)))
    assert sum(r is not None for r in results) == 1


# --------------------------------------------------------------------------- attach: lease


async def test_lease_is_exclusive_until_takeover(api, att):
    task_id = await make_task(api)
    assert await att.take_lease(task_id, "c1", "ana", False) == (True, None)
    assert await att.take_lease(task_id, "c1", "ana", False) == (True, None)  # the holder re-takes
    assert await att.take_lease(task_id, "c2", "bob", False) == (False, "ana")
    assert (await api.task("acme", task_id)).controller == "ana"
    assert await att.take_lease(task_id, "c2", "bob", True) == (True, "ana")
    assert (await api.task("acme", task_id)).controller == "bob"
    assert await att.renew_lease(task_id, "c1") is False  # the evicted connection learns it lost
    assert await att.renew_lease(task_id, "c2") is True


async def test_expired_lease_can_be_taken_without_takeover(api, att, admin):
    task_id = await make_task(api)
    await att.take_lease(task_id, "c1", "ana", False)
    await admin.execute("UPDATE terminal_lease SET lease_until = now() - interval '1 second'")
    assert (await api.task("acme", task_id)).controller is None
    assert await att.take_lease(task_id, "c2", "bob", False) == (True, None)
    assert (await api.task("acme", task_id)).controller == "bob"


async def test_release_frees_the_lease_only_for_its_holder(api, att):
    task_id = await make_task(api)
    await att.take_lease(task_id, "c1", "ana", False)
    await att.release_lease(task_id, "c2")
    assert await att.take_lease(task_id, "c2", "bob", False) == (False, "ana")
    await att.release_lease(task_id, "c1")
    assert await att.take_lease(task_id, "c2", "bob", False) == (True, None)


async def test_renew_extends_the_lease(api, att, admin):
    task_id = await make_task(api)
    await att.take_lease(task_id, "c1", "ana", False)
    await admin.execute("UPDATE terminal_lease SET lease_until = now() + interval '1 second'")
    assert await att.renew_lease(task_id, "c1") is True
    assert await admin.fetchval("SELECT extract(epoch FROM lease_until - now()) FROM terminal_lease") > 20


async def test_concurrent_lease_requests_have_one_holder(api, att):
    task_id = await make_task(api)
    results = await asyncio.gather(*(att.take_lease(task_id, f"c{i}", f"u{i}", False) for i in range(6)))
    assert sum(ok for ok, _ in results) == 1


# --------------------------------------------------------------------------- attach: pty, live attempt, audit


async def test_first_pty_session_wins_and_can_be_forgotten(api, rec, att):
    ref = await make_attempt(rec, await make_task(api))
    assert await att.pty_session(ref.task_id, 1) is None
    assert await att.save_pty_session(ref.task_id, 1, "p1") == "p1"
    assert await att.save_pty_session(ref.task_id, 1, "p2") == "p1"
    assert await att.pty_session(ref.task_id, 1) == "p1"
    await att.forget_pty_session(ref.task_id, 1, "p2")
    assert await att.pty_session(ref.task_id, 1) == "p1"
    await att.forget_pty_session(ref.task_id, 1, "p1")
    assert await att.pty_session(ref.task_id, 1) is None


async def test_concurrent_pty_savers_share_one_session(api, rec, att):
    ref = await make_attempt(rec, await make_task(api))
    seen = await asyncio.gather(*(att.save_pty_session(ref.task_id, 1, f"p{i}") for i in range(6)))
    assert len(set(seen)) == 1


async def test_live_attempt_needs_a_bind_and_no_outcome(api, rec, att):
    task_id = await make_task(api)
    assert await att.live_attempt(task_id) is None
    ref = await make_attempt(rec, task_id, sandbox_id=None)
    assert await att.live_attempt(task_id) is None
    await rec.bind(ref, "sb-1")
    assert await att.live_attempt(task_id) == (1, "sb-1")
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    assert await att.live_attempt(task_id) is None


async def test_tenant_terminal_control_flag(att):
    assert await att.tenant_allows_control("acme") is True
    assert await att.tenant_allows_control("globex") is False
    assert await att.tenant_allows_control("nobody") is False


async def test_audit_rows_are_appended_with_detail(api, rec, att, admin):
    ref = await make_attempt(rec, await make_task(api))
    await att.audit(ref.task_id, 1, "ana", "control", "attached")
    await att.audit(ref.task_id, 1, "ana", "control", "detached", {"input_bytes": 812, "input_lines": 4})
    rows = await admin.fetch("SELECT action, detail FROM terminal_audit ORDER BY id")
    assert [(r["action"], json.loads(r["detail"])) for r in rows] == [
        ("attached", {}), ("detached", {"input_bytes": 812, "input_lines": 4})]


# --------------------------------------------------------------------------- subscriptions

OWNER = "u-17"
STUB_SEAT = SeatKey("acme", OWNER, AgentKind.STUB)


def sub_spec(key: str = "orders", *, owner: str = OWNER, kind: AgentKind = AgentKind.STUB, interactive: bool = True,
             purpose: Purpose = Purpose.WORK) -> TaskSpec:
    work = purpose is Purpose.WORK
    return TaskSpec(key=key, owner=owner, purpose=purpose, repo={"name": "demo"} if work else None,
                    instruction=f"build {key}" if work else None, interactive=interactive,
                    agent=AgentSpec(kind=kind, auth=AuthMode.SUBSCRIPTION))


async def make_sub_task(api: LiveStore, **kw) -> str:
    run_id, _ = await api.create_run("acme", new_ulid(), new_ulid(), {}, [sub_spec(**kw)])
    return (await api.run("acme", run_id)).tasks[0].id


def blocked(turn_no: int = 1, resets_at: datetime | None = None) -> TurnReport:
    return TurnReport(turn_no=turn_no, status="blocked", summary="limit",
                      blocker=Blocker(kind="limit_reached", window="session", resets_at=resets_at))


async def deposit(broker_pool, seat: SeatKey = STUB_SEAT, state: str = "connected", generation: int = 4) -> None:
    """What credential-broker writes on a deposit (unit 3); fake bytes."""
    await broker_pool.execute(
        """INSERT INTO seat_credential (tenant_id, owner, agent, state, generation, kek_id, wrapped_dek, nonce, sealed, hint,
                                        connected_at)
           VALUES ($1, $2, $3, $4, $5, 'kek-1', 'dek', 'nonce', 'FAKE-SEALED', 'ab12', now())""",
        seat.tenant, seat.owner, seat.agent.value, state, generation,
    )


async def test_schema_refuses_enabling_claude_without_an_attestation(admin):
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("INSERT INTO tenant_subscription (tenant_id, agent, enabled) VALUES ('acme', 'claude_code', true)")
    await admin.execute("INSERT INTO tenant_subscription (tenant_id, agent, enabled) VALUES ('acme', 'claude_code', false)")
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("UPDATE tenant_subscription SET enabled = true WHERE agent = 'claude_code'")
    await admin.execute("""UPDATE tenant_subscription SET enabled = true, attested_by = 'u-99', attested_at = now()
                           WHERE agent = 'claude_code'""")
    await admin.execute("INSERT INTO tenant_subscription (tenant_id, agent, enabled) VALUES ('acme', 'codex', true)")


async def test_schema_never_stores_a_claude_credential(admin):
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("""INSERT INTO seat_credential (tenant_id, owner, agent, state, kek_id, wrapped_dek, nonce, sealed)
                               VALUES ('acme', 'u', 'claude_code', 'connected', 'k', 'd', 'n', 's')""")
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("""INSERT INTO deposit_ticket (ticket_sha256, tenant_id, owner, agent, expires_at)
                               VALUES ('h', 'acme', 'u', 'claude_code', now())""")


async def test_schema_keeps_the_blob_exactly_while_not_revoked(admin):
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("INSERT INTO seat_credential (tenant_id, owner, agent, state) VALUES ('acme', 'u', 'kiro', 'expired')")
    with pytest.raises(asyncpg.CheckViolationError):
        await admin.execute("""INSERT INTO seat_credential (tenant_id, owner, agent, state, kek_id, wrapped_dek, nonce, sealed)
                               VALUES ('acme', 'u', 'kiro', 'revoked', 'k', 'd', 'n', 's')""")


async def test_tenant_switch_keeps_an_attestation_once_recorded(api):
    assert await api.tenant_subscriptions("acme") == {}
    first = await api.set_tenant_subscription("acme", AgentKind.CLAUDE_CODE, True, False, "u-99")
    assert (first.enabled, first.attested_by) == (True, "u-99") and first.attested_at is not None
    again = await api.set_tenant_subscription("acme", AgentKind.CLAUDE_CODE, False, False, None)
    assert (again.enabled, again.attested_by, again.attested_at) == (False, "u-99", first.attested_at)
    assert set(await api.tenant_subscriptions("acme")) == {AgentKind.CLAUDE_CODE}
    assert await api.tenant_subscriptions("globex") == {}


async def test_seat_status_reads_consent_and_state_but_no_blob(api, broker_pool):
    current = "2026-10-25.1"
    assert await api.seats("acme", OWNER) == {}
    await api.consent(SeatKey("acme", OWNER, AgentKind.KIRO), "2026-01-01.1")
    seats = await api.seats("acme", OWNER)
    assert (seats[AgentKind.KIRO].state, seats[AgentKind.KIRO].consent_version) == (SeatState.NOT_CONNECTED, "2026-01-01.1")
    await api.consent(SeatKey("acme", OWNER, AgentKind.KIRO), current)
    await api.consent(SeatKey("acme", OWNER, AgentKind.KIRO), current)  # idempotent
    await deposit(broker_pool, SeatKey("acme", OWNER, AgentKind.KIRO))
    kiro = (await api.seats("acme", OWNER))[AgentKind.KIRO]
    assert (kiro.state, kiro.generation, kiro.hint, kiro.consent_version) == (SeatState.CONNECTED, 4, "ab12", current)
    assert "FAKE-SEALED" not in repr(kiro)
    assert await api.seats("acme", "u-42") == {} and await api.seats("globex", OWNER) == {}


async def test_deposit_ticket_is_stored_hashed_for_five_minutes(api, admin):
    ticket = await api.create_deposit_ticket(SeatKey("acme", OWNER, AgentKind.KIRO))
    row = await admin.fetchrow("SELECT *, extract(epoch FROM expires_at - now()) AS left FROM deposit_ticket")
    assert row["ticket_sha256"] == ticket_sha256(ticket) and (row["owner"], row["agent"]) == (OWNER, "kiro")
    assert all(ticket not in str(v) for v in dict(row).values())
    assert 290 < row["left"] <= 300 and row["used_at"] is None


async def test_revoke_shreds_the_blob_and_hard_cancels_the_owners_live_tasks_of_that_agent(api, rec, admin, broker_pool):
    await deposit(broker_pool)
    mine = await make_sub_task(api, key="mine")
    await make_attempt(rec, mine)
    other_agent = await make_sub_task(api, key="kiro", kind=AgentKind.KIRO)
    other_owner = await make_sub_task(api, key="theirs", owner="u-42")
    gateway = await make_task(api, key="gw")
    done = await api.revoke_seat(STUB_SEAT, "u-17")
    assert (done.shredded, done.cancelled) == (True, 1)
    row = await admin.fetchrow("SELECT * FROM seat_credential")
    assert (row["state"], row["generation"], row["sealed"], row["wrapped_dek"], row["nonce"]) == ("revoked", 5, None, None, None)
    cancelled = {r["id"] for r in await admin.fetch("SELECT id FROM task WHERE cancel_requested_at IS NOT NULL")}
    assert cancelled == {mine} and not cancelled & {other_agent, other_owner, gateway}
    again = await api.revoke_seat(STUB_SEAT, "u-99")
    assert (again.shredded, again.cancelled) == (False, 0)
    assert await admin.fetchval("SELECT generation FROM seat_credential") == 5
    audit = await api.seat_audit(STUB_SEAT)
    assert [(a.action, a.actor, a.generation, a.detail) for a in audit] == [
        ("revoked", "u-99", None, {"shredded": False, "cancelled": 0}), ("revoked", "u-17", 5, {"shredded": True, "cancelled": 1})]
    assert (await api.seats("acme", OWNER))[AgentKind.STUB].state is SeatState.REVOKED


async def test_revoking_an_unstored_seat_still_ends_its_sessions(api, admin):
    claude = await make_sub_task(api, kind=AgentKind.CLAUDE_CODE)
    done = await api.revoke_seat(SeatKey("acme", OWNER, AgentKind.CLAUDE_CODE), OWNER)
    assert (done.shredded, done.cancelled) == (False, 1)
    assert await admin.fetchval("SELECT cancel_requested_at IS NOT NULL FROM task WHERE id = $1", claude)


async def test_an_enrollment_has_no_turn_and_its_runner_input_no_repo(api, rec):
    task_id = await make_sub_task(api, purpose=Purpose.ENROLL)
    assert (await api.task("acme", task_id)).turns == []
    await make_attempt(rec, task_id)
    inp = await api.runner_input(task_id, 1)
    assert (inp.purpose, inp.repo) == (Purpose.ENROLL, None)
    assert isinstance(await poll(api, task_id, 1, None, True, True), Wait)


async def test_a_task_records_its_owner_and_turn_1_is_theirs(api):
    task = await api.task("acme", await make_sub_task(api))
    assert task.owner == OWNER and [(u.turn_no, u.actor) for u in task.turns] == [(1, OWNER)]
    assert (await api.task("acme", await make_task(api, key="gw"))).owner == "app"


async def test_signed_in_is_recorded_on_every_link_state_and_gates_turns(api, rec):
    ref = await make_attempt(rec, await make_sub_task(api))
    assert isinstance(await poll(api, ref.task_id, 1, None, True, False), Wait)
    row = await attempt_of(rec, ref)
    assert row.signed_in is False and row.signed_in_changed_at is None
    assert isinstance(await poll(api, ref.task_id, 1, None, True, True), RunTurn)
    row = await attempt_of(rec, ref)
    assert row.signed_in is True and row.signed_in_changed_at is not None
    flipped = row.signed_in_changed_at
    await poll(api, ref.task_id, 1, 1, True, None)  # a runner that does not say changes nothing
    await poll(api, ref.task_id, 1, 1, True, True)
    row = await attempt_of(rec, ref)
    assert row.signed_in is True and row.signed_in_changed_at == flipped


async def test_a_blocked_turn_reruns_after_resume_in_the_same_attempt(api, rec, admin):
    ref = await make_attempt(rec, await make_sub_task(api))
    first = await poll(api, ref.task_id, 1, None, True, True)
    assert isinstance(first, RunTurn) and first.turn_no == 1
    later = datetime.now(UTC) + timedelta(hours=3)
    await api.put_turn_report(ref.task_id, 1, 1, blocked(resets_at=later))
    assert isinstance(await poll(api, ref.task_id, 1, None, True, True), Wait)
    task = await api.task("acme", ref.task_id)
    assert task.blocker == Blocker(kind="limit_reached", window="session", resets_at=later)
    with pytest.raises(ReportFrozen):  # a blocked report stands until the turn is handed out again
        await api.put_turn_report(ref.task_id, 1, 1, report(1))

    assert await api.request_resume("acme", ref.task_id)
    again = await poll(api, ref.task_id, 1, None, True, True)
    assert isinstance(again, RunTurn) and again.turn_no == 1
    run = await admin.fetchrow("SELECT * FROM turn_run WHERE task_id = $1", ref.task_id)
    assert (run["tries"], run["report"], run["received_at"]) == (2, None, None)
    assert await admin.fetchval("SELECT count(*) FROM attempt WHERE task_id = $1", ref.task_id) == 1
    assert (await api.task("acme", ref.task_id)).blocker is None
    assert isinstance(await poll(api, ref.task_id, 1, 1, True, True), Wait)  # handed once: tries stays 2
    assert await admin.fetchval("SELECT tries FROM turn_run WHERE task_id = $1", ref.task_id) == 2
    await api.put_turn_report(ref.task_id, 1, 1, report(1))
    assert (await api.task("acme", ref.task_id)).turns[0].state == "succeeded"


async def test_a_blocked_turn_reruns_once_its_reset_time_passes(api, rec, admin):
    ref = await make_attempt(rec, await make_sub_task(api))
    await poll(api, ref.task_id, 1, None, True, True)
    await api.put_turn_report(ref.task_id, 1, 1, blocked(resets_at=datetime.now(UTC) - timedelta(seconds=1)))
    assert isinstance(await poll(api, ref.task_id, 1, None, True, True), RunTurn)
    assert await admin.fetchval("SELECT tries FROM turn_run WHERE task_id = $1", ref.task_id) == 2


async def test_concurrent_recomputes_re_hand_a_blocked_turn_once(api, rec, admin):
    ref = await make_attempt(rec, await make_sub_task(api))
    await poll(api, ref.task_id, 1, None, True, True)
    await api.put_turn_report(ref.task_id, 1, 1, blocked(resets_at=datetime.now(UTC) - timedelta(seconds=1)))
    epoch = await api.open_link(ref.task_id, 1)
    await asyncio.gather(*(api.link_directives(ref.task_id, 1, epoch, None, datetime.now(UTC)) for _ in range(6)))
    assert await admin.fetchval("SELECT tries FROM turn_run WHERE task_id = $1", ref.task_id) == 2


async def test_resume_is_refused_on_a_finished_task(api, rec, admin):
    task_id = await make_sub_task(api)
    await admin.execute("UPDATE task SET terminal_at = now(), phase = 'succeeded' WHERE id = $1", task_id)
    assert not await api.request_resume("acme", task_id)
    assert not await api.request_resume("globex", await make_sub_task(api, key="other"))


async def test_the_reconciler_loads_resume_and_signed_in(api, rec):
    ref = await make_attempt(rec, await make_sub_task(api))
    await poll(api, ref.task_id, 1, None, True, True)
    await api.request_resume("acme", ref.task_id)
    loaded_task = await loaded(rec, ref.task_id)
    assert loaded_task.task.resume_requested_at is not None and loaded_task.attempts[0].signed_in is True
    assert loaded_task.turn_runs[0].tries == 1


async def test_keda_counts_only_gateway_sessions(api, rec, keda_pool):
    await make_attempt(rec, await make_sub_task(api), sandbox_id="sb-s")
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 0
    await make_attempt(rec, await make_task(api, key="gw"), sandbox_id="sb-g")
    assert await keda_pool.fetchval("SELECT n FROM keda_active_attempts") == 1


async def test_attach_reads_the_task_spec_to_authorize_again(api, att):
    task_id = await make_sub_task(api)
    assert (await att.task_spec(task_id)).owner == OWNER


# --------------------------------------------------------------------------- live sessions: what creation and the reconciler read


async def test_a_task_starts_with_its_initial_settings_and_its_runner_input_carries_the_live_policy(api, rec, admin):
    task_id = await make_task(api)
    batch_id = await make_task(api, interactive=False, key="batch")
    settings = {r["id"]: json.loads(r["settings"]) for r in await admin.fetch("SELECT id, settings FROM task")}
    assert settings == {task_id: {"mode": "ask", "model": None}, batch_id: {"mode": "auto", "model": None}}
    await make_attempt(rec, task_id)
    assert (await api.runner_input(task_id, 1)).live == LivePolicy(mode="ask")
    enrollment = await make_sub_task(api, purpose=Purpose.ENROLL)
    await make_attempt(rec, enrollment, sandbox_id="sb-e")
    assert (await api.runner_input(enrollment, 1)).live is None


async def test_a_snapshot_lists_the_live_attempts_open_requests_and_only_the_last_finished_attempts_expired_ones(api, rec, admin):
    task_id = await make_task(api)
    request = """INSERT INTO permission_request (task_id, request_id, attempt_no, turn_no, kind, title, opened_at)
                 VALUES ($1, $2, $3, 1, 'permission', 'Edit x', now())"""
    for n in (1, 2):
        ref = await make_attempt(rec, task_id, n, sandbox_id=f"sb-{n}")
        await admin.execute(request, task_id, f"r-{n}", n)
        await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    rows = await api.session_rows("acme", task_id)
    assert [r.request_id for r in rows.requests] == ["r-2"], "an older attempt's expired request does not pile up"
    await make_attempt(rec, task_id, 3, sandbox_id="sb-3")
    await admin.execute(request, task_id, "r-3", 3)
    rows = await api.session_rows("acme", task_id)
    assert sorted(r.request_id for r in rows.requests) == ["r-2", "r-3"]


async def test_a_driver_lease_a_forgotten_tab_keeps_renewing_is_not_activity_on_the_idle_clock(api, rec, admin):
    task_id = await make_task(api)
    await make_attempt(rec, task_id)
    renewed = datetime.now(UTC) + timedelta(seconds=30)
    await admin.execute("INSERT INTO driver_lease (task_id, actor, lease_until) VALUES ($1, 'ana', $2)", task_id, renewed)
    [snapshot] = snapshots([await loaded(rec, task_id)], [])
    assert last_activity(snapshot, snapshot.attempts[-1]) < renewed


async def test_the_reconciler_loads_the_newest_accepted_command_and_the_latest_attempts_requests(api, rec, admin):
    task_id = await make_task(api)
    first = await make_attempt(rec, task_id)
    request = """INSERT INTO permission_request (task_id, request_id, attempt_no, turn_no, kind, title, opened_at)
                 VALUES ($1, $2, $3, 1, 'permission', 'Edit x', now())"""
    await admin.execute(request, task_id, "r-1", 1)
    await rec.finalize(first, Outcome(kind=OutcomeKind.LOST))
    await make_attempt(rec, task_id, 2, sandbox_id="sb-2")
    await admin.execute(request, task_id, "r-2", 2)
    until = datetime.now(UTC) + timedelta(seconds=30)
    await admin.execute("INSERT INTO driver_lease (task_id, actor, lease_until) VALUES ($1, 'ana', $2)", task_id, until)
    command = """INSERT INTO live_command (task_id, command_id, actor, kind, receipt, received_at)
                 VALUES ($1, $2, 'ana', 'send', $3, $4)"""
    accepted_at = datetime(2026, 1, 1, tzinfo=UTC)
    await admin.execute(command, task_id, "c1", json.dumps({"type": "receipt", "id": "c1", "ok": True}), accepted_at)
    await admin.execute(command, task_id, "c2", json.dumps({"type": "receipt", "id": "c2", "ok": False, "error": "not_driver"}),
                        accepted_at + timedelta(hours=1))
    task = await loaded(rec, task_id)
    assert task.last_command_at == accepted_at
    assert [(r.attempt_no, r.request_id) for r in task.requests] == [(2, "r-2")]
    [snapshot] = snapshots([task], [])
    assert (snapshot.last_command_at, snapshot.requests) == (accepted_at, task.requests)


async def test_the_reconciler_loads_a_bare_interrupt(api, rec, admin):
    task_id = await make_task(api)
    assert (await loaded(rec, task_id)).turns[0].interrupt_requested_at is None
    await admin.execute("UPDATE turn SET interrupt_requested_at = now() WHERE task_id = $1", task_id)
    assert (await loaded(rec, task_id)).turns[0].interrupt_requested_at is not None
