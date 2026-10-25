from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import asyncpg
import pytest

from aidlc.contracts import ExitCode, OutcomeDigest, RepoRef, RunnerReport
from aidlc.dispatch.domain import AttemptRef, Outcome, OutcomeKind, SandboxPhase, TaskPhase, TaskSpec, TerminateReason
from aidlc.dispatch.store import ApiStore, IdempotencyMismatch, ReconcilerStore, ReportFrozen, new_ulid

pytest_plugins = ["test_cp_pg"]
pytestmark = pytest.mark.usefixtures("clean")


def specs(*keys: str) -> list[TaskSpec]:
    return [TaskSpec(key=k, repo=RepoRef(name="demo"), instruction=f"build {k}") for k in keys]


def report(patch: str = "diff\n") -> RunnerReport:
    return RunnerReport(digest=OutcomeDigest(exit_code=ExitCode.OK, status="succeeded"), base_sha="a" * 40, patch=patch)


def test_ulids_are_lowercase_sortable_and_unique() -> None:
    ids = [new_ulid() for _ in range(1000)]
    assert len(set(ids)) == 1000
    assert all(len(i) == 26 and i == i.lower() and i[0] in "01234567" for i in ids)
    assert AttemptRef.parse(AttemptRef(ids[0], 1).name).task_id == ids[0]


async def test_create_run_is_idempotent_per_tenant_key(api_pool) -> None:
    store = ApiStore(api_pool)
    run_id, created = await store.create_run("acme", "k1", "sha-a", {"x": "y"}, specs("orders", "payments"))
    assert created
    assert await store.create_run("acme", "k1", "sha-a", {"x": "y"}, specs("orders", "payments")) == (run_id, False)
    with pytest.raises(IdempotencyMismatch):
        await store.create_run("acme", "k1", "sha-b", {}, specs("orders"))
    other, created = await store.create_run("globex", "k1", "sha-a", {}, specs("orders"))
    assert created and other != run_id
    run = await store.run("acme", run_id)
    assert [t.key for t in run.tasks] == ["orders", "payments"]
    assert run.labels == {"x": "y"}
    assert await store.run("globex", run_id) is None


async def test_concurrent_duplicate_creates_make_one_run(api_pool) -> None:
    store = ApiStore(api_pool)
    results = await asyncio.gather(*(store.create_run("acme", "race", "sha", {}, specs("a")) for _ in range(5)))
    assert len({run_id for run_id, _ in results}) == 1
    assert sum(created for _, created in results) == 1


async def test_cancel_is_set_once_and_skips_terminal_tasks(api_pool, reconciler_pool) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a", "b"))
    a, b = (await api.run("acme", run_id)).tasks
    await rec.set_task_phase(b.id, TaskPhase.FAILED, "agent_failed")

    assert await api.request_cancel("acme", run_id=run_id) == 1
    assert await api.request_cancel("acme", run_id=run_id) == 0
    assert await api.request_cancel("globex", task_id=a.id) == 0
    first = (await api.task("acme", a.id)).cancel_requested_at
    assert first is not None
    assert (await api.task("acme", b.id)).cancel_requested_at is None


async def test_terminal_phase_is_immutable_and_changes_notify(reconciler_pool, api_pool, clean) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a"))
    (task,) = (await api.run("acme", run_id)).tasks
    listener = await asyncpg.connect(clean["admin"])
    heard: list[str] = []
    await listener.add_listener("task_status", lambda *args: heard.append(args[3]))
    try:
        assert await rec.set_task_phase(task.id, TaskPhase.RUNNING, "")
        assert not await rec.set_task_phase(task.id, TaskPhase.RUNNING, "")
        assert await rec.set_task_phase(task.id, TaskPhase.CANCELLED, "cancelled")
        assert not await rec.set_task_phase(task.id, TaskPhase.SUCCEEDED, "")
        await asyncio.sleep(0.2)
    finally:
        await listener.close()
    record = await api.task("acme", task.id)
    assert (record.phase, record.terminal_at is not None) == (TaskPhase.CANCELLED, True)
    assert heard == [task.id, task.id]


async def test_attempt_writes_are_set_once(api_pool, reconciler_pool) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a"))
    (task,) = (await api.run("acme", run_id)).tasks
    ref = AttemptRef(task.id, 1)
    await rec.insert_attempt(ref)
    await rec.insert_attempt(ref)
    await rec.record_phase(ref, SandboxPhase.RUNNING)
    await rec.set_terminate_reason(ref, TerminateReason.CANCELLED)
    await rec.set_terminate_reason(ref, TerminateReason.QUEUE_TIMEOUT)
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CANCELLED, reason="cancelled"))
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    await rec.set_published(ref, "1" * 40)
    await rec.set_published(ref, "2" * 40)

    (loaded,) = await rec.load()
    (row,) = loaded.attempts
    assert row.phase is SandboxPhase.RUNNING
    assert row.terminate_reason is TerminateReason.CANCELLED
    assert row.outcome == Outcome(kind=OutcomeKind.CANCELLED, reason="cancelled")
    assert row.published_sha == "1" * 40
    assert loaded.queue == "tenant-acme"
    assert loaded.task.spec.key == "a"


async def test_load_includes_terminal_tasks_only_when_asked(api_pool, reconciler_pool) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a", "b"))
    a, b = (await api.run("acme", run_id)).tasks
    await rec.set_task_phase(b.id, TaskPhase.FAILED, "x")
    assert [t.task.task_id for t in await rec.load()] == [a.id]
    assert {t.task.task_id for t in await rec.load([b.id])} == {a.id, b.id}


async def test_load_returns_the_latest_attempts_report(api_pool, reconciler_pool) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a"))
    (task,) = (await api.run("acme", run_id)).tasks
    await rec.insert_attempt(AttemptRef(task.id, 1))
    await api.put_report(task.id, 1, report("first\n"))
    (loaded,) = await rec.load()
    assert loaded.report.patch == "first\n"
    await rec.insert_attempt(AttemptRef(task.id, 2))
    (loaded,) = await rec.load()
    assert loaded.report is None


async def test_report_is_frozen_once_the_attempt_has_an_outcome(api_pool, reconciler_pool) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a"))
    (task,) = (await api.run("acme", run_id)).tasks
    ref = AttemptRef(task.id, 1)
    await rec.insert_attempt(ref)
    await api.put_report(task.id, 1, report("v1\n"))
    await api.put_report(task.id, 1, report("v2\n"))
    await rec.finalize(ref, Outcome(kind=OutcomeKind.SUCCEEDED))
    await api.put_report(task.id, 1, report("v2\n"))
    with pytest.raises(ReportFrozen):
        await api.put_report(task.id, 1, report("v3\n"))
    assert await api.patch("acme", task.id) == "v2\n"


async def test_events_are_idempotent_by_seq_and_ordered_by_id(api_pool) -> None:
    api = ApiStore(api_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a", "b"))
    a, b = (await api.run("acme", run_id)).tasks
    ts = datetime(2026, 10, 25, tzinfo=UTC)
    batch = [(seq, ts, "agent.message", {"text": f"m{seq}"}) for seq in range(3)]
    assert await api.append_events(a.id, 1, batch) == 3
    assert await api.append_events(a.id, 1, batch) == 0
    await asyncio.gather(*(api.append_events(b.id, 1, [(s, ts, "agent.message", {})]) for s in range(20)))
    events = await api.events_after(run_id, 0)
    assert len(events) == 23
    assert [e.id for e in events] == sorted(e.id for e in events)
    assert [e.seq for e in events if e.task_id == a.id] == [0, 1, 2]
    assert [e.id for e in await api.events_after(run_id, events[2].id)] == [e.id for e in events[3:]]


@pytest.mark.parametrize(
    ("role", "sql"),
    [
        ("api", "UPDATE task SET phase = 'succeeded'"),
        ("api", "INSERT INTO attempt (task_id, attempt_no) SELECT id, 1 FROM task"),
        ("reconciler", "UPDATE task SET cancel_requested_at = now()"),
        ("reconciler", "INSERT INTO run (id, tenant_id, idempotency_key, request_sha256) VALUES ('x', 'acme', 'k', 's')"),
        ("reconciler", "UPDATE attempt_report SET report = '{}'"),
        ("reconciler", "INSERT INTO event (task_id, attempt_no, seq, ts, type, data) VALUES ('x', 1, 1, now(), 't', '{}')"),
        ("keda", "SELECT * FROM attempt"),
    ],
)
async def test_column_grants_enforce_single_writers(clean, role, sql) -> None:
    conn = await asyncpg.connect(clean[role])
    try:
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await conn.execute(sql)
    finally:
        await conn.close()


async def test_keda_counts_attempts_without_outcome(api_pool, reconciler_pool, clean) -> None:
    api, rec = ApiStore(api_pool), ReconcilerStore(reconciler_pool)
    run_id, _ = await api.create_run("acme", "k", "s", {}, specs("a", "b"))
    a, b = (await api.run("acme", run_id)).tasks
    await rec.insert_attempt(AttemptRef(a.id, 1))
    await rec.insert_attempt(AttemptRef(b.id, 1))
    await rec.finalize(AttemptRef(b.id, 1), Outcome(kind=OutcomeKind.AGENT_FAILED))
    keda = await asyncpg.connect(clean["keda"])
    try:
        assert await keda.fetchval("SELECT n FROM keda_active_attempts") == 1
    finally:
        await keda.close()
