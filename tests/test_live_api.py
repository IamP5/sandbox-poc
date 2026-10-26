"""Live sessions against a real Postgres and real sockets: the runner link on ingest, and the aidlc.session.v1
client socket and commands on the public API. A small fake runner (live_kit.LinkRunner) speaks the link."""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
import websockets
from live_kit import LinkRunner, event, serving, upgrade_status
from test_api import (  # noqa: F401 - fixtures
    ACME,
    OTHER_PRIVATE,
    PUBLIC,
    admin,
    api,
    base,
    bound,
    deps,
    gateway,
    get_task,
    grant,
    ingest,
    listening,
    new_task,
    rec,
    turn_report,
)

from aidlc.contracts import LINK_GONE, LINK_PATH, LINK_SUPERSEDED, Delta, LinkState, TurnReport
from aidlc.dispatch import live
from aidlc.dispatch.api import Deps, Hub, build_ingest_app
from aidlc.dispatch.domain import CloseReason, Outcome, OutcomeKind
from aidlc.dispatch.store import ApiStore

pytest_plugins = ["test_cp_pg"]


@pytest.fixture
async def link_url(deps):
    async with serving(build_ingest_app(deps)) as url:
        yield url


def link_path(task_id: str, attempt_no: int = 1) -> str:
    return LINK_PATH.format(task_id=task_id, attempt_no=attempt_no)


@asynccontextmanager
async def linked(link_url: str, task_id: str, attempt_no: int = 1, **hello):
    runner = await LinkRunner.connect(link_url + link_path(task_id, attempt_no), grant(task_id, attempt_no), **hello)
    try:
        yield runner
    finally:
        await runner.close()


@asynccontextmanager
async def live_world(api_pool, gateway, database):
    """Ingest served for real, with the hub LISTENing, so NOTIFYs reach the link."""
    deps = Deps(ApiStore(api_pool), Hub(), PUBLIC, gateway)
    async with listening(deps.hub, database["api"]), serving(build_ingest_app(deps)) as url:
        yield deps, url


# --------------------------------------------------------------------------- the link: upgrade and hello


async def test_the_link_upgrade_checks_the_grant_and_that_the_attempt_is_live(link_url, api, rec):
    task = await new_task(api)
    other = await new_task(api, key="other")
    ref = await bound(rec, task["id"])
    url = link_url + link_path(task["id"])
    assert await upgrade_status(url, {}) == 401
    assert await upgrade_status(url, {"Authorization": "Bearer garbage"}) == 401
    assert await upgrade_status(url, grant(task["id"], key=OTHER_PRIVATE)) == 401
    assert await upgrade_status(url, grant(other["id"])) == 403
    assert await upgrade_status(link_url + link_path(task["id"], 2), grant(task["id"], 2)) == 404
    assert await upgrade_status(url, grant(task["id"])) == 101
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    assert await upgrade_status(url, grant(task["id"])) == 410


async def test_the_runner_says_hello_first(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    ws = await websockets.connect(link_url + link_path(task["id"]), additional_headers=grant(task["id"]))
    await ws.send(LinkState(current=None, ready=True).model_dump_json())
    with pytest.raises(websockets.ConnectionClosed):
        await asyncio.wait_for(ws.recv(), 5)
    assert ws.close_code == 4400


async def test_hello_is_answered_with_the_whole_desired_state_and_turn_1_is_handed_out(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        dset = await runner.directives()
        assert dset.turn.model_dump() == {"kind": "run", "turn_no": 1, "instruction": "build orders", "timeout_s": 1800,
                                          "history": ()}
        assert (dset.settings.rev, dset.settings.settings.mode) == (0, "ask")
        assert (await get_task(api, task["id"]))["turns"][0]["state"] == "running"
        again = await runner.state(current=1)
        assert again.turn is None, "the turn it runs is not handed out twice"
        forgot = await runner.state(current=None)
        assert forgot.turn.kind == "run" and forgot.turn.turn_no == 1


async def test_hello_and_link_state_record_the_heartbeat_ready_and_sign_in(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"], ready=False) as runner:
        await runner.directives()
        row = (await rec.load())[0].attempts[0]
        assert row.runner_seen_at is not None and row.runner_ready_at is None
        await runner.state(current=1, ready=True, signed_in=True)
        row = (await rec.load())[0].attempts[0]
        assert row.runner_ready_at is not None and row.signed_in is True


# --------------------------------------------------------------------------- the link: events and their projection


async def test_events_are_stored_once_by_seq_and_acked(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        batch = (event(0, "runner.started", None), event(1, "turn.started"))
        assert await runner.events(*batch) == 1
        assert await runner.events(*batch) == 1
        assert await runner.events(event(2, "agent.message", text="hi")) == 2
    rows = await admin.fetch("SELECT seq, type, turn_no FROM event ORDER BY id")
    assert [(r["seq"], r["type"], r["turn_no"]) for r in rows] == [
        (0, "runner.started", None), (1, "turn.started", 1), (2, "agent.message", 1)]


async def test_request_events_open_and_resolve_a_pending_request(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    opened = event(0, "request.opened", request_id="r-1", kind="permission", title="Edit app.py", tool_call_id="tc1",
                   tool_kind="edit", rule_prefix="Edit", timeout_s=300,
                   options=[{"option_id": "ok1", "kind": "allow_once", "label": "Allow"}])
    resolved = event(1, "request.resolved", request_id="r-1", outcome="allowed", option_id="ok1", by="policy")
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        await runner.events(opened)
        row = await admin.fetchrow("SELECT * FROM permission_request")
        assert (row["request_id"], row["attempt_no"], row["turn_no"], row["title"], row["resolved_at"]) == ("r-1", 1, 1, "Edit app.py", None)
        assert row["deadline"] is not None
        await runner.events(opened, resolved)
        row = await admin.fetchrow("SELECT * FROM permission_request")
        assert row["resolved_at"] is not None and json.loads(row["resolution"])["by"] == "policy"
        first_resolution = row["resolved_at"]
        await runner.events(resolved)
    assert await admin.fetchval("SELECT count(*) FROM permission_request") == 1
    assert await admin.fetchval("SELECT resolved_at FROM permission_request") == first_resolution, "a replay changes nothing"


async def test_applied_settings_are_projected_onto_the_attempt(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    applied = event(0, "session.settings", None, rev=0, settings={"mode": "ask"}, applied=True)
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        await runner.events(applied)
    assert await admin.fetchval("SELECT settings_applied_rev FROM attempt") == 0


async def test_a_batch_ingest_refuses_is_acked_and_dropped(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        naive = event(0, "turn.started").model_copy(update={"ts": "2026-10-26T12:00:00"})
        assert await runner.events(naive) == 0
        assert await runner.events(event(1, "request.opened", kind="permission")) == 1
        assert await runner.events(*(event(i, "agent.message") for i in range(2, 503))) == 502
    assert await admin.fetchval("SELECT count(*) FROM event") == 0


async def test_an_unparseable_frame_closes_the_link(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        await runner.ws.send(json.dumps({"type": "events", "events": [{"seq": 0, "ts": "x", "type": "agent.sneeze"}]}))
        assert await runner.closed() == 4400


# --------------------------------------------------------------------------- the link: pushes, supersede, liveness


async def test_a_follow_up_is_pushed_without_asking(api_pool, gateway, database, api, rec, ingest):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (_, url), linked(url, task["id"]) as runner:
        assert (await runner.directives()).turn.turn_no == 1
        await runner.send(LinkState(current=1, ready=True))
        assert (await runner.directives()).turn is None
        put = await ingest.put(base(task["id"]) + "/turns/1/report", json=turn_report(1), headers=grant(task["id"]))
        assert put.status_code == 204
        added = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "second"},
                               headers={**ACME, "Idempotency-Key": "t2"})
        assert added.status_code == 202
        turn = await next_turn(runner)
        assert (turn.kind, turn.turn_no, turn.instruction) == ("run", 2, "second")


async def next_turn(runner: LinkRunner):
    """The next pushed set that carries a turn directive."""
    while (pushed := await runner.directives()).turn is None:
        pass
    return pushed.turn


async def test_an_interrupt_is_pushed_and_the_interrupting_turn_runs_next(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (deps, url), linked(url, task["id"]) as runner:
        await runner.directives()
        assert (await runner.state(current=1)).turn is None
        await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "stop", "interrupt": True},
                       headers={**ACME, "Idempotency-Key": "t2"})
        assert (await next_turn(runner)).model_dump() == {"kind": "interrupt", "turn_no": 1}
        await deps.store.put_turn_report(task["id"], 1, 1, TurnReport.model_validate(turn_report(1, "interrupted")))
        turn = await next_turn(runner)
        assert (turn.kind, turn.turn_no, turn.instruction) == ("run", 2, "stop")


async def test_a_close_is_pushed_once_nothing_runs(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (deps, url), linked(url, task["id"]) as runner:
        await runner.directives()
        await deps.store.put_turn_report(task["id"], 1, 1, TurnReport.model_validate(turn_report(1)))
        assert (await runner.state(current=None)).turn is None
        assert await rec.request_close(ref, CloseReason.USER)
        assert (await next_turn(runner)).model_dump() == {"kind": "close", "reason": "user"}


async def test_a_newer_link_supersedes_the_older_one(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (_, url), linked(url, task["id"]) as old:
        await old.directives()
        async with linked(url, task["id"]) as new:
            assert (await new.directives()).turn.turn_no == 1
            assert await old.closed() == LINK_SUPERSEDED
            assert (await new.state(current=1)).turn is None


async def test_the_link_closes_once_its_attempt_is_no_longer_live(link_url, api, rec, monkeypatch):
    monkeypatch.setattr(live, "LINK_CHECK_S", 0.1)
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
        assert await runner.closed() == LINK_GONE


# --------------------------------------------------------------------------- the link: deltas


async def test_a_delta_rides_a_notify_and_is_never_stored(api_pool, gateway, database, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (deps, url), linked(url, task["id"]) as runner:
        await runner.directives()
        with deps.hub.subscribe() as queue:
            await runner.send(Delta(turn_no=1, stream="m:1", kind="text", offset=0, text="I'll add a refunds"))
            channel, payload = await asyncio.wait_for(queue.get(), 5)
            while channel != "task_live":
                channel, payload = await asyncio.wait_for(queue.get(), 5)
    task_id, attempt_no, body = payload.split(" ", 2)
    assert (task_id, attempt_no) == (task["id"], "1")
    assert json.loads(body) == {"type": "delta", "turn_no": 1, "stream": "m:1", "kind": "text", "offset": 0,
                                "text": "I'll add a refunds"}
    assert await admin.fetchval("SELECT count(*) FROM event") == 0


def test_a_delta_too_long_for_one_notify_splits_at_advancing_offsets():
    text = "界" * 4000  # 12 000 bytes of UTF-8 in 4000 characters
    pieces = [Delta.model_validate_json(p) for p in live.notify_payloads(
        Delta(turn_no=1, stream="m:1", kind="text", offset=100, text=text))]
    assert len(pieces) > 1 and all(len(p.model_dump_json().encode()) <= live.NOTIFY_MAX_BYTES for p in pieces)
    assert "".join(p.text for p in pieces) == text
    assert [p.offset for p in pieces] == [100 + sum(len(q.text) for q in pieces[:i]) for i in range(len(pieces))]

