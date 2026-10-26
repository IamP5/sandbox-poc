"""Live sessions against a real Postgres and real sockets: the runner link on ingest, and the aidlc.session.v1
client socket and commands on the public API. A small fake runner (live_kit.LinkRunner) speaks the link."""
from __future__ import annotations

import asyncio
import contextlib
import json
from datetime import UTC, datetime, timedelta
from contextlib import asynccontextmanager

import pytest
import websockets
from live_kit import LinkRunner, event, serving, upgrade_status
from test_api import (  # noqa: F401 - fixtures
    ACME,
    MATE,
    OTHER_PRIVATE,
    OWNER,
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
    link_key,
    listening,
    new_task,
    rec,
    run_body,
    runner_headers,
    sub_task,
    turn_report,
    websocket_session,
)

from aidlc.contracts import (
    EVENTS_PER_BATCH_MAX,
    LINK_GONE,
    LINK_KEY_HEADER,
    LINK_PATH,
    LINK_SUPERSEDED,
    Delta,
    GatewayHealth,
    LinkState,
    TurnReport,
    Wire,
)
from aidlc.dispatch import live
from aidlc.dispatch.api import Deps, Hub, build_ingest_app, build_public_app
from aidlc.dispatch.attach import AttachDeps, Evictions, build_attach_app, driver_changed, listen_handlers
from aidlc.dispatch.domain import CloseReason, DriverLease, Outcome, OutcomeKind, TaskSpec
from aidlc.dispatch.live_store import LiveStore
from aidlc.dispatch.store import AttachStore, Ticket
from aidlc.live_protocol import PROTOCOL

pytest_plugins = ["test_cp_pg"]


@pytest.fixture
async def link_url(deps):
    async with serving(build_ingest_app(deps)) as url:
        yield url


def link_path(task_id: str, attempt_no: int = 1) -> str:
    return LINK_PATH.format(task_id=task_id, attempt_no=attempt_no)


@asynccontextmanager
async def linked(link_url: str, task_id: str, attempt_no: int = 1, **hello):
    link = await LinkRunner.connect(link_url + link_path(task_id, attempt_no), runner_headers(task_id, attempt_no), **hello)
    try:
        yield link
    finally:
        await link.close()


@asynccontextmanager
async def live_world(api_pool, gateway, database):
    """Ingest served for real, with the hub LISTENing, so NOTIFYs reach the link."""
    deps = Deps(LiveStore(api_pool), Hub(), PUBLIC, gateway)
    async with listening(deps.hub, database["api"]), serving(build_ingest_app(deps)) as url:
        yield deps, url


# --------------------------------------------------------------------------- the link: upgrade and hello


async def test_the_link_upgrade_checks_the_grant_the_link_key_and_that_the_attempt_is_live(link_url, api, rec):
    task = await new_task(api)
    other = await new_task(api, key="other")
    ref = await bound(rec, task["id"])
    url = link_url + link_path(task["id"])
    assert await upgrade_status(url, {}) == 401
    assert await upgrade_status(url, {"Authorization": "Bearer garbage", LINK_KEY_HEADER: link_key(task["id"])}) == 401
    assert await upgrade_status(url, {**grant(task["id"], key=OTHER_PRIVATE), LINK_KEY_HEADER: link_key(task["id"])}) == 401
    assert await upgrade_status(url, runner_headers(other["id"])) == 403
    assert await upgrade_status(link_url + link_path(task["id"], 2), runner_headers(task["id"], 2)) == 404
    assert await upgrade_status(url, grant(task["id"])) == 401, "the grant alone, which the agent holds, is not enough"
    assert await upgrade_status(url, runner_headers(task["id"], link="guessed")) == 401
    assert await upgrade_status(url, runner_headers(task["id"], link=link_key(other["id"]))) == 401
    assert await upgrade_status(url, runner_headers(task["id"])) == 101
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    assert await upgrade_status(url, runner_headers(task["id"])) == 410


async def test_the_agent_holding_the_grant_cannot_supersede_the_runners_link(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        assert await upgrade_status(link_url + link_path(task["id"]), grant(task["id"])) == 401
        assert (await runner.state(current=1)).turn is None, "the runner's link is still the attempt's"


async def test_the_runner_says_hello_first(link_url, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    ws = await websockets.connect(link_url + link_path(task["id"]), additional_headers=runner_headers(task["id"]))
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
                                          "actor": "app", "history": ()}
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


async def test_an_open_socket_is_no_heartbeat_only_a_frame_from_the_runner_is(link_url, api, rec, monkeypatch):
    monkeypatch.setattr(live, "LINK_CHECK_S", 0.05)
    monkeypatch.setattr(live, "HEARTBEAT_WRITE_S", 0.05)
    task = await new_task(api)
    await bound(rec, task["id"])

    async def seen():
        return (await rec.load())[0].attempts[0].runner_seen_at

    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        hello = await seen()
        await asyncio.sleep(0.5)
        assert await seen() == hello, "a wedged runner that sends nothing must go stale"
        await runner.send(Delta(turn_no=1, stream="m:1", kind="text", offset=0, text="x"))
        await asyncio.sleep(0.5)
        assert await seen() > hello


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
                   tool_kind="edit", rule_prefix="app.py", timeout_s=300,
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


async def test_a_bad_event_is_refused_alone_and_its_loss_is_in_the_log(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        naive = event(0, "turn.started").model_copy(update={"ts": "2026-10-26T12:00:00"})
        assert await runner.events(naive, event(1, "agent.message", text="kept")) == 1
        assert await runner.events(event(2, "request.opened", kind="permission")) == 2
        assert await runner.events(*(event(i, "agent.message") for i in range(3, 3 + EVENTS_PER_BATCH_MAX + 1))) == 3 + EVENTS_PER_BATCH_MAX
    rows = await admin.fetch("SELECT seq, type, data FROM event ORDER BY seq")
    assert len(rows) == 4 + EVENTS_PER_BATCH_MAX
    refused = {r["seq"]: json.loads(r["data"]) for r in rows if r["type"] == "runner.error"}
    assert sorted(refused) == [0, 2, 3 + EVENTS_PER_BATCH_MAX]
    assert all(refused[seq]["seq"] == seq and f"refused event {seq}" in refused[seq]["reason"] for seq in refused)
    assert [r["type"] for r in rows[:2]] == ["runner.error", "agent.message"]


async def test_an_event_postgres_refuses_is_recorded_and_the_rest_of_its_batch_is_stored(link_url, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        batch = (event(0, "agent.message", text="before"), event(1, "agent.message", text="nul \u0000 here"),
                 event(2, "agent.message", text="after"))
        assert await runner.events(*batch) == 2
        assert await runner.events(event(3, "agent.message", text="the link lives on")) == 3
    rows = await admin.fetch("SELECT seq, type, data FROM event ORDER BY seq")
    assert [(r["seq"], r["type"]) for r in rows] == [
        (0, "agent.message"), (1, "runner.error"), (2, "agent.message"), (3, "agent.message")]
    assert "postgres refused it" in json.loads(rows[1]["data"])["reason"]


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
        put = await ingest.put(base(task["id"]) + "/turns/1/report", json=turn_report(1), headers=runner_headers(task["id"]))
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
        with deps.hub.subscribe([task["id"]]) as queue:
            await runner.send(Delta(turn_no=1, stream="m:1", kind="text", offset=0, text="I'll add a refunds"))
            channel, payload = await asyncio.wait_for(queue.get(), 5)
            while channel != "task_live":
                channel, payload = await asyncio.wait_for(queue.get(), 5)
    task_id, attempt_no, body = payload.split(" ", 2)
    assert (task_id, attempt_no) == (task["id"], "1")
    assert json.loads(body) == {"type": "delta", "turn_no": 1, "stream": "m:1", "kind": "text", "offset": 0,
                                "text": "I'll add a refunds"}
    assert await admin.fetchval("SELECT count(*) FROM event") == 0


def test_the_hub_hands_a_task_its_own_notes_and_an_overflow_resyncs_only_that_subscriber():
    hub = Hub()
    with hub.subscribe(["a"]) as a, hub.subscribe(["b"]) as b, hub.subscribe(["a", "b"]) as both, hub.subscribe() as every:
        hub.publish("task_live", "a 1 {}")
        hub.publish("task_events", "b")
        assert (a.get_nowait(), a.empty()) == (("task_live", "a 1 {}"), True)
        assert (b.get_nowait(), b.empty()) == (("task_events", "b"), True)
        assert both.qsize() == every.qsize() == 2
        for _ in range(Hub.QUEUE_MAX + 1):
            hub.publish("task_live", "a 1 {}")
        assert (a.get_nowait(), a.empty()) == (("*", "*"), True)
        assert b.empty(), "a busy task's deltas never reach another task's subscriber"
        hub.resync()
        assert (a.get_nowait(), b.get_nowait()) == (("*", "*"), ("*", "*"))
    assert hub.by_task == {} and hub.everything == set()


def test_a_delta_too_long_for_one_notify_splits_at_advancing_offsets():
    text = "界" * 4000  # 12 000 bytes of UTF-8 in 4000 characters
    pieces = [Delta.model_validate_json(p) for p in live.notify_payloads(
        Delta(turn_no=1, stream="m:1", kind="text", offset=100, text=text))]
    assert len(pieces) > 1 and all(len(p.model_dump_json().encode()) <= live.NOTIFY_MAX_BYTES for p in pieces)
    assert "".join(p.text for p in pieces) == text
    assert [p.offset for p in pieces] == [100 + sum(len(q.text) for q in pieces[:i]) for i in range(len(pieces))]



# --------------------------------------------------------------------------- commands: POST /commands and the one path

ANA = {"X-Actor": "ana"}
BEN = {"X-Actor": "ben"}
PERMISSION = dict(kind="permission", title="Edit app.py", tool_call_id="tc1", tool_kind="edit", rule_prefix="app.py",
                  options=[{"option_id": "ok1", "kind": "allow_once", "label": "Allow"},
                           {"option_id": "okA", "kind": "allow_always", "label": "Always"},
                           {"option_id": "no1", "kind": "reject_once", "label": "Reject"}])


async def command(api, task_id: str, cmd: dict, who: dict = ANA, command_id: str | None = None):
    body = {"id": command_id or f"c-{asyncio.get_running_loop().time()}", "cmd": cmd}
    return await api.post(f"/v1/tasks/{task_id}/commands", json=body, headers={**ACME, **who})


async def running_with_a_request(runner: LinkRunner, request_id: str = "r-1") -> None:
    assert (await runner.directives()).turn.turn_no == 1
    await runner.events(event(0, "request.opened", request_id=request_id, **PERMISSION))


async def test_a_command_resent_with_its_id_returns_the_same_receipt_and_writes_once(api, admin):
    task = await new_task(api)
    first = await command(api, task["id"], {"kind": "send", "text": "add refunds"}, command_id="01K1")
    assert first.status_code == 202
    assert first.json() == {"type": "receipt", "id": "01K1", "ok": True, "error": None, "detail": "", "turn_no": 2}
    again = await command(api, task["id"], {"kind": "send", "text": "add refunds"}, command_id="01K1")
    assert again.json() == first.json()
    assert await admin.fetchval("SELECT count(*) FROM turn WHERE task_id = $1", task["id"]) == 2
    assert await admin.fetchval("SELECT count(*) FROM live_command") == 1


async def test_a_second_person_is_not_the_driver_until_they_take_control(api, admin):
    task = await new_task(api)
    assert (await command(api, task["id"], {"kind": "send", "text": "one"}, ANA)).status_code == 202
    refused = await command(api, task["id"], {"kind": "send", "text": "two"}, BEN)
    assert refused.status_code == 409 and refused.json()["error"] == "not_driver"
    assert (await command(api, task["id"], {"kind": "take_control"}, BEN)).status_code == 202
    assert await admin.fetchval("SELECT actor FROM driver_lease") == "ben"
    assert (await command(api, task["id"], {"kind": "send", "text": "two"}, BEN)).json()["turn_no"] == 3
    assert (await command(api, task["id"], {"kind": "send", "text": "three"}, ANA)).json()["error"] == "not_driver"
    audit = await admin.fetch("SELECT actor, kind, receipt FROM live_command ORDER BY received_at")
    assert [(r["actor"], r["kind"], json.loads(r["receipt"])["ok"]) for r in audit] == [
        ("ana", "send", True), ("ben", "send", False), ("ben", "take_control", True), ("ben", "send", True),
        ("ana", "send", False)]


async def test_a_released_lease_goes_to_the_next_sender(api, admin):
    task = await new_task(api)
    await command(api, task["id"], {"kind": "send", "text": "one"}, ANA)
    assert (await command(api, task["id"], {"kind": "release"}, BEN)).status_code == 202, "a watcher's release is a no-op"
    assert await admin.fetchval("SELECT actor FROM driver_lease") == "ana"
    assert (await command(api, task["id"], {"kind": "release"}, ANA)).status_code == 202
    assert await admin.fetchval("SELECT count(*) FROM driver_lease") == 0
    assert (await command(api, task["id"], {"kind": "send", "text": "two"}, BEN)).status_code == 202


async def test_on_a_subscription_task_only_the_owner_drives(api, admin):
    task = await sub_task(api, admin)
    teammate = await command(api, task["id"], {"kind": "send", "text": "x"}, MATE)
    assert teammate.status_code == 403 and teammate.json()["error"] == "not_owner"
    assert (await command(api, task["id"], {"kind": "take_control"}, MATE)).json()["error"] == "not_owner"
    assert (await command(api, task["id"], {"kind": "configure", "mode": "plan"}, MATE)).json()["error"] == "not_owner"
    assert (await command(api, task["id"], {"kind": "send", "text": "x"}, OWNER)).status_code == 202


async def test_codex_has_no_edits_mode_so_the_api_refuses_to_configure_it(api, gateway, admin):
    gateway.health = GatewayHealth(ok=True, upstreams={Wire.OPENAI_RESPONSES: True})
    created = await api.post("/v1/runs", json=run_body("orders", agent="codex"), headers={**ACME, "Idempotency-Key": "codex"})
    task = created.json()["tasks"][0]
    refused = await command(api, task["id"], {"kind": "configure", "mode": "edits"})
    assert refused.json()["error"] == "unsupported" and "no edits mode" in refused.json()["detail"]
    assert await admin.fetchval("SELECT settings_rev FROM task WHERE id = $1", task["id"]) == 0
    assert (await command(api, task["id"], {"kind": "configure", "mode": "plan"})).status_code == 202


async def test_a_batch_task_takes_no_command_and_a_bad_body_is_422(api):
    batch = await new_task(api, interactive=False)
    assert (await command(api, batch["id"], {"kind": "send", "text": "x"})).json()["error"] == "batch"
    task = await new_task(api, key="other")
    assert (await command(api, task["id"], {"kind": "sneeze"})).status_code == 422
    assert (await api.post(f"/v1/tasks/{task['id']}/commands", json={"cmd": {"kind": "interrupt"}}, headers=ACME)).status_code == 422
    assert (await command(api, "nope", {"kind": "interrupt"})).status_code == 404


async def test_an_answer_reaches_the_runner_and_a_second_answer_is_refused(api_pool, gateway, database, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (_, url), linked(url, task["id"]) as runner:
        await running_with_a_request(runner)
        assert (await get_task(api, task["id"]))["needs"] == "answer"
        answered = await command(api, task["id"], {"kind": "answer", "request_id": "r-1", "decision": "allow_always"},
                                 command_id="a-1")
        assert answered.status_code == 202
        while not (pushed := await runner.directives()).answers:
            pass
        assert [(a.answer_id, a.request_id, a.decision, a.option_id, a.actor) for a in pushed.answers] == [
            ("a-1", "r-1", "allow_always", "okA", "ana")]
        assert [(r.tool_kind, r.title_prefix) for r in pushed.rules] == [("edit", "app.py")]
        assert (await get_task(api, task["id"]))["needs"] is None
        late = await command(api, task["id"], {"kind": "answer", "request_id": "r-1", "option_id": "no1"})
        assert late.status_code == 409 and late.json()["error"] == "already_answered"
        await runner.events(event(1, "request.resolved", request_id="r-1", outcome="allowed", option_id="okA", by="person",
                                  answer_id="a-1", actor="ana"))
        while (await runner.directives()).answers:
            pass
    unknown = await command(api, task["id"], {"kind": "answer", "request_id": "r-9", "decision": "deny"})
    assert unknown.status_code == 404 and unknown.json()["error"] == "unknown_request"


async def test_a_steer_joins_the_running_turn_and_a_bare_interrupt_stops_it(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    idle = await command(api, task["id"], {"kind": "send", "text": "faster", "dispatch": "steer"})
    assert idle.json()["error"] == "not_running"
    async with live_world(api_pool, gateway, database) as (_, url), linked(url, task["id"]) as runner:
        await runner.directives()
        await runner.state(current=1)
        steer = await command(api, task["id"], {"kind": "send", "text": "use decimals", "dispatch": "steer"}, command_id="s-1")
        assert steer.json()["turn_no"] == 1
        while not (pushed := await runner.directives()).steers:
            pass
        assert [(s.steer_id, s.turn_no, s.text, s.actor) for s in pushed.steers] == [("s-1", 1, "use decimals", "ana")]
        await runner.events(event(0, "user.message", source="steer", steer_id="s-1", actor="ana", text="use decimals"))
        while (await runner.directives()).steers:
            pass
        stop = await command(api, task["id"], {"kind": "interrupt", "turn_no": 1})
        assert stop.json()["ok"] is True
        assert (await next_turn(runner)).model_dump() == {"kind": "interrupt", "turn_no": 1}
        assert (await command(api, task["id"], {"kind": "interrupt", "turn_no": 2})).json()["error"] == "not_running"


async def test_configure_bumps_the_settings_rev_the_runner_is_pushed(api_pool, gateway, database, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with live_world(api_pool, gateway, database) as (_, url), linked(url, task["id"]) as runner:
        assert (await runner.directives()).settings.rev == 0
        assert (await command(api, task["id"], {"kind": "configure", "mode": "plan"})).status_code == 202
        while (pushed := await runner.directives()).settings.rev == 0:
            pass
        assert (pushed.settings.rev, pushed.settings.settings.mode) == (1, "plan")
        same = await command(api, task["id"], {"kind": "configure", "mode": "plan"})
        assert same.status_code == 202
    assert await admin.fetchval("SELECT settings_rev FROM task") == 1, "configuring what is already set changes nothing"


# --------------------------------------------------------------------------- the session socket (aidlc.session.v1)


@asynccontextmanager
async def both_served(api_pool, gateway, database):
    """Ingest and the public API on real sockets, sharing one LISTENing hub, like one dispatch-api replica."""
    deps = Deps(LiveStore(api_pool), Hub(), PUBLIC, gateway)
    async with listening(deps.hub, database["api"]), serving(build_ingest_app(deps)) as ingest_url, \
            serving(build_public_app(deps)) as public_url:
        yield deps, ingest_url, public_url


class Client:
    """A session-protocol client: one socket on one task."""

    def __init__(self, ws) -> None:
        self.ws = ws

    @classmethod
    async def open(cls, url: str, *, headers: dict[str, str] | None = None, ticket: str | None = None,
                   subprotocols: tuple[str, ...] = (PROTOCOL,)) -> Client:
        ws = await websockets.connect(url, additional_headers=headers or {}, subprotocols=list(subprotocols) or None,
                                      open_timeout=5)
        client = cls(ws)
        if ticket is not None:
            await client.send({"type": "auth", "ticket": ticket})
        return client

    async def send(self, frame: dict) -> None:
        await self.ws.send(json.dumps(frame))

    async def frame(self, timeout: float = 5.0) -> dict:
        return json.loads(await asyncio.wait_for(self.ws.recv(), timeout))

    async def until(self, type_: str, timeout: float = 5.0) -> tuple[dict, list[dict]]:
        """The next frame of `type_`, and every frame before it."""
        seen = []
        while (f := await self.frame(timeout))["type"] != type_:
            seen.append(f)
        return f, seen

    async def subscribe(self, after: int | None = None) -> tuple[dict, list[dict], dict]:
        """snapshot, the replayed events, synced."""
        await self.send({"type": "subscribe", "after": after, "client_id": "tab-1"})
        snapshot = await self.frame()
        assert snapshot["type"] == "snapshot", snapshot
        synced, between = await self.until("synced")
        return snapshot["snapshot"], between, synced

    async def command(self, cmd: dict, command_id: str) -> dict:
        await self.send({"type": "command", "id": command_id, "cmd": cmd})
        receipt, _ = await self.until("receipt")
        return receipt

    async def closed(self, timeout: float = 5.0) -> int:
        with contextlib.suppress(websockets.ConnectionClosed):
            while True:
                await asyncio.wait_for(self.ws.recv(), timeout)
        return self.ws.close_code

    async def close(self) -> None:
        await self.ws.close()


def live_url(public_url: str, task_id: str) -> str:
    return f"{public_url}/v1/tasks/{task_id}/live"


async def test_a_ticket_is_minted_for_a_reader_and_works_once(api_pool, gateway, database, api):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        minted = await api.post(f"/v1/tasks/{task['id']}/live", json={"client_id": "tab-1"}, headers={**ACME, **ANA})
        assert minted.status_code == 201
        body = minted.json()
        assert body["url"] == f"ws://api/v1/tasks/{task['id']}/live" and body["expires_in_s"] == 60
        first = await Client.open(live_url(public, task["id"]), ticket=body["ticket"])
        snapshot, _, _ = await first.subscribe()
        assert snapshot["driver"] == {"actor": None, "until": None, "you": "watcher"}
        await first.close()
        reused = await Client.open(live_url(public, task["id"]), ticket=body["ticket"])
        assert await reused.closed() == 4401
        other = await new_task(api, key="other")
        ticket = (await api.post(f"/v1/tasks/{other['id']}/live", headers=ACME)).json()["ticket"]
        elsewhere = await Client.open(live_url(public, task["id"]), ticket=ticket)
        assert await elsewhere.closed() == 4401, "a ticket opens only its own task"
        garbage = await Client.open(live_url(public, task["id"]), ticket="nope")
        assert await garbage.closed() == 4401


async def test_the_socket_needs_the_subprotocol_a_credential_and_the_tenants_task(api_pool, gateway, database, api):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        url = live_url(public, task["id"])
        for offered in (("other.v1",), ()):
            wrong = await Client.open(url, headers=ACME, subprotocols=offered)
            assert await wrong.closed() == 4400
        bad_token = await Client.open(url, headers={"Authorization": "Bearer nope"})
        assert await bad_token.closed() == 4401
        foreign = await Client.open(url, headers={"Authorization": "Bearer globex-token"})
        assert await foreign.closed() == 4404
        bearer = await Client.open(url, headers={**ACME, **ANA})
        assert bearer.ws.subprotocol == PROTOCOL
        snapshot, _, _ = await bearer.subscribe()
        assert snapshot["task"]["id"] == task["id"]
        await bearer.close()


async def test_subscribe_gives_a_snapshot_replays_after_the_cursor_then_synced(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with both_served(api_pool, gateway, database) as (deps, ingest_url, public), \
            linked(ingest_url, task["id"]) as runner:
        await runner.directives()
        await runner.events(event(0, "turn.started"), event(1, "agent.text", stream="m:1", offset=0, text="hel"),
                            event(2, "request.opened", request_id="r-1", **PERMISSION))
        client = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        snapshot, replayed, synced = await client.subscribe()
        assert [e["event"] for e in replayed] == ["turn.started", "agent.text", "request.opened"]
        ids = [e["id"] for e in replayed]
        assert synced == {"type": "synced", "high_water": ids[-1]} and snapshot["high_water"] == ids[-1]
        assert (snapshot["attempt"], snapshot["running_turn"], snapshot["queued_turns"]) == (1, 1, [])
        assert (snapshot["settings"], snapshot["settings_rev"], snapshot["settings_applied_rev"]) == (
            {"mode": "ask", "model": None}, 0, -1)
        assert snapshot["caps"]["steer"] is True and snapshot["task"]["needs"] == "answer"
        [request] = snapshot["requests"]
        assert (request["request_id"], request["fate"], [o["option_id"] for o in request["options"]]) == (
            "r-1", "pending", ["ok1", "okA", "no1"])
        assert (request["tool_kind"], request["rule_prefix"]) == ("edit", "app.py"), "what an allow always stores"
        await client.close()
        resumed = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        _, replayed, _ = await resumed.subscribe(after=ids[0])
        assert [e["id"] for e in replayed] == ids[1:]
        await runner.events(event(3, "agent.text", stream="m:1", offset=3, text="lo", final=True))
        live_event, _ = await resumed.until("event")
        assert (live_event["event"], live_event["data"]["text"]) == ("agent.text", "lo")
        await resumed.close()


async def test_a_client_too_far_behind_gets_the_snapshot_and_lagged(api_pool, gateway, database, api, rec, monkeypatch):
    monkeypatch.setattr(live, "REPLAY_MAX", 2)
    task = await new_task(api)
    await bound(rec, task["id"])
    async with both_served(api_pool, gateway, database) as (_, ingest_url, public), linked(ingest_url, task["id"]) as runner:
        await runner.directives()
        await runner.events(*(event(i, "agent.message", text=str(i)) for i in range(3)))
        client = await Client.open(live_url(public, task["id"]), headers=ACME)
        await client.send({"type": "subscribe", "after": None, "client_id": "tab-1"})
        assert (await client.frame())["type"] == "snapshot"
        assert (await client.frame())["code"] == "lagged"
        synced = await client.frame()
        assert synced["type"] == "synced" and synced["high_water"] > 0
        await client.close()


async def test_a_delta_reaches_a_subscribed_client_and_is_not_replayed(api_pool, gateway, database, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    async with both_served(api_pool, gateway, database) as (_, ingest_url, public), linked(ingest_url, task["id"]) as runner:
        await runner.directives()
        client = await Client.open(live_url(public, task["id"]), headers=ACME)
        await client.subscribe()
        await runner.send(Delta(turn_no=1, stream="m:1", kind="text", offset=0, text="I'll add"))
        delta, _ = await client.until("delta")
        assert delta == {"type": "delta", "attempt": 1, "turn_no": 1, "stream": "m:1", "kind": "text", "offset": 0,
                         "text": "I'll add"}
        await client.close()
        again = await Client.open(live_url(public, task["id"]), headers=ACME)
        _, replayed, _ = await again.subscribe()
        assert replayed == []
        await again.close()


async def test_commands_over_the_socket_are_receipted_once_and_need_a_subscription(api_pool, gateway, database, api, admin):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        client = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        await client.send({"type": "command", "id": "c-0", "cmd": {"kind": "send", "text": "early"}})
        assert (await client.frame())["code"] == "not_subscribed"
        await client.send({"type": "ping"})
        assert (await client.frame()) == {"type": "pong"}
        await client.send({"type": "subscribe", "client_id": ""})
        assert (await client.frame())["code"] == "bad_frame"
        await client.subscribe()
        first = await client.command({"kind": "send", "text": "add refunds"}, "c-1")
        assert (first["ok"], first["turn_no"]) == (True, 2)
        assert await client.command({"kind": "send", "text": "add refunds"}, "c-1") == first
        assert await admin.fetchval("SELECT count(*) FROM turn WHERE task_id = $1", task["id"]) == 2
        assert await admin.fetchval("SELECT client_id FROM live_command") == "tab-1"
        await client.close()


async def test_a_command_id_equal_to_a_turn_key_is_still_a_new_turn(api_pool, gateway, database, api, admin):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        client = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        await client.subscribe()
        receipt = await client.command({"kind": "send", "text": "two"}, "turn-1")
        assert (receipt["ok"], receipt["turn_no"]) == (True, 2)
        await client.close()
    assert await admin.fetchval("SELECT count(*) FROM turn WHERE task_id = $1", task["id"]) == 2


async def test_a_command_id_resent_by_another_person_is_refused_not_answered_with_their_receipt(api, admin):
    task = await new_task(api)
    assert (await command(api, task["id"], {"kind": "send", "text": "mine"}, ANA, command_id="c-1")).status_code == 202
    stolen = await command(api, task["id"], {"kind": "send", "text": "mine"}, BEN, command_id="c-1")
    assert stolen.status_code == 409 and stolen.json()["error"] == "id_taken"
    assert stolen.json()["receipt"]["turn_no"] is None
    assert await admin.fetchval("SELECT count(*) FROM live_command") == 1


async def test_a_server_failure_on_a_command_is_an_error_frame_and_the_socket_stays_open(api_pool, gateway, database, api,
                                                                                         monkeypatch):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (deps, _ingest, public):
        client = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        await client.subscribe()

        async def broken(*_args, **_kwargs):
            raise RuntimeError("the database went away")

        monkeypatch.setattr(deps.store, "submit", broken)
        await client.send({"type": "command", "id": "c-1", "cmd": {"kind": "send", "text": "x"}})
        error, _ = await client.until("error")
        assert error["code"] == "internal"
        await client.send({"type": "ping"})
        assert (await client.until("pong"))[0] == {"type": "pong"}
        await client.close()


async def test_only_the_drivers_socket_renews_the_lease(api_pool, gateway, database, api, monkeypatch):
    monkeypatch.setattr(live, "LEASE_RENEW_S", 0.05)
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (deps, _ingest, public):
        renewed: list[str] = []
        renew = deps.store.renew_driver

        async def spy(task_id: str, actor: str) -> None:
            renewed.append(actor)
            await renew(task_id, actor)

        monkeypatch.setattr(deps.store, "renew_driver", spy)
        ana = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        ben = await Client.open(live_url(public, task["id"]), headers={**ACME, **BEN})
        await ana.subscribe()
        await ben.subscribe()
        assert (await ana.command({"kind": "send", "text": "one"}, "a-1"))["ok"]
        await ana.until("control")
        await asyncio.sleep(0.5)
        assert "ana" in renewed and "ben" not in renewed
        await ana.close()
        await ben.close()


async def test_take_control_sends_a_control_frame_to_the_old_driver(api_pool, gateway, database, api):
    task = await new_task(api)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        ana = await Client.open(live_url(public, task["id"]), headers={**ACME, **ANA})
        ben = await Client.open(live_url(public, task["id"]), headers={**ACME, **BEN})
        await ana.subscribe()
        await ben.subscribe()
        assert (await ana.command({"kind": "send", "text": "one"}, "a-1"))["ok"]
        control, _ = await ana.until("control")
        assert control["driver"]["actor"] == "ana" and control["driver"]["you"] == "driver"
        assert (await ben.command({"kind": "send", "text": "two"}, "b-1"))["error"] == "not_driver"
        assert (await ben.command({"kind": "take_control"}, "b-2"))["ok"]
        control, _ = await ana.until("control")
        assert control["driver"]["actor"] == "ben" and control["driver"]["you"] == "watcher"
        await ana.close()
        await ben.close()


async def test_a_teammate_may_watch_a_subscription_task_but_not_drive_it(api_pool, gateway, database, api, admin):
    task = await sub_task(api, admin)
    async with both_served(api_pool, gateway, database) as (_, _ingest, public):
        mate = await Client.open(live_url(public, task["id"]), headers={**ACME, **MATE})
        snapshot, _, _ = await mate.subscribe()
        assert snapshot["driver"]["you"] == "watcher"
        assert (await mate.command({"kind": "send", "text": "x"}, "m-1"))["error"] == "not_owner"
        await mate.close()


# --------------------------------------------------------------------------- the terminal follows the driver


class _DrivenAttachStore:
    """attach's store for one gateway task whose driver lease ben holds."""

    def __init__(self, driver: str = "ben") -> None:
        self.lease = DriverLease(driver, datetime.now(UTC) + timedelta(seconds=30))
        self.audits: list[tuple] = []

    async def redeem(self, ticket: str) -> Ticket:
        return Ticket("t1", "acme", "ana", "control", False)

    async def live_attempt(self, task_id: str) -> tuple[int, str]:
        return 1, "sb-1"

    async def task_spec(self, task_id: str) -> TaskSpec:
        return TaskSpec(key="k", repo={"name": "demo"}, instruction="go", interactive=True)

    async def tenant_allows_control(self, tenant_id: str) -> bool:
        return True

    async def driver_lease(self, task_id: str) -> DriverLease:
        return self.lease

    async def audit(self, task_id, attempt_no, actor, mode, action, detail=None) -> None:
        self.audits.append((actor, action, detail))


async def test_attach_refuses_terminal_control_while_another_person_drives():
    store = _DrivenAttachStore()
    sent = await websocket_session(build_attach_app(AttachDeps(store, upstream=None, evictions=Evictions())),
                                   json.dumps({"type": "auth", "ticket": "t"}))
    assert sent[-1]["type"] == "websocket.close" and sent[-1]["code"] == 4403
    assert store.audits == [("ana", "denied", {"why": "not_driver"})]


async def test_a_driver_change_evicts_only_the_old_holders_terminal_controller():
    evictions = Evictions()
    with evictions.watch("t1", "c-ana", "ana") as ana, evictions.watch("t1", "c-ben", "ben") as ben, \
            evictions.watch("t1", "c-view", None) as viewer, evictions.watch("t2", "c-ana2", "ana") as elsewhere:
        await driver_changed(_DrivenAttachStore("ben"), evictions, "t1")
        assert (ana.is_set(), ben.is_set(), viewer.is_set(), elsewhere.is_set()) == (True, False, False, False)


class _ControlAttachStore(_DrivenAttachStore):
    """ana drives and holds a control ticket; the terminal lease is free."""

    def __init__(self) -> None:
        super().__init__(driver="ana")

    async def take_lease(self, task_id, conn_id, actor, takeover) -> tuple[bool, None]:
        return True, None

    async def release_lease(self, task_id, conn_id) -> None:
        pass

    async def pty_session(self, task_id, attempt_no) -> str:
        return "pty-1"


class _SlowUpstream:
    """Finding the PTY takes a round trip, during which ben takes control and attach hears driver_lease."""

    headers: dict = {}

    def __init__(self, store: _ControlAttachStore, evictions: Evictions) -> None:
        self.store, self.evictions = store, evictions

    async def alive(self, sandbox_id: str, pty_id: str) -> bool:
        self.store.lease = DriverLease("ben", datetime.now(UTC) + timedelta(seconds=30))
        await driver_changed(self.store, self.evictions, "t1")
        return True

    def ws_url(self, sandbox_id: str, pty_id: str, viewer: bool) -> str:
        return "ws://127.0.0.1:9/pty"


async def test_a_driver_change_while_the_terminal_attaches_evicts_the_new_controller():
    store, evictions = _ControlAttachStore(), Evictions()
    app = build_attach_app(AttachDeps(store, upstream=_SlowUpstream(store, evictions), evictions=evictions))
    sent = await websocket_session(app, json.dumps({"type": "auth", "ticket": "t"}))
    assert sent[-1]["type"] == "websocket.close" and sent[-1]["code"] == 4410
    assert [a[1] for a in store.audits] == ["attached", "evicted", "detached"]


async def test_a_listen_reconnect_re_evaluates_every_watched_terminal():
    evictions = Evictions()
    _, on_connect = listen_handlers(_DrivenAttachStore("ben"), evictions)
    with evictions.watch("t1", "c-ana", "ana") as ana, evictions.watch("t1", "c-ben", "ben") as ben:
        on_connect()  # driver_lease NOTIFYs sent while LISTEN was down are lost
        await asyncio.sleep(0.05)
        assert (ana.is_set(), ben.is_set()) == (True, False)


async def test_attach_reads_the_driver_lease(api, admin, attach_pool):
    task = await new_task(api)
    store = AttachStore(attach_pool)
    assert await store.driver_lease(task["id"]) is None
    await admin.execute("INSERT INTO driver_lease (task_id, actor, lease_until) VALUES ($1, 'ana', now() + interval '30 s')",
                        task["id"])
    assert (await store.driver_lease(task["id"])).actor == "ana"


async def test_a_busy_link_still_notices_its_attempt_ended(link_url, api, rec, monkeypatch):
    monkeypatch.setattr(live, "LINK_CHECK_S", 0.3)
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    async with linked(link_url, task["id"]) as runner:
        await runner.directives()
        await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
        sent = 0
        with contextlib.suppress(websockets.ConnectionClosed):
            while sent < 60:
                await runner.send(Delta(turn_no=1, stream="m:1", kind="text", offset=sent, text="x"))
                sent += 1
                await asyncio.sleep(0.05)
        assert sent < 60, "the link closed while deltas kept coming"
        assert await runner.closed() == LINK_GONE
