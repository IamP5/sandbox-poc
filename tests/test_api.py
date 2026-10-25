"""The public API (:8080) and sandbox ingest (:8081), driven over ASGI against a real Postgres.
Rows the reconciler would write go through ReconcilerStore on the reconciler role."""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import asyncpg
import httpx
import pytest
from test_cp_pg import token_header

from aidlc.contracts import AgentKind, AgentSpec, AuthMode, ExitCode, GatewayHealth, OutcomeDigest, Wire
from aidlc.dispatch.api import Deps, Hub, build_ingest_app, build_public_app
from aidlc.dispatch.attach import AttachDeps, Evictions, build_attach_app
from aidlc.dispatch.domain import AttemptRef, CloseReason, Outcome, OutcomeKind, TaskPhase, TaskSpec
from aidlc.dispatch.store import ApiStore, AttachStore, ReconcilerStore, Ticket, create_pool
from aidlc.grant import AttemptGrant, new_keypair, sign

pytest_plugins = ["test_cp_pg"]
PRIVATE, PUBLIC = new_keypair()
OTHER_PRIVATE, _ = new_keypair()
ACME = token_header("acme")
GLOBEX = token_header("globex")
SHA = "a" * 40


def run_body(*keys: str, agent: str | dict = "stub", interactive: bool = True, **task_fields) -> dict:
    return {
        "labels": {"aidlc.intent": "261025-checkout"},
        "tasks": [
            {"key": k, "repo": {"name": "demo", "base_ref": "main"}, "instruction": f"build {k}",
             "agent": agent if isinstance(agent, dict) else {"kind": agent}, "interactive": interactive, **task_fields}
            for k in keys
        ],
    }


class Gateway:
    def __init__(self) -> None:
        self.health = GatewayHealth(ok=True)

    async def __call__(self) -> GatewayHealth:
        return self.health


@pytest.fixture
def gateway() -> Gateway:
    return Gateway()


@pytest.fixture
def deps(api_pool, gateway) -> Deps:
    return Deps(ApiStore(api_pool), Hub(), PUBLIC, gateway, poll_wait_s=0.2)


@pytest.fixture
async def api(deps):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=build_public_app(deps)), base_url="http://api") as client:
        yield client


@pytest.fixture
async def ingest(deps):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=build_ingest_app(deps)), base_url="http://ingest") as client:
        yield client


@pytest.fixture
def rec(reconciler_pool) -> ReconcilerStore:
    return ReconcilerStore(reconciler_pool)


@pytest.fixture
async def admin(clean):
    conn = await asyncpg.connect(clean["admin"])
    yield conn
    await conn.close()


def grant(task_id: str, attempt_no: int = 1, *, sandbox_id: str = "sb-1", exp_in: int = 600, key: bytes = PRIVATE) -> dict[str, str]:
    g = AttemptGrant(task_id=task_id, attempt_no=attempt_no, sandbox_id=sandbox_id, tenant="acme", agent=AgentKind.STUB,
                     max_budget_usd=5, exp=int(time.time()) + exp_in)
    return {"Authorization": f"Bearer {sign(g, key)}"}


async def create(api, key: str = "intent:codegen:rev3", payload: dict | None = None, headers=ACME) -> httpx.Response:
    return await api.post("/v1/runs", json=payload if payload is not None else run_body("orders", "payments"), headers={**headers, "Idempotency-Key": key})


async def new_task(api, *, interactive: bool = True, headers=ACME, key: str = "orders", idem: str | None = None) -> dict:
    response = await create(api, idem or f"run-{time.monotonic_ns()}", run_body(key, interactive=interactive), headers)
    assert response.status_code == 201, response.text
    return response.json()["tasks"][0]


async def bound(rec: ReconcilerStore, task_id: str, attempt_no: int = 1, sandbox_id: str = "sb-1", start_sha: str | None = None) -> AttemptRef:
    ref = AttemptRef(task_id, attempt_no)
    await rec.insert_attempt(ref, start_sha)
    assert await rec.bind(ref, sandbox_id)
    return ref


def turn_report(turn_no: int = 1, status: str = "succeeded", summary: str = "did it", **extra) -> dict:
    return {"turn_no": turn_no, "status": status, "summary": summary, "patch": "diff --git a/x b/x", "base_sha": SHA,
            "files_changed": 1, **extra}


def base(task_id: str, attempt_no: int = 1) -> str:
    return f"/internal/v1/attempts/{task_id}/{attempt_no}"


async def get_task(api, task_id: str, headers=ACME) -> dict:
    response = await api.get(f"/v1/tasks/{task_id}", headers=headers)
    assert response.status_code == 200, response.text
    return response.json()


async def run_turn_1(ingest, task_id: str, status: str = "succeeded") -> None:
    first = await ingest.get(base(task_id) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task_id))
    assert first.json()["kind"] == "run"
    put = await ingest.put(base(task_id) + "/turns/1/report", json=turn_report(1, status), headers=grant(task_id))
    assert put.status_code == 204


# --------------------------------------------------------------------------- create run


async def test_create_replay_and_conflict(api):
    first = await create(api)
    assert first.status_code == 201
    run = first.json()
    assert run["state"] == "running" and run["labels"] == {"aidlc.intent": "261025-checkout"}
    assert [(t["key"], t["state"], t["attempt"], t["interactive"], t["result"], t["branch"]) for t in run["tasks"]] == [
        ("orders", "queued", None, True, None, None), ("payments", "queued", None, True, None, None)]
    assert all(len(t["id"]) == 26 and t["id"] == t["id"].lower() for t in run["tasks"])

    replay = await create(api)
    assert replay.status_code == 200
    assert replay.json()["id"] == run["id"] and [t["id"] for t in replay.json()["tasks"]] == [t["id"] for t in run["tasks"]]

    reordered = {k: v for k, v in reversed(list(run_body("orders", "payments").items()))}
    assert (await create(api, payload=reordered)).status_code == 200

    changed = await create(api, payload=run_body("orders", "payments", "shipping"))
    assert changed.status_code == 422

    other_tenant = await create(api, headers=GLOBEX)
    assert other_tenant.status_code == 201 and other_tenant.json()["id"] != run["id"]


async def test_concurrent_duplicate_creates_make_one_run(api):
    responses = await asyncio.gather(*(create(api, key="same") for _ in range(6)))
    assert sorted(r.status_code for r in responses) == [200] * 5 + [201]
    assert len({r.json()["id"] for r in responses}) == 1


async def test_auth_and_idempotency_key_are_required(api):
    assert (await api.post("/v1/runs", json=run_body("a"), headers={"Idempotency-Key": "k"})).status_code == 401
    assert (await api.post("/v1/runs", json=run_body("a"), headers={"Authorization": "Bearer nope", "Idempotency-Key": "k"})).status_code == 401
    assert (await api.post("/v1/runs", json=run_body("a"), headers={"Authorization": "Basic abc", "Idempotency-Key": "k"})).status_code == 401
    assert (await api.post("/v1/runs", json=run_body("a"), headers=ACME)).status_code == 400
    assert (await api.post("/v1/runs", json=run_body("a"), headers={**ACME, "Idempotency-Key": "x" * 201})).status_code == 400


@pytest.mark.parametrize("payload", [
    {"tasks": "nope"},
    {"tasks": []},
    {},
    {"tasks": [{"key": "Bad Key", "repo": {"name": "demo"}, "instruction": "x"}]},
    {"tasks": [{"key": "a", "repo": {"name": "demo"}, "instruction": ""}]},
    {"tasks": [{"key": "a", "repo": {"name": "../etc"}, "instruction": "x"}]},
    {"tasks": [{"key": "a", "repo": {"name": "demo"}, "instruction": "x", "agent": {"kind": "gpt9"}}]},
    {"tasks": [{"key": "a", "repo": {"name": "demo"}, "instruction": "x", "limits": {"session_timeout_s": 5}}]},
    {"tasks": [{"key": "a", "repo": {"name": "demo"}, "instruction": "x"}], "surprise": 1},
    run_body("a", "a"),
])
async def test_invalid_bodies_are_422(api, payload):
    assert (await create(api, payload=payload)).status_code == 422


async def test_malformed_json_is_422(api):
    response = await api.post("/v1/runs", content=b"{not json", headers={**ACME, "Idempotency-Key": "k", "Content-Type": "application/json"})
    assert response.status_code == 422


async def test_a_rejected_create_leaves_nothing_behind_for_the_key(api, gateway):
    gateway.health = GatewayHealth(ok=True)
    bad = await create(api, key="k", payload=run_body("a", agent="claude_code"))
    assert bad.status_code == 422
    gateway.health = GatewayHealth(ok=True, upstreams={Wire.ANTHROPIC_MESSAGES: True})
    assert (await create(api, key="k", payload=run_body("a", agent="claude_code"))).status_code == 201


# --------------------------------------------------------------------------- agent gate

KIRO_KEY = GatewayHealth(ok=True, vendor_keys={AgentKind.KIRO: True})
ANTHROPIC = GatewayHealth(ok=True, upstreams={Wire.ANTHROPIC_MESSAGES: True})
OPENAI = GatewayHealth(ok=True, upstreams={Wire.OPENAI_RESPONSES: True})
NOTHING = GatewayHealth(ok=False)


@pytest.mark.parametrize(("agent", "health", "tenant", "status"), [
    ("stub", NOTHING, "acme", 201),
    ("stub", NOTHING, "globex", 201),
    ("claude_code", ANTHROPIC, "acme", 201),
    ("claude_code", NOTHING, "acme", 422),
    ("claude_code", OPENAI, "acme", 422),
    ("copilot", ANTHROPIC, "globex", 201),
    ("copilot", OPENAI, "acme", 422),
    ("codex", OPENAI, "acme", 201),
    ("codex", ANTHROPIC, "acme", 422),
    ("codex", NOTHING, "acme", 422),
    ("kiro", KIRO_KEY, "acme", 201),
    ("kiro", KIRO_KEY, "globex", 422),
    ("kiro", GatewayHealth(ok=True), "acme", 422),
    ("kiro", ANTHROPIC, "acme", 422),
])
async def test_agent_availability_gate(api, gateway, agent, health, tenant, status):
    gateway.health = health
    response = await create(api, key="k", payload=run_body("a", agent=agent), headers={"acme": ACME, "globex": GLOBEX}[tenant])
    assert response.status_code == status
    if status == 422:
        assert response.json()["error"] == "agent_unavailable" and agent in response.json()["detail"]


async def test_one_unavailable_agent_rejects_the_whole_run(api, gateway):
    gateway.health = ANTHROPIC
    payload = {"tasks": [run_body("a")["tasks"][0], run_body("b", agent="codex")["tasks"][0]]}
    assert (await create(api, payload=payload)).status_code == 422


async def test_session_timeout_above_the_tenant_limit_is_422(api, admin):
    limit = await admin.fetchval("SELECT max_timeout_s FROM tenant WHERE id = 'acme'")
    over = await create(api, key="over", payload=run_body("a", limits={"session_timeout_s": limit + 1}))
    assert over.status_code == 422 and str(limit) in over.text
    at_limit = await create(api, key="at", payload=run_body("a", limits={"session_timeout_s": limit}))
    assert at_limit.status_code == 201


# --------------------------------------------------------------------------- reads


async def test_reads_are_tenant_scoped(api):
    run = (await create(api)).json()
    task_id = run["tasks"][0]["id"]
    assert (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).status_code == 200
    assert (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).status_code == 200
    for method, path, kwargs in [
        ("GET", f"/v1/runs/{run['id']}", {}),
        ("GET", f"/v1/tasks/{task_id}", {}),
        ("GET", f"/v1/tasks/{task_id}/patch", {}),
        ("GET", f"/v1/tasks/{task_id}/events", {}),
        ("GET", f"/v1/runs/{run['id']}/events", {}),
        ("POST", f"/v1/tasks/{task_id}/turns", {"json": {"instruction": "x"}, "headers": {"Idempotency-Key": "k"}}),
        ("POST", f"/v1/tasks/{task_id}/close", {}),
        ("POST", f"/v1/tasks/{task_id}/cancel", {}),
        ("POST", f"/v1/runs/{run['id']}/cancel", {}),
        ("POST", f"/v1/tasks/{task_id}/terminal", {"json": {}}),
    ]:
        headers = {**GLOBEX, **kwargs.pop("headers", {})}
        response = await api.request(method, path, headers=headers, **kwargs)
        assert response.status_code == 404, (method, path, response.status_code)
    assert not (await get_task(api, task_id))["cancelling"]


async def test_reads_require_auth(api):
    task = await new_task(api)
    assert (await api.get(f"/v1/tasks/{task['id']}")).status_code == 401
    assert (await api.get(f"/v1/tasks/{task['id']}", headers={"Authorization": "Bearer bad"})).status_code == 401


async def test_unknown_ids_are_404(api):
    assert (await api.get("/v1/tasks/nope", headers=ACME)).status_code == 404
    assert (await api.get("/v1/runs/nope", headers=ACME)).status_code == 404


async def test_task_view_for_a_fresh_interactive_task(api):
    task = await new_task(api)
    assert task["interactive"] is True and task["state"] == "queued" and task["attempt"] is None
    assert task["cancelling"] is False and task["closing"] is False and task["finished_at"] is None
    assert [(t["turn_no"], t["actor"], t["state"], t["published_sha"]) for t in task["turns"]] == [(1, "app", "pending", None)]
    assert task["caps"] == {"follow_up": True, "terminal": False}
    assert task["terminal"] == {"available": False, "controller": None}
    assert task["branch"] is None and task["result"] is None


async def test_batch_task_has_no_follow_up_cap(api):
    task = await new_task(api, interactive=False)
    assert task["interactive"] is False and task["caps"]["follow_up"] is False


async def test_terminal_cap_appears_once_an_attempt_is_bound(api, rec):
    task = await new_task(api)
    ref = AttemptRef(task["id"], 1)
    await rec.insert_attempt(ref, None)
    view = await get_task(api, task["id"])
    assert view["attempt"] == 1 and view["caps"]["terminal"] is False and view["terminal"]["available"] is False
    await rec.bind(ref, "sb-1")
    view = await get_task(api, task["id"])
    assert view["caps"]["terminal"] is True and view["terminal"]["available"] is True
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    assert (await get_task(api, task["id"]))["caps"]["terminal"] is False


async def test_branch_appears_when_a_turn_is_published(api, rec, ingest):
    task = await new_task(api)
    await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    view = await get_task(api, task["id"])
    assert view["branch"] is None
    assert [(t["state"], t["summary"]) for t in view["turns"]] == [("succeeded", "did it")]
    await rec.set_turn_published(task["id"], 1, "1" * 40)
    view = await get_task(api, task["id"])
    assert view["branch"] == {"name": f"aidlc/{task['id']}", "head_sha": "1" * 40}
    assert view["turns"][0]["published_sha"] == "1" * 40


async def test_succeeded_task_exposes_a_result(api, rec, ingest):
    task = await new_task(api, interactive=False)
    await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    await rec.set_turn_published(task["id"], 1, "1" * 40)
    await rec.set_task_phase(task["id"], TaskPhase.SUCCEEDED, "")
    view = await get_task(api, task["id"])
    assert view["state"] == "succeeded" and view["finished_at"] is not None
    assert view["result"] == {"branch": f"aidlc/{task['id']}", "head_sha": "1" * 40, "summary": "did it", "verification_passed": None}
    assert view["caps"] == {"follow_up": False, "terminal": False}


async def test_run_state_is_derived_from_its_tasks(api, rec):
    run = (await create(api)).json()
    a, b = (t["id"] for t in run["tasks"])
    await rec.set_task_phase(a, TaskPhase.SUCCEEDED, "")
    assert (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).json()["state"] == "running"
    await rec.set_task_phase(b, TaskPhase.FAILED, "boom")
    assert (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).json()["state"] == "partial"


async def test_patch_is_served_as_text(api, rec, ingest):
    task = await new_task(api)
    assert (await api.get(f"/v1/tasks/{task['id']}/patch", headers=ACME)).status_code == 404
    await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    response = await api.get(f"/v1/tasks/{task['id']}/patch", headers=ACME)
    assert response.status_code == 200 and response.text == "diff --git a/x b/x"


async def test_healthz(api, ingest):
    assert (await api.get("/healthz")).json() == {"ok": True}
    assert (await ingest.get("/healthz")).json() == {"ok": True}


# --------------------------------------------------------------------------- follow-up turns


async def test_follow_up_turn_is_accepted_and_replays(api):
    task = await new_task(api)
    payload = {"instruction": "now add tests"}
    first = await api.post(f"/v1/tasks/{task['id']}/turns", json=payload, headers={**ACME, "Idempotency-Key": "t2", "X-Actor": "ana"})
    assert first.status_code == 202
    assert first.json()["turn_no"] == 2
    assert [(t["turn_no"], t["actor"]) for t in first.json()["task"]["turns"]] == [(1, "app"), (2, "ana")]
    replay = await api.post(f"/v1/tasks/{task['id']}/turns", json=payload, headers={**ACME, "Idempotency-Key": "t2"})
    assert replay.status_code == 202 and replay.json()["turn_no"] == 2
    assert len((await get_task(api, task["id"]))["turns"]) == 2
    third = await api.post(f"/v1/tasks/{task['id']}/turns", json=payload, headers={**ACME, "Idempotency-Key": "t3"})
    assert third.json()["turn_no"] == 3


async def test_follow_up_validation_and_auth(api):
    task = await new_task(api)
    url = f"/v1/tasks/{task['id']}/turns"
    assert (await api.post(url, json={"instruction": "x"})).status_code == 401
    assert (await api.post(url, json={"instruction": "x"}, headers=ACME)).status_code == 400
    key = {**ACME, "Idempotency-Key": "k"}
    assert (await api.post(url, json={"instruction": ""}, headers=key)).status_code == 422
    assert (await api.post(url, json={"instruction": "x", "actor": "eve"}, headers=key)).status_code == 422  # X-Actor names the person
    assert (await api.post(url, json={"instruction": "x", "extra": 1}, headers=key)).status_code == 422
    assert (await api.post("/v1/tasks/nope/turns", json={"instruction": "x"}, headers=key)).status_code == 404


async def test_follow_up_on_a_batch_task_is_409(api):
    task = await new_task(api, interactive=False)
    response = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "x"}, headers={**ACME, "Idempotency-Key": "k"})
    assert response.status_code == 409


async def test_follow_up_after_close_is_409(api):
    task = await new_task(api)
    assert (await api.post(f"/v1/tasks/{task['id']}/close", headers=ACME)).status_code == 202
    response = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "x"}, headers={**ACME, "Idempotency-Key": "k"})
    assert response.status_code == 409


async def test_follow_up_after_cancel_or_terminal_is_409(api, rec):
    cancelled = await new_task(api, key="a")
    await api.post(f"/v1/tasks/{cancelled['id']}/cancel", headers=ACME)
    finished = await new_task(api, key="b")
    await rec.set_task_phase(finished["id"], TaskPhase.SUCCEEDED, "")
    for task in (cancelled, finished):
        response = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "x"}, headers={**ACME, "Idempotency-Key": "k"})
        assert response.status_code == 409


async def test_follow_up_after_the_runner_was_told_to_close_is_409(api, rec):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    await rec.request_close(ref, CloseReason.DEADLINE)
    response = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "x"}, headers={**ACME, "Idempotency-Key": "k"})
    assert response.status_code == 409


# --------------------------------------------------------------------------- close and cancel


async def test_close_is_202_then_follow_up_is_no_longer_offered(api):
    task = await new_task(api)
    response = await api.post(f"/v1/tasks/{task['id']}/close", headers=ACME)
    assert response.status_code == 202
    view = response.json()
    assert view["closing"] is True and view["caps"]["follow_up"] is False
    again = await api.post(f"/v1/tasks/{task['id']}/close", headers=ACME)
    assert again.status_code == 202 and again.json()["closing"] is True


async def test_close_on_a_terminal_task_is_200(api, rec):
    task = await new_task(api)
    await rec.set_task_phase(task["id"], TaskPhase.SUCCEEDED, "")
    response = await api.post(f"/v1/tasks/{task['id']}/close", headers=ACME)
    assert response.status_code == 200 and response.json()["state"] == "succeeded" and response.json()["closing"] is False


async def test_cancel_task_is_202_then_200_once_terminal(api, rec):
    task = await new_task(api)
    response = await api.post(f"/v1/tasks/{task['id']}/cancel", headers=ACME)
    assert response.status_code == 202
    assert response.json()["cancelling"] is True and response.json()["caps"]["follow_up"] is False
    await rec.set_task_phase(task["id"], TaskPhase.CANCELLED, "cancelled")
    done = await api.post(f"/v1/tasks/{task['id']}/cancel", headers=ACME)
    assert done.status_code == 200 and done.json()["state"] == "cancelled" and done.json()["cancelling"] is False


async def test_cancel_run_marks_every_open_task_and_is_200_when_all_are_terminal(api, rec):
    run = (await create(api)).json()
    response = await api.post(f"/v1/runs/{run['id']}/cancel", headers=ACME)
    assert response.status_code == 202
    assert all(t["cancelling"] for t in response.json()["tasks"])
    for t in run["tasks"]:
        await rec.set_task_phase(t["id"], TaskPhase.CANCELLED, "cancelled")
    done = await api.post(f"/v1/runs/{run['id']}/cancel", headers=ACME)
    assert done.status_code == 200 and done.json()["state"] == "cancelled"


async def test_cancel_run_leaves_finished_tasks_alone(api, rec):
    run = (await create(api)).json()
    a, b = (t["id"] for t in run["tasks"])
    await rec.set_task_phase(a, TaskPhase.SUCCEEDED, "")
    response = await api.post(f"/v1/runs/{run['id']}/cancel", headers=ACME)
    states = {t["id"]: (t["state"], t["cancelling"]) for t in response.json()["tasks"]}
    assert states == {a: ("succeeded", False), b: ("queued", True)}


# --------------------------------------------------------------------------- terminal tickets


async def test_terminal_needs_a_live_attempt(api, rec):
    task = await new_task(api)
    url = f"/v1/tasks/{task['id']}/terminal"
    assert (await api.post(url, json={}, headers=ACME)).status_code == 409
    ref = AttemptRef(task["id"], 1)
    await rec.insert_attempt(ref, None)
    assert (await api.post(url, json={}, headers=ACME)).status_code == 409  # not bound yet
    await rec.bind(ref, "sb-1")
    assert (await api.post(url, json={}, headers=ACME)).status_code == 201
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    assert (await api.post(url, json={}, headers=ACME)).status_code == 409


async def test_terminal_ticket_in_view_mode(api, rec, admin, clean):
    task = await new_task(api)
    await bound(rec, task["id"])
    response = await api.post(f"/v1/tasks/{task['id']}/terminal", json={}, headers={**ACME, "X-Actor": "ana"})
    assert response.status_code == 201
    body = response.json()
    assert body["mode"] == "view" and body["expires_in_s"] == 60 and body["url"].startswith("ws")
    ticket = body["ticket"]

    rows = await admin.fetch("SELECT * FROM attach_ticket")
    assert len(rows) == 1
    row = rows[0]
    assert row["ticket_sha256"] == hashlib.sha256(ticket.encode()).hexdigest()
    assert all(ticket not in str(v) for v in dict(row).values())
    assert (row["task_id"], row["tenant_id"], row["actor"], row["mode"], row["takeover"]) == (task["id"], "acme", "ana", "view", False)
    assert row["used_at"] is None

    pool = await create_pool(clean["attach"], min_size=1, max_size=1)
    try:
        redeemed = await AttachStore(pool).redeem(ticket)
    finally:
        await pool.close()
    assert redeemed is not None and (redeemed.task_id, redeemed.actor, redeemed.mode) == (task["id"], "ana", "view")


async def test_terminal_control_mode_and_takeover_are_recorded(api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    response = await api.post(f"/v1/tasks/{task['id']}/terminal", json={"mode": "control", "takeover": True}, headers=ACME)
    assert response.status_code == 201 and response.json()["mode"] == "control"
    row = await admin.fetchrow("SELECT mode, takeover FROM attach_ticket")
    assert (row["mode"], row["takeover"]) == ("control", True)


async def test_terminal_control_is_forbidden_for_a_view_only_tenant(api, rec, admin):
    task = await new_task(api, headers=GLOBEX)
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}/terminal"
    assert (await api.post(url, json={"mode": "control"}, headers=GLOBEX)).status_code == 403
    assert await admin.fetchval("SELECT count(*) FROM attach_ticket") == 0
    assert (await api.post(url, json={"mode": "view"}, headers=GLOBEX)).status_code == 201


async def test_terminal_request_validation(api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}/terminal"
    assert (await api.post(url, json={"mode": "root"}, headers=ACME)).status_code == 422
    assert (await api.post(url, json={"actor": "eve"}, headers=ACME)).status_code == 422  # X-Actor names the person
    assert (await api.post(url, json={})).status_code == 401


async def test_task_view_names_the_terminal_controller(api, rec, clean):
    task = await new_task(api)
    await bound(rec, task["id"])
    pool = await create_pool(clean["attach"], min_size=1, max_size=1)
    try:
        await AttachStore(pool).take_lease(task["id"], "c1", "ana", False)
    finally:
        await pool.close()
    assert (await get_task(api, task["id"]))["terminal"] == {"available": True, "controller": "ana"}


# --------------------------------------------------------------------------- ingest: grant checks


async def test_ingest_rejects_missing_bad_expired_and_foreign_signed_grants(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    url = base(task["id"]) + "/input"
    assert (await ingest.get(url)).status_code == 401
    assert (await ingest.get(url, headers={"Authorization": "Bearer garbage"})).status_code == 401
    assert (await ingest.get(url, headers={"Authorization": "Basic abc"})).status_code == 401
    assert (await ingest.get(url, headers=grant(task["id"], exp_in=-10))).status_code == 401
    assert (await ingest.get(url, headers=grant(task["id"], key=OTHER_PRIVATE))).status_code == 401
    assert (await ingest.get(url, headers=grant(task["id"]))).status_code == 200


async def test_ingest_rejects_a_grant_for_another_attempt_or_task(ingest, api, rec):
    first = await new_task(api, key="a")
    second = await new_task(api, key="b")
    await bound(rec, first["id"], sandbox_id="sb-a")
    await bound(rec, second["id"], sandbox_id="sb-b")
    assert (await ingest.get(base(first["id"]) + "/input", headers=grant(second["id"]))).status_code == 403
    assert (await ingest.get(base(first["id"]) + "/input", headers=grant(first["id"], attempt_no=2))).status_code == 403
    assert (await ingest.put(base(first["id"]) + "/report", json={}, headers=grant(second["id"]))).status_code == 403


async def test_ingest_answers_404_for_an_attempt_that_does_not_exist(ingest, api):
    task = await new_task(api)
    assert (await ingest.get(base(task["id"]) + "/input", headers=grant(task["id"]))).status_code == 404


@pytest.mark.parametrize(("method", "path", "payload"), [
    ("GET", "/input", None),
    ("GET", "/inbox", None),
    ("POST", "/events", {"events": []}),
    ("PUT", "/turns/1/report", turn_report()),
    ("PUT", "/report", {"digest": {"exit_code": 0, "status": "closed"}}),
])
async def test_every_ingest_call_is_410_for_a_finalized_attempt(ingest, api, rec, method, path, payload):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    response = await ingest.request(method, base(task["id"]) + path, json=payload, headers=grant(task["id"]))
    assert response.status_code == 410


async def test_a_superseded_attempt_gets_410_and_its_successor_does_not(ingest, api, rec):
    task = await new_task(api)
    first = await bound(rec, task["id"])
    await rec.finalize(first, Outcome(kind=OutcomeKind.INFRA_FAILED, reason="x"))
    await bound(rec, task["id"], 2, "sb-2", start_sha=SHA)
    assert (await ingest.get(base(task["id"], 1) + "/input", headers=grant(task["id"], 1))).status_code == 410
    assert (await ingest.get(base(task["id"], 2) + "/input", headers=grant(task["id"], 2, sandbox_id="sb-2"))).status_code == 200


# --------------------------------------------------------------------------- ingest: input and inbox


async def test_input_carries_the_start_sha_and_the_spec(ingest, api, rec):
    task = await new_task(api)
    first = await bound(rec, task["id"])
    body = (await ingest.get(base(task["id"]) + "/input", headers=grant(task["id"]))).json()
    assert body["start_sha"] is None and body["repo"]["name"] == "demo" and body["agent"]["kind"] == "stub"
    assert (body["task_id"], body["attempt_no"]) == (task["id"], 1)
    await rec.finalize(first, Outcome(kind=OutcomeKind.LOST))
    await bound(rec, task["id"], 2, "sb-2", start_sha=SHA)
    retry = (await ingest.get(base(task["id"], 2) + "/input", headers=grant(task["id"], 2))).json()
    assert retry["start_sha"] == SHA and retry["attempt_no"] == 2


async def test_inbox_hands_out_turn_1_then_holds_the_poll(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    first = await ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"]))
    assert first.status_code == 200
    assert first.json() == {"kind": "run", "turn_no": 1, "instruction": "build orders", "timeout_s": 1800, "history": []}
    started = time.monotonic()
    held = await ingest.get(base(task["id"]) + "/inbox", params={"current": 1, "ready": 1}, headers=grant(task["id"]))
    elapsed = time.monotonic() - started
    assert held.json() == {"kind": "wait"} and 0.15 <= elapsed < 1.5
    assert (await get_task(api, task["id"]))["turns"][0]["state"] == "running"


async def test_inbox_re_hands_a_turn_the_runner_forgot(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1}, headers=grant(task["id"]))
    again = await ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"]))
    assert again.json()["kind"] == "run" and again.json()["turn_no"] == 1


async def test_inbox_is_a_heartbeat_and_marks_ready(ingest, api, rec):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 0}, headers=grant(task["id"]))
    row = (await rec.load())[0].attempts[0]
    assert row.runner_seen_at is not None and row.runner_ready_at is None
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1, "current": 1}, headers=grant(task["id"]))
    row = (await rec.load())[0].attempts[0]
    assert row.runner_ready_at is not None and ref.attempt_no == 1


@asynccontextmanager
async def listening(hub: Hub, dsn: str):
    """Run the hub's LISTEN loop until it has connected, so NOTIFYs wake parked requests."""
    with hub.subscribe() as queue:
        loop = asyncio.create_task(hub.run(dsn))
        try:
            await asyncio.wait_for(queue.get(), 5)
            yield
        finally:
            loop.cancel()
            await asyncio.gather(loop, return_exceptions=True)


async def test_inbox_wakes_early_when_a_follow_up_arrives(api_pool, gateway, database, api, rec):
    deps = Deps(ApiStore(api_pool), Hub(), PUBLIC, gateway, poll_wait_s=2.0)
    task = await new_task(api)
    await bound(rec, task["id"])
    async with listening(deps.hub, database["api"]), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=build_ingest_app(deps)), base_url="http://ingest"
    ) as ingest, httpx.AsyncClient(transport=httpx.ASGITransport(app=build_public_app(deps)), base_url="http://api") as public:
        await run_turn_1(ingest, task["id"])
        poll = asyncio.create_task(ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"])))
        await asyncio.sleep(0.2)
        assert not poll.done()
        added = await public.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "second"},
                                  headers={**ACME, "Idempotency-Key": "t2"})
        assert added.status_code == 202
        started = time.monotonic()
        response = await asyncio.wait_for(poll, 5)
        assert time.monotonic() - started < 1.0
    assert response.json()["kind"] == "run" and (response.json()["turn_no"], response.json()["instruction"]) == (2, "second")


async def test_inbox_wakes_early_when_the_session_is_closed(api_pool, gateway, database, api, rec):
    deps = Deps(ApiStore(api_pool), Hub(), PUBLIC, gateway, poll_wait_s=2.0)
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    async with listening(deps.hub, database["api"]), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=build_ingest_app(deps)), base_url="http://ingest"
    ) as ingest:
        await run_turn_1(ingest, task["id"])
        started = time.monotonic()
        poll = asyncio.create_task(ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"])))
        await asyncio.sleep(0.2)
        assert await rec.request_close(ref, CloseReason.USER)
        response = await asyncio.wait_for(poll, 5)
        assert time.monotonic() - started < 1.0
    assert response.json() == {"kind": "close", "reason": "user"}


async def test_a_parked_poll_gets_410_when_its_attempt_ends_meanwhile(ingest, api, rec):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    poll = asyncio.create_task(ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"])))
    await asyncio.sleep(0.05)
    await rec.finalize(ref, Outcome(kind=OutcomeKind.LOST))
    assert (await asyncio.wait_for(poll, 5)).status_code == 410


async def test_inbox_interrupts_the_running_turn_for_an_interrupting_follow_up(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1}, headers=grant(task["id"]))
    added = await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "stop", "interrupt": True},
                           headers={**ACME, "Idempotency-Key": "t2"})
    assert added.status_code == 202
    response = await ingest.get(base(task["id"]) + "/inbox", params={"current": 1, "ready": 1}, headers=grant(task["id"]))
    assert response.json() == {"kind": "interrupt", "turn_no": 1}


async def test_inbox_returns_a_run_of_turn_2_after_turn_1_is_reported(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    await api.post(f"/v1/tasks/{task['id']}/turns", json={"instruction": "second"}, headers={**ACME, "Idempotency-Key": "t2"})
    response = await ingest.get(base(task["id"]) + "/inbox", params={"current": 0, "ready": 1}, headers=grant(task["id"]))
    assert (response.json()["kind"], response.json()["turn_no"]) == ("run", 2)


# --------------------------------------------------------------------------- ingest: events and reports


def event(seq: int, type_: str = "agent.message", turn_no: int | None = 1, ts: str = "2026-01-01T00:00:00+00:00", **data) -> dict:
    return {"seq": seq, "ts": ts, "type": type_, "turn_no": turn_no, "data": data or {"n": seq}}


async def test_events_are_stored_idempotently(ingest, api, rec, admin):
    task = await new_task(api)
    await bound(rec, task["id"])
    batch = {"events": [event(0, "runner.started", None), event(1, "turn.started")]}
    assert (await ingest.post(base(task["id"]) + "/events", json=batch, headers=grant(task["id"]))).status_code == 204
    assert (await ingest.post(base(task["id"]) + "/events", json=batch, headers=grant(task["id"]))).status_code == 204
    rows = await admin.fetch("SELECT seq, type, turn_no FROM event ORDER BY id")
    assert [(r["seq"], r["type"], r["turn_no"]) for r in rows] == [(0, "runner.started", None), (1, "turn.started", 1)]


@pytest.mark.parametrize("payload", [
    {"events": [{"seq": 0, "ts": "2026-01-01T00:00:00", "type": "agent.message", "data": {}}]},
    {"events": [{"seq": 0, "ts": "yesterday", "type": "agent.message", "data": {}}]},
    {"events": [{"seq": 0, "ts": "2026-01-01T00:00:00+00:00", "type": "agent.sneeze", "data": {}}]},
    {"events": [{"seq": -1, "ts": "2026-01-01T00:00:00+00:00", "type": "agent.message", "data": {}}]},
    {"events": [event(i) for i in range(501)]},
    {"nope": []},
])
async def test_invalid_event_batches_are_422(ingest, api, rec, admin, payload):
    task = await new_task(api)
    await bound(rec, task["id"])
    response = await ingest.post(base(task["id"]) + "/events", json=payload, headers=grant(task["id"]))
    assert response.status_code == 422
    assert await admin.fetchval("SELECT count(*) FROM event") == 0


async def test_turn_report_put_is_204_and_idempotent(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1}, headers=grant(task["id"]))
    url = base(task["id"]) + "/turns/1/report"
    report = turn_report(verification_passed=True)
    assert (await ingest.put(url, json=report, headers=grant(task["id"]))).status_code == 204
    assert (await ingest.put(url, json=report, headers=grant(task["id"]))).status_code == 204
    turn = (await get_task(api, task["id"]))["turns"][0]
    assert (turn["state"], turn["summary"], turn["verification_passed"]) == ("succeeded", "did it", True)


async def test_turn_report_with_a_different_turn_no_in_the_body_is_422(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1}, headers=grant(task["id"]))
    response = await ingest.put(base(task["id"]) + "/turns/1/report", json=turn_report(turn_no=2), headers=grant(task["id"]))
    assert response.status_code == 422
    assert (await get_task(api, task["id"]))["turns"][0]["state"] == "running"


async def test_turn_report_validation_and_unhanded_turns(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    url = base(task["id"]) + "/turns/1/report"
    assert (await ingest.put(url, json=turn_report(), headers=grant(task["id"]))).status_code == 404  # never handed out
    assert (await ingest.put(url, json=turn_report(status="exploded"), headers=grant(task["id"]))).status_code == 422
    assert (await ingest.put(url, content=b"nope", headers=grant(task["id"]))).status_code == 422


async def test_a_published_turn_report_cannot_be_rewritten(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    await run_turn_1(ingest, task["id"])
    await rec.set_turn_published(task["id"], 1, "1" * 40)
    url = base(task["id"]) + "/turns/1/report"
    assert (await ingest.put(url, json=turn_report(), headers=grant(task["id"]))).status_code == 204
    assert (await ingest.put(url, json=turn_report(summary="changed"), headers=grant(task["id"]))).status_code == 409


FINAL = {"digest": {"exit_code": 0, "status": "closed"}, "patch": "diff --git a/x b/x", "base_sha": SHA}


async def test_final_report_put_is_204_and_frozen_after_the_outcome(ingest, api, rec):
    task = await new_task(api)
    ref = await bound(rec, task["id"])
    url = base(task["id"]) + "/report"
    assert (await ingest.put(url, json=FINAL, headers=grant(task["id"]))).status_code == 204
    assert (await ingest.put(url, json=FINAL, headers=grant(task["id"]))).status_code == 204
    stored = (await rec.load())[0].final_report
    assert stored.digest == OutcomeDigest(exit_code=ExitCode.OK, status="closed") and stored.patch == FINAL["patch"]
    assert (await ingest.put(url, json={**FINAL, "patch": "other"}, headers=grant(task["id"]))).status_code == 204  # not final yet
    await rec.finalize(ref, Outcome(kind=OutcomeKind.CLOSED))
    # once the attempt has its outcome the grant is dead: the zombie gets 410, not a rewrite
    assert (await ingest.put(url, json={**FINAL, "patch": "third"}, headers=grant(task["id"]))).status_code == 410
    assert (await rec.load([task["id"]]))[0].final_report.patch == "other"


async def test_final_report_validation(ingest, api, rec):
    task = await new_task(api)
    await bound(rec, task["id"])
    url = base(task["id"]) + "/report"
    assert (await ingest.put(url, json={"digest": {"exit_code": 7, "status": "closed"}}, headers=grant(task["id"]))).status_code == 422
    assert (await ingest.put(url, json={"patch": "x"}, headers=grant(task["id"]))).status_code == 422


# --------------------------------------------------------------------------- SSE


class Sse:
    """Reads one Server-Sent-Events response straight off the ASGI app, since a never-ending body cannot go
    through httpx's buffering transport."""

    def __init__(self, app, path: str, headers: dict[str, str]) -> None:
        self.frames: list[dict] = []
        self.status: int | None = None
        self._buffer = ""
        self._changed = asyncio.Condition()
        self._disconnect = asyncio.Event()
        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "http_version": "1.1", "method": "GET",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "", "scheme": "http",
            "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()], "client": ("test", 1), "server": ("test", 80),
        }

        async def receive():
            await self._disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                self.status = message["status"]
            elif message["type"] == "http.response.body":
                self._buffer += message.get("body", b"").decode()
                while "\n\n" in self._buffer:
                    raw, self._buffer = self._buffer.split("\n\n", 1)
                    frame = {}
                    for line in raw.split("\n"):
                        name, _, value = line.partition(": ")
                        frame[name or "comment"] = value
                    if "data" in frame:
                        frame["data"] = json.loads(frame["data"])
                    self.frames.append(frame)
            async with self._changed:
                self._changed.notify_all()

        self._task = asyncio.create_task(app(scope, receive, send))

    async def until(self, predicate, timeout: float = 5.0) -> list[dict]:
        async def wait():
            async with self._changed:
                await self._changed.wait_for(lambda: predicate(self.frames) or self._task.done())

        await asyncio.wait_for(wait(), timeout)
        if self._task.done() and not predicate(self.frames):
            self._task.result()
            raise AssertionError(f"stream ended early: {self.frames}")
        return self.frames

    async def stop(self) -> None:
        self._disconnect.set()
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)


@asynccontextmanager
async def sse(deps: Deps, path: str, headers: dict[str, str] | None = None):
    stream = Sse(build_public_app(deps), path, {**ACME, **(headers or {})})
    try:
        yield stream
    finally:
        await stream.stop()


def named(frames: list[dict], name: str) -> list[dict]:
    return [f for f in frames if f.get("event") == name]


async def test_event_stream_starts_with_a_state_snapshot(deps, api):
    task = await new_task(api)
    async with sse(deps, f"/v1/tasks/{task['id']}/events") as stream:
        frames = await stream.until(lambda f: len(f) >= 1)
    assert stream.status == 200
    assert frames[0]["event"] == "state" and "id" not in frames[0]
    snapshot = frames[0]["data"]
    assert (snapshot["id"], snapshot["state"], snapshot["caps"]["follow_up"]) == (task["id"], "queued", True)


async def test_events_posted_to_ingest_appear_with_turn_no_in_order(deps, api, rec, ingest):
    task = await new_task(api)
    await bound(rec, task["id"])
    batch = {"events": [event(0, "runner.started", None), event(1, "turn.started"), event(2, "agent.message", 1, text="hi")]}
    assert (await ingest.post(base(task["id"]) + "/events", json=batch, headers=grant(task["id"]))).status_code == 204
    async with sse(deps, f"/v1/tasks/{task['id']}/events") as stream:
        frames = await stream.until(lambda f: len(f) >= 4)
    assert [f["event"] for f in frames] == ["state", "runner.started", "turn.started", "agent.message"]
    ids = [int(f["id"]) for f in frames[1:]]
    assert ids == sorted(ids) and len(set(ids)) == 3
    started, _, message = (f["data"] for f in frames[1:])
    assert started["turn_no"] is None and (started["task_id"], started["key"], started["attempt"], started["seq"]) == (task["id"], "orders", 1, 0)
    assert message["turn_no"] == 1 and message["data"] == {"text": "hi"} and message["type"] == "agent.message"


async def test_live_events_stream_after_the_snapshot(api_pool, gateway, database, api, rec):
    deps = Deps(ApiStore(api_pool), Hub(), PUBLIC, gateway, poll_wait_s=0.2)
    task = await new_task(api)
    await bound(rec, task["id"])
    async with listening(deps.hub, database["api"]), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=build_ingest_app(deps)), base_url="http://ingest"
    ) as ingest, sse(deps, f"/v1/tasks/{task['id']}/events") as stream:
        await stream.until(lambda f: len(f) >= 1)
        await ingest.post(base(task["id"]) + "/events", json={"events": [event(0, "turn.started", 1)]}, headers=grant(task["id"]))
        frames = await stream.until(lambda f: bool(named(f, "turn.started")))
        assert named(frames, "turn.started")[0]["data"]["turn_no"] == 1
        await rec.set_task_phase(task["id"], TaskPhase.WORKING, "")
        frames = await stream.until(lambda f: any(s["data"]["state"] == "working" for s in named(f, "state")))
    assert named(frames, "state")[-1]["data"]["state"] == "working"


async def test_last_event_id_resumes_after_that_event(deps, api, rec, ingest):
    task = await new_task(api)
    await bound(rec, task["id"])
    batch = {"events": [event(i, "agent.message", 1, n=i) for i in range(4)]}
    await ingest.post(base(task["id"]) + "/events", json=batch, headers=grant(task["id"]))
    async with sse(deps, f"/v1/tasks/{task['id']}/events") as stream:
        everything = await stream.until(lambda f: len(f) >= 5)
    ids = [int(f["id"]) for f in everything[1:]]
    async with sse(deps, f"/v1/tasks/{task['id']}/events", {"Last-Event-ID": str(ids[1])}) as stream:
        resumed = await stream.until(lambda f: len(f) >= 3)
        await asyncio.sleep(0.1)
    assert resumed[0]["event"] == "state"
    assert [int(f["id"]) for f in stream.frames[1:]] == ids[2:]
    assert [f["data"]["data"]["n"] for f in stream.frames[1:]] == [2, 3]


async def test_a_garbage_last_event_id_replays_from_the_start(deps, api, rec, ingest):
    task = await new_task(api)
    await bound(rec, task["id"])
    await ingest.post(base(task["id"]) + "/events", json={"events": [event(0)]}, headers=grant(task["id"]))
    async with sse(deps, f"/v1/tasks/{task['id']}/events", {"Last-Event-ID": "abc"}) as stream:
        frames = await stream.until(lambda f: len(f) >= 2)
    assert frames[1]["event"] == "agent.message"


async def test_task_stream_hides_other_tasks_and_run_stream_shows_all(deps, api, rec, ingest):
    run = (await create(api)).json()
    a, b = (t["id"] for t in run["tasks"])
    for tid, sb in ((a, "sb-a"), (b, "sb-b")):
        await bound(rec, tid, sandbox_id=sb)
        await ingest.post(base(tid) + "/events", json={"events": [event(0, "turn.started", 1)]}, headers=grant(tid, sandbox_id=sb))
    async with sse(deps, f"/v1/tasks/{a}/events") as one:
        frames = await one.until(lambda f: len(f) >= 2)
        await asyncio.sleep(0.1)
    assert {f["data"]["id"] for f in named(one.frames, "state")} == {a}
    assert {f["data"]["task_id"] for f in named(one.frames, "turn.started")} == {a}
    async with sse(deps, f"/v1/runs/{run['id']}/events") as both:
        await both.until(lambda f: len(named(f, "state")) >= 2 and len(named(f, "turn.started")) >= 2)
    assert {f["data"]["id"] for f in named(both.frames, "state")} == {a, b}
    assert frames


async def test_event_streams_are_tenant_scoped(deps, api):
    task = await new_task(api)
    foreign = Sse(build_public_app(deps), f"/v1/tasks/{task['id']}/events", GLOBEX)
    try:
        await asyncio.wait_for(foreign._task, 5)
    finally:
        await foreign.stop()
    assert foreign.status == 404


# --------------------------------------------------------------------------- subscriptions

OWNER = {"X-Actor": "u-17"}
MATE = {"X-Actor": "u-42"}
TENANT_ADMIN = {"X-Actor": "u-99", "X-Actor-Admin": "true"}
SUB_AGENT = {"kind": "stub", "auth": "subscription"}


async def enable(api, agent: str = "stub", **body) -> httpx.Response:
    return await api.put(f"/v1/admin/subscriptions/{agent}", json={"enabled": True, **body}, headers={**ACME, **TENANT_ADMIN})


async def consent(api, agent: str = "stub", who=OWNER) -> httpx.Response:
    version = (await api.get(f"/v1/subscriptions/{agent}/disclosure", headers=ACME)).json()["version"]
    return await api.put(f"/v1/subscriptions/{agent}/consent", json={"version": version}, headers={**ACME, **who})


async def connected(api, admin, agent: str = "stub", owner: str = "u-17") -> None:
    """Switch on, consent, and the row credential-broker writes on a deposit (fake bytes)."""
    assert (await enable(api, agent, allow_batch=True)).status_code == 200
    assert (await consent(api, agent, {"X-Actor": owner})).status_code == 200
    await admin.execute(
        """INSERT INTO seat_credential (tenant_id, owner, agent, state, generation, kek_id, wrapped_dek, nonce, sealed, hint)
           VALUES ('acme', $1, $2, 'connected', 1, 'kek', 'dek', 'nonce', 'FAKE-SEALED', 'ab12')""", owner, agent)


async def sub_task(api, admin=None, *, interactive: bool = True, key: str = "orders") -> dict:
    if admin is not None:
        await connected(api, admin)
    response = await create(api, f"sub-{time.monotonic_ns()}", run_body(key, interactive=interactive, agent=SUB_AGENT),
                            {**ACME, **OWNER})
    assert response.status_code == 201, response.text
    return response.json()["tasks"][0]


async def test_the_app_cannot_start_a_subscription_task(api, admin):
    await connected(api, admin)
    response = await create(api, "k", run_body("orders", agent=SUB_AGENT))
    assert response.status_code == 422 and response.json()["error"] == "subscription_needs_user"
    assert await admin.fetchval("SELECT count(*) FROM task") == 0


async def test_the_owner_is_the_verified_actor_never_the_body(api, admin):
    task = await sub_task(api, admin)
    assert task["owner"] == "u-17" and [(t["turn_no"], t["actor"]) for t in task["turns"]] == [(1, "u-17")]
    for field in ({"owner": "u-17"}, {"purpose": "enroll"}):
        response = await create(api, f"k-{field}", run_body("x", agent=SUB_AGENT, **field), {**ACME, **OWNER})
        assert response.status_code == 422, field
    gateway = await new_task(api, key="gw")
    assert gateway["owner"] == "app" and gateway["blocker"] is None


async def test_the_same_key_and_body_from_another_person_is_another_run(api, admin):
    body = run_body("orders")
    assert (await create(api, "same", body, {**ACME, **OWNER})).status_code == 201
    assert (await create(api, "same", body, {**ACME, **OWNER})).status_code == 200
    assert (await create(api, "same", body, {**ACME, **MATE})).status_code == 422


async def test_a_teammate_cannot_drive_watch_or_resume_a_subscription_task(api, admin, rec):
    task = await sub_task(api, admin)
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}"
    refused = [
        await api.post(url + "/turns", json={"instruction": "x"}, headers={**ACME, **MATE, "Idempotency-Key": "t1"}),
        await api.post(url + "/turns", json={"instruction": "x", "interrupt": True}, headers={**ACME, **MATE, "Idempotency-Key": "t2"}),
        await api.post(url + "/resume", headers={**ACME, **MATE}),
        await api.post(url + "/terminal", json={"mode": "control"}, headers={**ACME, **MATE}),
        await api.post(url + "/terminal", json={"mode": "view"}, headers={**ACME, **MATE}),
        await api.post(url + "/terminal", json={"mode": "control", "takeover": True}, headers={**ACME, **MATE}),
        await api.post(url + "/close", headers={**ACME, **MATE}),
        await api.post(url + "/cancel", headers={**ACME, **MATE}),
        await api.post(f"/v1/runs/{task['run_id']}/cancel", headers={**ACME, **MATE}),
    ]
    assert [(r.status_code, r.json()["error"]) for r in refused] == [(403, "not_owner")] * len(refused)
    assert await admin.fetchval("SELECT count(*) FROM attach_ticket") == 0
    assert await admin.fetchval("SELECT count(*) FROM turn") == 1
    assert (await api.get(url, headers={**ACME, **MATE})).status_code == 200  # company work product: readable
    assert (await api.post(url + "/turns", json={"instruction": "x"}, headers={**ACME, "Idempotency-Key": "t3"})).status_code == 403


async def test_an_admin_can_stop_a_subscription_task_but_not_drive_it(api, admin, rec):
    task = await sub_task(api, admin)
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}"
    as_admin = {**ACME, **TENANT_ADMIN}
    assert (await api.post(url + "/turns", json={"instruction": "x"}, headers={**as_admin, "Idempotency-Key": "a"})).status_code == 403
    assert (await api.post(url + "/resume", headers=as_admin)).status_code == 403
    assert (await api.post(url + "/terminal", json={"mode": "view"}, headers=as_admin)).status_code == 403
    assert (await api.post(url + "/close", headers=as_admin)).status_code == 202
    other = await sub_task(api, key="other")
    assert (await api.post(f"/v1/tasks/{other['id']}/cancel", headers=as_admin)).status_code == 202


async def test_the_owner_drives_their_subscription_task(api, admin, rec):
    task = await sub_task(api, admin)
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}"
    mine = {**ACME, **OWNER}
    assert (await api.post(url + "/turns", json={"instruction": "x"}, headers={**mine, "Idempotency-Key": "a"})).status_code == 202
    assert (await api.post(url + "/resume", headers=mine)).status_code == 202
    assert await admin.fetchval("SELECT resume_requested_at IS NOT NULL FROM task") is True
    response = await api.post(url + "/terminal", json={"mode": "control"}, headers=mine)
    assert response.status_code == 201
    assert await admin.fetchval("SELECT actor FROM attach_ticket") == "u-17"
    assert (await api.post(url + "/close", headers=mine)).status_code == 202


async def test_gateway_tasks_keep_todays_rules(api, rec):
    task = await new_task(api, headers={**ACME, **OWNER})
    await bound(rec, task["id"])
    url = f"/v1/tasks/{task['id']}"
    assert (await api.post(url + "/turns", json={"instruction": "x"}, headers={**ACME, **MATE, "Idempotency-Key": "a"})).status_code == 202
    assert (await api.post(url + "/terminal", json={"mode": "control"}, headers={**ACME, **MATE})).status_code == 201
    assert (await api.post(url + "/terminal", json={"mode": "control"}, headers=ACME)).status_code == 201
    assert (await api.post(url + "/close", headers=ACME)).status_code == 202


async def test_claude_cannot_be_enabled_without_an_attestation(api, admin):
    assert (await api.put("/v1/admin/subscriptions/claude_code", json={"enabled": True}, headers={**ACME, **OWNER})).status_code == 403
    refused = await enable(api, "claude_code")
    assert refused.status_code == 422 and refused.json()["error"] == "attestation_required"
    assert await admin.fetchval("SELECT count(*) FROM tenant_subscription") == 0
    assert (await enable(api, "claude_code", allow_batch=True, attest_anthropic_commercial_terms=True)).status_code == 422
    ok = await enable(api, "claude_code", attest_anthropic_commercial_terms=True)
    assert ok.status_code == 200 and ok.json()["attested_by"] == "u-99" and ok.json()["enabled"]
    off = await api.put("/v1/admin/subscriptions/claude_code", json={"enabled": False}, headers={**ACME, **TENANT_ADMIN})
    assert off.json()["attested_by"] == "u-99"
    assert (await enable(api, "claude_code")).status_code == 200  # the recorded attestation still stands
    assert (await enable(api, "codex", attest_anthropic_commercial_terms=True)).status_code == 422
    assert (await enable(api, "gateway")).status_code == 404


async def test_the_start_gate_explains_each_refusal(api, admin):
    def attempt(**fields):
        return create(api, f"k-{time.monotonic_ns()}", run_body("orders", agent=SUB_AGENT, **fields), {**ACME, **OWNER})

    assert (r := await attempt()).status_code == 403 and r.json()["error"] == "subscription_disabled"
    await enable(api)
    assert (r := await attempt()).status_code == 409 and r.json()["error"] == "consent_required"
    await consent(api)
    assert (r := await attempt()).status_code == 409 and r.json()["error"] == "seat_not_connected"
    await admin.execute("""INSERT INTO seat_credential (tenant_id, owner, agent, state, kek_id, wrapped_dek, nonce, sealed)
                           VALUES ('acme', 'u-17', 'stub', 'expired', 'k', 'd', 'n', 's')""")
    assert (r := await attempt()).status_code == 409 and r.json()["error"] == "seat_expired"
    await admin.execute("UPDATE seat_credential SET state = 'connected'")
    assert (r := await attempt(interactive=False)).status_code == 403 and r.json()["error"] == "batch_disabled"
    assert (await attempt()).status_code == 201


async def test_cards_disclosure_and_consent(api):
    assert (await api.get("/v1/subscriptions", headers=ACME)).status_code == 422
    await enable(api, "kiro")
    cards = {c["agent"]: c for c in (await api.get("/v1/subscriptions", headers={**ACME, **OWNER})).json()["subscriptions"]}
    assert set(cards) == {"claude_code", "codex", "copilot", "kiro", "stub"}
    assert (cards["kiro"]["enabled"], cards["kiro"]["connect"], cards["kiro"]["consented"], cards["kiro"]["state"]) == (
        True, "paste", False, "not_connected")
    assert (cards["claude_code"]["stored"], cards["claude_code"]["batch"], cards["claude_code"]["max_live"]) == (False, False, 2)
    disclosure = (await api.get("/v1/subscriptions/claude_code/disclosure", headers=ACME)).json()
    assert disclosure["stored"] is False and any("Team or Enterprise" in b for b in disclosure["bullets"])
    assert disclosure["vendor_terms_url"].startswith("https://")
    stale = await api.put("/v1/subscriptions/kiro/consent", json={"version": "2020-01-01.1"}, headers={**ACME, **OWNER})
    assert stale.status_code == 409 and stale.json()["error"] == "stale_disclosure"
    assert (await consent(api, "kiro")).json()["consented"] is True
    assert (await api.get("/v1/subscriptions/nope/disclosure", headers=ACME)).status_code == 404


async def test_deposit_ticket_points_at_the_broker(api, admin):
    assert (await api.post("/v1/subscriptions/kiro/deposit-ticket", headers=ACME)).status_code == 422
    await enable(api, "kiro")
    no_consent = await api.post("/v1/subscriptions/kiro/deposit-ticket", headers={**ACME, **OWNER})
    assert no_consent.status_code == 409 and no_consent.json()["error"] == "consent_required"
    await consent(api, "kiro")
    response = await api.post("/v1/subscriptions/kiro/deposit-ticket", headers={**ACME, **OWNER})
    assert response.status_code == 201
    body = response.json()
    assert body["url"] == "https://localhost:8083/v1/deposit" and body["expires_in_s"] == 300
    row = await admin.fetchrow("SELECT * FROM deposit_ticket")
    assert (row["owner"], row["agent"], row["ticket_sha256"]) == ("u-17", "kiro", hashlib.sha256(body["ticket"].encode()).hexdigest())
    assert (await api.post("/v1/subscriptions/codex/deposit-ticket", headers={**ACME, **OWNER})).json()["error"] == "not_pasted"
    assert (await api.post("/v1/subscriptions/claude_code/deposit-ticket", headers={**ACME, **OWNER})).status_code == 409


async def test_enroll_starts_a_work_less_session_once_per_key(api, admin):
    headers = {**ACME, **OWNER, "Idempotency-Key": "e1"}
    assert (await api.post("/v1/subscriptions/codex/enroll", headers=headers)).json()["error"] == "subscription_disabled"
    await enable(api, "codex")
    await consent(api, "codex")
    first = await api.post("/v1/subscriptions/codex/enroll", headers=headers)
    assert first.status_code == 201, first.text
    task = first.json()
    assert (task["owner"], task["key"], task["interactive"], task["turns"]) == ("u-17", "enroll", True, [])
    spec = json.loads(await admin.fetchval("SELECT spec FROM task WHERE id = $1", task["id"]))
    assert (spec["purpose"], spec["repo"], spec["agent"]["auth"]) == ("enroll", None, "subscription")
    again = await api.post("/v1/subscriptions/codex/enroll", headers=headers)
    assert again.status_code == 200 and again.json()["id"] == task["id"]
    assert (await api.post("/v1/subscriptions/codex/enroll", headers={**ACME, **MATE, "Idempotency-Key": "e1"})).status_code == 422
    assert (await api.post("/v1/subscriptions/kiro/enroll", headers=headers)).json()["error"] == "not_enrolled"
    assert (await api.post("/v1/subscriptions/codex/enroll", headers={**ACME, "Idempotency-Key": "e2"})).status_code == 422


async def test_revoke_and_audit_are_the_owners_or_an_admins(api, admin, rec):
    task = await sub_task(api, admin)
    await bound(rec, task["id"])
    assert (await api.delete("/v1/subscriptions/stub", params={"owner": "u-17"}, headers={**ACME, **MATE})).status_code == 403
    assert (await api.get("/v1/subscriptions/stub/audit", params={"owner": "u-17"}, headers={**ACME, **MATE})).status_code == 403
    revoked = await api.delete("/v1/subscriptions/stub", headers={**ACME, **OWNER})
    assert revoked.status_code == 202 and revoked.json() == {"agent": "stub", "owner": "u-17", "shredded": True, "cancelled": 1}
    assert (await get_task(api, task["id"]))["cancelling"] is True
    assert await admin.fetchval("SELECT sealed FROM seat_credential") is None
    by_admin = await api.delete("/v1/subscriptions/stub", params={"owner": "u-17"}, headers={**ACME, **TENANT_ADMIN})
    assert by_admin.status_code == 202 and by_admin.json()["shredded"] is False
    mine = (await api.get("/v1/subscriptions/stub/audit", headers={**ACME, **OWNER})).json()["audit"]
    assert [(a["action"], a["actor"]) for a in mine] == [("revoked", "u-99"), ("revoked", "u-17")]
    assert (await api.get("/v1/subscriptions/stub/audit", params={"owner": "u-17"}, headers={**ACME, **TENANT_ADMIN})).status_code == 200
    assert (await api.delete("/v1/subscriptions/stub", headers=ACME)).status_code == 422


async def test_the_task_view_carries_the_blocker(api, admin, rec, ingest):
    task = await sub_task(api, admin)
    await bound(rec, task["id"])
    poll = await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1, "signed_in": 0}, headers=grant(task["id"]))
    assert poll.json()["kind"] == "wait"
    poll = await ingest.get(base(task["id"]) + "/inbox", params={"ready": 1, "signed_in": 1}, headers=grant(task["id"]))
    assert poll.json()["kind"] == "run"
    blocker = {"kind": "limit_reached", "window": "weekly", "resets_at": "2026-11-01T00:00:00Z", "detail": "weekly limit"}
    put = await ingest.put(base(task["id"]) + "/turns/1/report", json=turn_report(1, "blocked", blocker=blocker), headers=grant(task["id"]))
    assert put.status_code == 204
    view = await get_task(api, task["id"])
    assert view["blocker"]["kind"] == "limit_reached" and view["turns"][0]["state"] == "blocked"


class _AttachStore:
    """The redeem path only: a ticket for a teammate of the owner, on a live attempt."""

    def __init__(self, spec, actor: str, mode: str = "view") -> None:
        self.spec, self.ticket, self.audits = spec, Ticket("t1", "acme", actor, mode, False), []

    async def redeem(self, ticket: str) -> Ticket | None:
        return self.ticket

    async def live_attempt(self, task_id: str) -> tuple[int, str]:
        return 1, "sb-1"

    async def task_spec(self, task_id: str):
        return self.spec

    async def audit(self, task_id, attempt_no, actor, mode, action, detail=None) -> None:
        self.audits.append((actor, action, detail))

    async def pty_session(self, task_id: str, attempt_no: int) -> str | None:
        raise RuntimeError("past authorize: no upstream in this test")


async def websocket_session(app, *frames: str) -> list[dict]:
    """Drive one ASGI websocket connection: connect, send `frames`, and return what the app sent until it returned."""
    inbox: asyncio.Queue = asyncio.Queue()
    for message in [{"type": "websocket.connect"}, *({"type": "websocket.receive", "text": f} for f in frames)]:
        inbox.put_nowait(message)
    sent: list[dict] = []
    scope = {"type": "websocket", "path": "/v1/terminal", "raw_path": b"/v1/terminal", "query_string": b"", "headers": [],
             "scheme": "ws", "server": ("attach", 80), "client": ("browser", 1), "root_path": "", "subprotocols": [],
             "asgi": {"version": "3.0"}}

    async def send(message: dict) -> None:
        sent.append(message)

    await asyncio.wait_for(app(scope, inbox.get, send), 5)
    return sent


@pytest.mark.parametrize("mode", ["view", "control"])
async def test_attach_refuses_a_ticket_at_redeem_when_authorize_fails(mode):
    spec = TaskSpec(key="k", owner="u-17", repo={"name": "demo"}, instruction="go", interactive=True,
                    agent=AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION))
    store = _AttachStore(spec, "u-42", mode)
    app = build_attach_app(AttachDeps(store, upstream=None, evictions=Evictions()))
    sent = await websocket_session(app, json.dumps({"type": "auth", "ticket": "t"}))
    assert [m["type"] for m in sent] == ["websocket.accept", "websocket.close"] and sent[-1]["code"] == 4403
    assert store.audits == [("u-42", "denied", {"why": "not_owner"})]


async def test_attach_lets_the_owners_ticket_past_authorize():
    spec = TaskSpec(key="k", owner="u-17", repo={"name": "demo"}, instruction="go", interactive=True,
                    agent=AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION))
    store = _AttachStore(spec, "u-17")
    sent = await websocket_session(build_attach_app(AttachDeps(store, upstream=None, evictions=Evictions())),
                                   json.dumps({"type": "auth", "ticket": "t"}))
    assert sent[-1]["code"] == 1011 and [a[1] for a in store.audits] == ["attached", "detached"]
