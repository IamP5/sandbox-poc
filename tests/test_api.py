from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
from test_cp_pg import token_header

from aidlc.contracts import ExitCode, OutcomeDigest, RunnerReport
from aidlc.dispatch.api import Deps, Hub, build_ingest_app, build_public_app
from aidlc.dispatch.domain import AttemptRef, Outcome, OutcomeKind, TaskPhase
from aidlc.dispatch.store import ApiStore, ReconcilerStore
from aidlc.grant import AttemptGrant, new_keypair, sign

pytest_plugins = ["test_cp_pg"]
PRIVATE, PUBLIC = new_keypair()
ACME = token_header("acme")
GLOBEX = token_header("globex")


def body(*keys: str, agent: str = "stub", **task_fields) -> dict:
    return {
        "labels": {"aidlc.intent": "261025-checkout"},
        "tasks": [
            {"key": k, "repo": {"name": "demo", "base_ref": "main"}, "instruction": f"build {k}",
             "agent": {"kind": agent}, "limits": {"timeout_s": 900}, **task_fields}
            for k in keys
        ],
    }


class Claude:
    available = False

    async def __call__(self) -> bool:
        return self.available


@pytest.fixture
def claude() -> Claude:
    return Claude()


@pytest.fixture
def deps(api_pool, claude) -> Deps:
    return Deps(ApiStore(api_pool), Hub(), PUBLIC, claude)


@pytest.fixture
async def api(deps):
    transport = httpx.ASGITransport(app=build_public_app(deps))
    async with httpx.AsyncClient(transport=transport, base_url="http://api") as client:
        yield client


@pytest.fixture
async def ingest(deps):
    transport = httpx.ASGITransport(app=build_ingest_app(deps))
    async with httpx.AsyncClient(transport=transport, base_url="http://ingest") as client:
        yield client


@pytest.fixture
def rec(reconciler_pool) -> ReconcilerStore:
    return ReconcilerStore(reconciler_pool)


def grant(task_id: str, attempt_no: int = 1, exp_in: int = 600) -> dict[str, str]:
    g = AttemptGrant(task_id=task_id, attempt_no=attempt_no, tenant="acme", max_budget_usd=5, exp=int(time.time()) + exp_in)
    return {"Authorization": f"Bearer {sign(g, PRIVATE)}"}


async def create(api, key="intent:codegen:rev3", payload=None, headers=ACME) -> httpx.Response:
    return await api.post("/v1/runs", json=payload or body("orders", "payments"), headers={**headers, "Idempotency-Key": key})


async def test_create_replay_and_conflict(api) -> None:
    first = await create(api)
    assert first.status_code == 201
    run = first.json()
    assert run["state"] == "running"
    assert [(t["key"], t["state"], t["attempt"], t["result"]) for t in run["tasks"]] == [
        ("orders", "queued", None, None),
        ("payments", "queued", None, None),
    ]
    assert all(len(t["id"]) == 26 and t["id"] == t["id"].lower() for t in run["tasks"])

    replay = await create(api)
    assert replay.status_code == 200
    assert replay.json()["id"] == run["id"]
    assert [t["id"] for t in replay.json()["tasks"]] == [t["id"] for t in run["tasks"]]

    reordered = json.loads(json.dumps(body("orders", "payments"), sort_keys=True))
    assert (await create(api, payload=reordered)).status_code == 200

    changed = await create(api, payload=body("orders"))
    assert changed.status_code == 422

    other_tenant = await create(api, headers=GLOBEX)
    assert other_tenant.status_code == 201
    assert other_tenant.json()["id"] != run["id"]


async def test_create_requires_auth_and_key(api) -> None:
    assert (await api.post("/v1/runs", json=body("a"), headers={"Idempotency-Key": "k"})).status_code == 401
    bad = {"Authorization": "Bearer nope", "Idempotency-Key": "k"}
    assert (await api.post("/v1/runs", json=body("a"), headers=bad)).status_code == 401
    assert (await api.post("/v1/runs", json=body("a"), headers=ACME)).status_code == 400
    assert (await api.post("/v1/runs", json={"tasks": "nope"}, headers=ACME)).status_code == 400


@pytest.mark.parametrize(
    "payload",
    [
        {"tasks": []},
        body("Not_A_Key"),
        body("a", "a"),
        body("a", limits={"timeout_s": 7200}),
        {**body("a"), "surprise": 1},
        {"tasks": [{"key": "a", "repo": {"name": "demo"}}]},
    ],
)
async def test_invalid_bodies_are_422(api, payload) -> None:
    response = await create(api, key="bad", payload=payload)
    assert response.status_code == 422


async def test_claude_code_needs_the_gateway_key(api, claude) -> None:
    refused = await create(api, key="c1", payload=body("a", agent="claude_code"))
    assert refused.status_code == 422
    assert refused.json()["error"] == "agent_unavailable"
    claude.available = True
    assert (await create(api, key="c1", payload=body("a", agent="claude_code"))).status_code == 201


async def test_reads_are_tenant_scoped(api) -> None:
    run = (await create(api)).json()
    task_id = run["tasks"][0]["id"]
    assert (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).json()["id"] == run["id"]
    assert (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()["key"] == "orders"
    assert (await api.get(f"/v1/runs/{run['id']}", headers=GLOBEX)).status_code == 404
    assert (await api.get(f"/v1/tasks/{task_id}", headers=GLOBEX)).status_code == 404
    assert (await api.post(f"/v1/tasks/{task_id}/cancel", headers=GLOBEX)).status_code == 404


async def test_cancel_task_and_run(api, rec) -> None:
    run = (await create(api)).json()
    orders, payments = (t["id"] for t in run["tasks"])

    first = await api.post(f"/v1/tasks/{orders}/cancel", headers=ACME)
    assert (first.status_code, first.json()["cancelling"]) == (202, True)
    assert (await api.post(f"/v1/tasks/{orders}/cancel", headers=ACME)).status_code == 202

    await rec.set_task_phase(orders, TaskPhase.CANCELLED, "cancelled before start")
    done = await api.post(f"/v1/tasks/{orders}/cancel", headers=ACME)
    assert (done.status_code, done.json()["state"], done.json()["cancelling"]) == (200, "cancelled", False)

    whole = await api.post(f"/v1/runs/{run['id']}/cancel", headers=ACME)
    assert whole.status_code == 202
    assert {t["id"]: t["cancelling"] for t in whole.json()["tasks"]} == {orders: False, payments: True}

    await rec.set_task_phase(payments, TaskPhase.CANCELLED, "cancelled before start")
    again = await api.post(f"/v1/runs/{run['id']}/cancel", headers=ACME)
    assert (again.status_code, again.json()["state"]) == (200, "cancelled")


async def test_result_and_patch_after_success(api, ingest, rec) -> None:
    run = (await create(api, payload=body("orders"))).json()
    task_id = run["tasks"][0]["id"]
    assert (await api.get(f"/v1/tasks/{task_id}/patch", headers=ACME)).status_code == 404

    ref = AttemptRef(task_id, 1)
    await rec.insert_attempt(ref)
    report = RunnerReport(
        digest=OutcomeDigest(exit_code=ExitCode.OK, status="succeeded"),
        base_sha="a" * 40,
        patch="diff --git a/x b/x\n",
        summary="Implemented orders.",
        files_changed=2,
        verification_passed=True,
    )
    assert (await ingest.put(f"/internal/v1/attempts/{task_id}/1/report", json=report.model_dump(mode="json"), headers=grant(task_id))).status_code == 204
    await rec.finalize(ref, Outcome(kind=OutcomeKind.SUCCEEDED))
    await rec.set_task_phase(task_id, TaskPhase.PUBLISHING, "")
    publishing = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert (publishing["state"], publishing["result"]) == ("publishing", None)

    await rec.set_published(ref, "c" * 40)
    await rec.set_task_phase(task_id, TaskPhase.SUCCEEDED, "")
    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert view["state"] == "succeeded"
    assert view["attempt"] == 1
    assert view["result"] == {
        "branch": f"aidlc/{task_id}",
        "head_sha": "c" * 40,
        "summary": "Implemented orders.",
        "files_changed": 2,
        "verification_passed": True,
    }
    patch = await api.get(f"/v1/tasks/{task_id}/patch", headers=ACME)
    assert (patch.status_code, patch.text) == (200, "diff --git a/x b/x\n")
    assert (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).json()["state"] == "succeeded"

    changed = report.model_copy(update={"patch": "diff --git a/y b/y\n"}).model_dump(mode="json")
    frozen = await ingest.put(f"/internal/v1/attempts/{task_id}/1/report", json=changed, headers=grant(task_id))
    assert frozen.status_code == 409


async def test_ingest_checks_the_grant(api, ingest, deps) -> None:
    task_id = (await create(api, payload=body("orders"))).json()["tasks"][0]["id"]
    url = f"/internal/v1/attempts/{task_id}/1/events"
    events = {"events": [{"seq": i, "ts": "2026-10-25T12:00:00Z", "type": "agent.message", "data": {"i": i}} for i in range(3)]}

    assert (await ingest.post(url, json=events)).status_code == 401
    assert (await ingest.post(url, json=events, headers={"Authorization": "Bearer junk"})).status_code == 401
    assert (await ingest.post(url, json=events, headers=grant(task_id, exp_in=-5))).status_code == 401
    _, other_public = new_keypair()
    forged_deps = Deps(deps.store, deps.hub, other_public, deps.claude_available)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=build_ingest_app(forged_deps)), base_url="http://i") as c:
        assert (await c.post(url, json=events, headers=grant(task_id))).status_code == 401
    assert (await ingest.post(url, json=events, headers=grant(task_id, attempt_no=2))).status_code == 403
    assert (await ingest.post(url, json=events, headers=grant("0" * 26))).status_code == 403
    assert (await ingest.post(f"/internal/v1/attempts/{'0' * 26}/1/events", json=events, headers=grant("0" * 26))).status_code == 404

    assert (await ingest.post(url, json=events, headers=grant(task_id))).status_code == 204
    assert (await ingest.post(url, json=events, headers=grant(task_id))).status_code == 204
    stored = await deps.store.events_after((await deps.store.task("acme", task_id)).run_id, 0)
    assert [e.seq for e in stored] == [0, 1, 2]

    naive = {"events": [{"seq": 9, "ts": "2026-10-25T12:00:00", "type": "agent.message"}]}
    assert (await ingest.post(url, json=naive, headers=grant(task_id))).status_code == 422
    bad_type = {"events": [{"seq": 9, "ts": "2026-10-25T12:00:00Z", "type": "rm -rf"}]}
    assert (await ingest.post(url, json=bad_type, headers=grant(task_id))).status_code == 422


async def test_healthz(api, ingest) -> None:
    assert (await api.get("/healthz")).json() == {"ok": True}
    assert (await ingest.get("/healthz")).json() == {"ok": True}


@asynccontextmanager
async def serve(app):
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning"))
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        server.force_exit = True
        await task


class SseReader:
    def __init__(self, response: httpx.Response) -> None:
        self.lines = response.aiter_lines()

    async def next(self, timeout: float = 5) -> dict:
        event: dict = {}
        while True:
            line = await asyncio.wait_for(anext(self.lines), timeout)
            if line == "" and event:
                return event
            if line.startswith(":") or not line:
                continue
            field, _, value = line.partition(": ")
            event[field] = json.loads(value) if field == "data" else value


async def test_sse_snapshot_then_live_state_and_events_and_resume(api, ingest, rec, deps, clean) -> None:
    run = (await create(api)).json()
    orders = run["tasks"][0]["id"]
    await ingest.post(
        f"/internal/v1/attempts/{orders}/1/events",
        json={"events": [{"seq": 0, "ts": "2026-10-25T12:00:00Z", "type": "runner.started"}]},
        headers=grant(orders),
    )
    hub_task = asyncio.create_task(deps.hub.run(clean["api"]))
    try:
        async with serve(build_public_app(deps)) as base, httpx.AsyncClient(base_url=base, timeout=10) as http:
            async with http.stream("GET", f"/v1/runs/{run['id']}/events", headers=ACME) as response:
                assert response.headers["content-type"].startswith("text/event-stream")
                sse = SseReader(response)
                snapshot = [await sse.next(), await sse.next()]
                assert [(e["event"], e["data"]["key"], e["data"]["state"]) for e in snapshot] == [
                    ("state", "orders", "queued"),
                    ("state", "payments", "queued"),
                ]
                started = await sse.next()
                assert (started["event"], started["data"]["seq"], started["data"]["key"]) == ("runner.started", 0, "orders")
                first_id = int(started["id"])

                while not deps.hub.subscribers:
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.2)
                await rec.set_task_phase(orders, TaskPhase.RUNNING, "")
                live = await sse.next()
                assert (live["event"], live["data"]["id"], live["data"]["state"]) == ("state", orders, "running")

                await ingest.post(
                    f"/internal/v1/attempts/{orders}/1/events",
                    json={"events": [{"seq": 1, "ts": "2026-10-25T12:00:01Z", "type": "agent.message", "data": {"text": "hi"}}]},
                    headers=grant(orders),
                )
                message = await sse.next()
                assert (message["event"], message["data"]["data"]) == ("agent.message", {"text": "hi"})
                assert int(message["id"]) > first_id

            resume = {**ACME, "Last-Event-ID": str(first_id)}
            async with http.stream("GET", f"/v1/runs/{run['id']}/events", headers=resume) as response:
                sse = SseReader(response)
                snapshot = [await sse.next(), await sse.next()]
                assert {e["data"]["key"]: e["data"]["state"] for e in snapshot} == {"orders": "running", "payments": "queued"}
                replayed = await sse.next()
                assert (replayed["event"], replayed["id"]) == ("agent.message", message["id"])
                with pytest.raises(TimeoutError):
                    await sse.next(timeout=0.5)

            other = await http.get(f"/v1/runs/{run['id']}/events", headers=GLOBEX)
            assert other.status_code == 404
    finally:
        hub_task.cancel()
