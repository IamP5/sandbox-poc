"""dispatch-api: the public API on :8080 and sandbox ingest on :8081, in one process as role aidlc_api.

The API never talks to the sandbox provider and holds no key that can reach a sandbox. It writes intent
to Postgres and NOTIFYs; the reconciler acts, and dispatch-attach relays terminals.
Run both listeners with `python -m aidlc.dispatch.api`.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import signal
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from aidlc.contracts import AgentKind, FinalReport, GatewayHealth, RunnerEvent, TurnReport, Wait, agent_available
from aidlc.dispatch.domain import POLL_WAIT_S, TaskPhase, TaskSpec, derive_run_state, work_branch
from aidlc.dispatch.store import (
    ApiStore,
    AttemptGone,
    IdempotencyMismatch,
    Refused,
    ReportFrozen,
    RunRecord,
    TaskRecord,
    Tenant,
    UnknownTask,
    create_pool,
    listen_forever,
)
from aidlc.grant import AttemptGrant, GrantError, verify

log = logging.getLogger(__name__)
MAX_TASKS_PER_RUN = 100
MAX_EVENTS_PER_BATCH = 500
KEEPALIVE_S = 15.0


# --------------------------------------------------------------------------- wire models


class CreateRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    labels: dict[str, str] = {}
    tasks: list[TaskSpec] = Field(min_length=1, max_length=MAX_TASKS_PER_RUN)


class TurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instruction: str = Field(min_length=1, max_length=50_000)
    actor: str = Field(min_length=1, max_length=200)  # the app's authenticated user
    interrupt: bool = False  # stop the running turn and run this one next


class TerminalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    actor: str = Field(min_length=1, max_length=200)
    mode: Literal["control", "view"] = "view"
    takeover: bool = False


class BranchView(BaseModel):
    name: str
    head_sha: str


class TurnView(BaseModel):
    turn_no: int
    actor: str
    state: str
    published_sha: str | None
    summary: str
    verification_passed: bool | None


class TerminalView(BaseModel):
    available: bool
    controller: str | None


class Caps(BaseModel):
    follow_up: bool
    terminal: bool


class ResultView(BaseModel):
    """The batch caller's view of a finished task. Kept so fan-out callers read one field."""

    branch: str
    head_sha: str
    summary: str
    verification_passed: bool | None


class TaskView(BaseModel):
    id: str
    run_id: str
    key: str
    interactive: bool
    state: TaskPhase
    reason: str
    attempt: int | None
    cancelling: bool
    closing: bool
    created_at: datetime
    finished_at: datetime | None
    branch: BranchView | None
    turns: list[TurnView]
    terminal: TerminalView
    caps: Caps
    result: ResultView | None


class RunView(BaseModel):
    id: str
    state: Literal["running", "succeeded", "failed", "partial", "cancelled"]
    labels: dict[str, str]
    created_at: datetime
    tasks: list[TaskView]


class EventBatch(BaseModel):
    events: list[RunnerEvent] = Field(max_length=MAX_EVENTS_PER_BATCH)


def task_view(t: TaskRecord) -> TaskView:
    live = not t.phase.terminal
    branch = BranchView(name=work_branch(t.id), head_sha=t.head_sha) if t.head_sha else None
    result = None
    if t.phase is TaskPhase.SUCCEEDED and branch is not None:
        last = next((u for u in reversed(t.turns) if u.state == "succeeded"), None)
        result = ResultView(branch=branch.name, head_sha=branch.head_sha, summary=last.summary if last else "",
                            verification_passed=last.verification_passed if last else None)
    return TaskView(
        id=t.id, run_id=t.run_id, key=t.key, interactive=t.interactive, state=t.phase, reason=t.phase_reason,
        attempt=t.attempt_no,
        cancelling=t.cancel_requested_at is not None and live,
        closing=(t.close_requested_at is not None or t.phase is TaskPhase.CLOSING) and live,
        created_at=t.created_at, finished_at=t.terminal_at, branch=branch,
        turns=[TurnView(turn_no=u.turn_no, actor=u.actor, state=u.state, published_sha=u.published_sha, summary=u.summary,
                        verification_passed=u.verification_passed) for u in t.turns],
        terminal=TerminalView(available=t.attempt_live and live, controller=t.controller),
        caps=Caps(follow_up=t.interactive and live and t.close_requested_at is None and t.cancel_requested_at is None,
                  terminal=t.attempt_live and live),
        result=result,
    )


def run_view(r: RunRecord) -> RunView:
    return RunView(id=r.id, state=derive_run_state([t.phase for t in r.tasks]), labels=r.labels,
                   created_at=r.created_at, tasks=[task_view(t) for t in r.tasks])


def request_sha256(body: object) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def respond(view: BaseModel, status: int) -> JSONResponse:
    return JSONResponse(view.model_dump(mode="json"), status_code=status)


# --------------------------------------------------------------------------- notifications fan-out


class Hub:
    """Fans Postgres notifications out to SSE subscribers and parked inbox polls.
    ('*', '*') means: you may have missed some."""

    CHANNELS = ("task_changed", "task_status", "task_events", "attempt_inbox")

    def __init__(self) -> None:
        self.subscribers: set[asyncio.Queue] = set()

    def publish(self, channel: str, payload: str) -> None:
        for queue in self.subscribers:
            try:
                queue.put_nowait((channel, payload))
            except asyncio.QueueFull:
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(("*", "*"))

    def resync(self) -> None:
        self.publish("*", "*")

    @contextlib.contextmanager
    def subscribe(self):
        queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self.subscribers.add(queue)
        try:
            yield queue
        finally:
            self.subscribers.discard(queue)

    async def wait_for(self, queue: asyncio.Queue, channel: str, payload: str, timeout: float) -> None:
        """Return on a matching notification (or a resync), or after `timeout`."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while (left := deadline - loop.time()) > 0:
            try:
                ch, p = await asyncio.wait_for(queue.get(), left)
            except TimeoutError:
                return
            if ch == "*" or (ch == channel and p == payload):
                return

    async def run(self, dsn: str) -> None:
        await listen_forever(dsn, self.CHANNELS, self.publish, self.resync)


# --------------------------------------------------------------------------- apps


@dataclass
class Deps:
    store: ApiStore
    hub: Hub
    grant_verify_key: bytes
    gateway_health: Callable[[], Awaitable[GatewayHealth]]
    attach_url: str = "ws://localhost:8082/v1/terminal"
    poll_wait_s: float = POLL_WAIT_S


def gateway_capabilities(path: str | None) -> Callable[[], Awaitable[GatewayHealth]]:
    """Which agents the gateway can serve, from the file the deployment writes next to the provider keys.

    Not a live probe: KEDA scales the gateway to zero when no session is live, and an idle gateway must
    not make every new task look unavailable."""
    async def health() -> GatewayHealth:
        try:
            with open(path or "") as fh:
                return GatewayHealth.model_validate_json(fh.read())
        except (OSError, ValueError):
            return GatewayHealth(ok=False)

    return health


def _healthz(deps: Deps):
    async def healthz() -> JSONResponse:
        try:
            await deps.store.ping()
        except Exception as exc:  # noqa: BLE001 - any database failure means not ready
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
        return JSONResponse({"ok": True})

    return healthz


def _invalid(exc: Exception) -> JSONResponse:
    errors = exc.errors(include_url=False) if isinstance(exc, ValidationError) else str(exc)
    return JSONResponse({"error": "invalid_body", "detail": errors}, status_code=422)


def build_public_app(deps: Deps) -> FastAPI:
    app = FastAPI(title="aidlc dispatch")
    store = deps.store
    app.get("/healthz")(_healthz(deps))

    async def tenant_of(request: Request) -> Tenant:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "bearer token required")
        tenant = await store.tenant_by_token_sha256(hashlib.sha256(token.encode()).hexdigest())
        if tenant is None:
            raise HTTPException(401, "unknown token")
        return tenant

    async def task_or_404(tenant: Tenant, task_id: str) -> TaskRecord:
        task = await store.task(tenant.id, task_id)
        if task is None:
            raise HTTPException(404, "task not found")
        return task

    def idempotency_key(request: Request) -> str:
        key = request.headers.get("idempotency-key", "")
        if not 1 <= len(key) <= 200:
            raise HTTPException(400, "Idempotency-Key header required (1..200 chars)")
        return key

    @app.post("/v1/runs")
    async def create_run(request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        key = idempotency_key(request)
        try:
            raw = await request.json()
            body = CreateRunRequest.model_validate(raw)
        except ValueError as exc:
            return _invalid(exc)
        digest = request_sha256(raw)

        existing = await store.existing_run(tenant.id, key)
        if existing is not None:
            if existing[1] != digest:
                raise HTTPException(422, "Idempotency-Key reused with a different body")
            return respond(run_view(await store.run(tenant.id, existing[0])), 200)

        keys = [t.key for t in body.tasks]
        if len(set(keys)) != len(keys):
            raise HTTPException(422, "task keys must be unique within a run")
        if over := [t.key for t in body.tasks if t.limits.session_timeout_s > tenant.max_timeout_s]:
            raise HTTPException(422, f"session_timeout_s above the tenant limit {tenant.max_timeout_s}: {over}")
        kinds = {t.agent.kind for t in body.tasks}
        health = await deps.gateway_health() if kinds - {AgentKind.STUB} else GatewayHealth(ok=True)
        if missing := sorted(k.value for k in kinds if not agent_available(k, health, tenant.allow_vendor_keys)):
            return JSONResponse({"error": "agent_unavailable", "detail": f"not available for this tenant: {missing}"}, status_code=422)
        try:
            run_id, created = await store.create_run(tenant.id, key, digest, body.labels, body.tasks)
        except IdempotencyMismatch:
            raise HTTPException(422, "Idempotency-Key reused with a different body") from None
        return respond(run_view(await store.run(tenant.id, run_id)), 201 if created else 200)

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        run = await store.run(tenant.id, run_id)
        if run is None:
            raise HTTPException(404, "run not found")
        return respond(run_view(run), 200)

    @app.get("/v1/tasks/{task_id}")
    async def get_task(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        return respond(task_view(await task_or_404(tenant, task_id)), 200)

    @app.post("/v1/tasks/{task_id}/turns")
    async def add_turn(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        key = idempotency_key(request)
        try:
            body = TurnRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        try:
            turn_no = await store.add_turn(tenant.id, task_id, body.instruction, body.actor, body.interrupt, key)
        except UnknownTask:
            raise HTTPException(404, "task not found") from None
        except Refused as exc:
            raise HTTPException(409, str(exc)) from None
        view = task_view(await task_or_404(tenant, task_id))
        return JSONResponse({"turn_no": turn_no, "task": view.model_dump(mode="json")}, status_code=202)

    @app.post("/v1/tasks/{task_id}/close")
    async def close_task(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        task = await task_or_404(tenant, task_id)
        if task.phase.terminal:
            return respond(task_view(task), 200)
        await store.request_close(tenant.id, task_id)
        return respond(task_view(await task_or_404(tenant, task_id)), 202)

    @app.post("/v1/tasks/{task_id}/cancel")
    async def cancel_task(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        task = await task_or_404(tenant, task_id)
        if task.phase.terminal:
            return respond(task_view(task), 200)
        await store.request_cancel(tenant.id, task_id=task_id)
        return respond(task_view(await task_or_404(tenant, task_id)), 202)

    @app.post("/v1/runs/{run_id}/cancel")
    async def cancel_run(run_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        run = await store.run(tenant.id, run_id)
        if run is None:
            raise HTTPException(404, "run not found")
        if all(t.phase.terminal for t in run.tasks):
            return respond(run_view(run), 200)
        await store.request_cancel(tenant.id, run_id=run_id)
        return respond(run_view(await store.run(tenant.id, run_id)), 202)

    @app.post("/v1/tasks/{task_id}/terminal")
    async def terminal_ticket(task_id: str, request: Request) -> JSONResponse:
        """Authorize an attach and mint a single-use 60 s ticket. The browser sends it as the first frame."""
        tenant = await tenant_of(request)
        try:
            body = TerminalRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        task = await task_or_404(tenant, task_id)
        if not task_view(task).caps.terminal:
            raise HTTPException(409, "no live sandbox to attach to")
        if body.mode == "control" and not tenant.terminal_control:
            raise HTTPException(403, "this tenant may only view terminals")
        ticket = await store.create_ticket(task_id, tenant.id, body.actor, body.mode, body.takeover)
        return JSONResponse({"url": deps.attach_url, "ticket": ticket, "expires_in_s": 60, "mode": body.mode}, status_code=201)

    @app.get("/v1/tasks/{task_id}/patch")
    async def get_patch(task_id: str, request: Request) -> PlainTextResponse:
        tenant = await tenant_of(request)
        patch = await store.patch(tenant.id, task_id)
        if patch is None:
            raise HTTPException(404, "no patch reported")
        return PlainTextResponse(patch, media_type="text/x-diff")

    def stream(run_id: str, tenant_id: str, request: Request, task_id: str | None) -> StreamingResponse:
        try:
            cursor = int(request.headers.get("last-event-id", "0"))
        except ValueError:
            cursor = 0
        return StreamingResponse(
            _event_stream(deps, tenant_id, run_id, cursor, task_id),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/v1/runs/{run_id}/events")
    async def run_events(run_id: str, request: Request) -> StreamingResponse:
        tenant = await tenant_of(request)
        if await store.run(tenant.id, run_id) is None:
            raise HTTPException(404, "run not found")
        return stream(run_id, tenant.id, request, None)

    @app.get("/v1/tasks/{task_id}/events")
    async def task_events(task_id: str, request: Request) -> StreamingResponse:
        tenant = await tenant_of(request)
        task = await task_or_404(tenant, task_id)
        return stream(task.run_id, tenant.id, request, task_id)

    return app


def _sse(event: str, data: object, event_id: int | None = None) -> str:
    head = f"id: {event_id}\n" if event_id is not None else ""
    return f"{head}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def _event_stream(deps: Deps, tenant_id: str, run_id: str, cursor: int, only_task: str | None) -> AsyncIterator[str]:
    """A `state` snapshot per task on connect, then live states and runner events after `cursor`."""
    store = deps.store
    with deps.hub.subscribe() as queue:
        run = await store.run(tenant_id, run_id)
        keys = {t.id: t.key for t in run.tasks if only_task is None or t.id == only_task}

        async def states(task_ids: set[str] | None = None) -> AsyncIterator[str]:
            current = await store.run(tenant_id, run_id)
            for t in current.tasks:
                if t.id in keys and (task_ids is None or t.id in task_ids):
                    yield _sse("state", task_view(t).model_dump(mode="json"))

        async def events() -> AsyncIterator[str]:
            nonlocal cursor
            while batch := await store.events_after(run_id, cursor, only_task):
                for e in batch:
                    cursor = e.id
                    data = {"task_id": e.task_id, "key": keys[e.task_id], "attempt": e.attempt_no, "turn_no": e.turn_no,
                            "seq": e.seq, "ts": e.ts.isoformat(), "type": e.type, "data": e.data}
                    yield _sse(e.type, data, e.id)

        async for chunk in states():
            yield chunk
        async for chunk in events():
            yield chunk
        while True:
            try:
                channel, payload = await asyncio.wait_for(queue.get(), KEEPALIVE_S)
            except TimeoutError:
                yield ": keepalive\n\n"
                continue
            if channel == "*":
                async for chunk in states():
                    yield chunk
                async for chunk in events():
                    yield chunk
            elif payload not in keys or channel == "attempt_inbox":
                continue
            elif channel == "task_events":
                async for chunk in events():
                    yield chunk
            else:
                async for chunk in states({payload}):
                    yield chunk


def build_ingest_app(deps: Deps) -> FastAPI:
    app = FastAPI(title="aidlc ingest")
    store = deps.store
    app.get("/healthz")(_healthz(deps))

    async def grant_for(request: Request, task_id: str, attempt_no: int) -> AttemptGrant:
        """Verify the grant, then require the attempt to be the task's live one (410 for a zombie)."""
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "grant required")
        try:
            grant = verify(token, deps.grant_verify_key)
        except (GrantError, ValidationError):
            raise HTTPException(401, "invalid or expired grant") from None
        if (grant.task_id, grant.attempt_no) != (task_id, attempt_no):
            raise HTTPException(403, "grant is for another attempt")
        try:
            await store.check_live(task_id, attempt_no)
        except UnknownTask:
            raise HTTPException(404, "unknown attempt") from None
        except AttemptGone:
            raise HTTPException(410, "attempt is no longer live") from None
        return grant

    base = "/internal/v1/attempts/{task_id}/{attempt_no}"

    @app.get(base + "/input")
    async def get_input(task_id: str, attempt_no: int, request: Request) -> JSONResponse:
        await grant_for(request, task_id, attempt_no)
        return JSONResponse((await store.runner_input(task_id, attempt_no)).model_dump(mode="json"))

    @app.get(base + "/inbox")
    async def inbox(task_id: str, attempt_no: int, request: Request, current: int = 0, ready: int = 0) -> JSONResponse:
        """Long poll. Every call is a heartbeat; a `wait` answer is held until something changes."""
        await grant_for(request, task_id, attempt_no)
        with deps.hub.subscribe() as queue:
            directive = await store.poll(task_id, attempt_no, current or None, bool(ready))
            if isinstance(directive, Wait):
                await deps.hub.wait_for(queue, "attempt_inbox", task_id, deps.poll_wait_s)
                try:
                    await store.check_live(task_id, attempt_no)
                except AttemptGone:
                    raise HTTPException(410, "attempt is no longer live") from None
                directive = await store.poll(task_id, attempt_no, current or None, bool(ready))
        return JSONResponse(directive.model_dump(mode="json"))

    @app.post(base + "/events", status_code=204)
    async def post_events(task_id: str, attempt_no: int, request: Request) -> None:
        await grant_for(request, task_id, attempt_no)
        try:
            batch = EventBatch.model_validate_json(await request.body())
            rows = [(e.seq, datetime.fromisoformat(e.ts), e.type, e.turn_no, e.data) for e in batch.events]
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if any(ts.tzinfo is None for _, ts, _, _, _ in rows):
            raise HTTPException(422, "event ts needs a UTC offset")
        await store.append_events(task_id, attempt_no, rows)

    @app.put(base + "/turns/{turn_no}/report", status_code=204)
    async def put_turn_report(task_id: str, attempt_no: int, turn_no: int, request: Request) -> None:
        await grant_for(request, task_id, attempt_no)
        try:
            report = TurnReport.model_validate_json(await request.body())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if report.turn_no != turn_no:
            raise HTTPException(422, "turn_no in the body differs from the path")
        try:
            await store.put_turn_report(task_id, attempt_no, turn_no, report)
        except UnknownTask as exc:
            raise HTTPException(404, str(exc)) from None
        except ReportFrozen:
            raise HTTPException(409, "turn already published with a different report") from None

    @app.put(base + "/report", status_code=204)
    async def put_report(task_id: str, attempt_no: int, request: Request) -> None:
        await grant_for(request, task_id, attempt_no)
        try:
            report = FinalReport.model_validate_json(await request.body())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        try:
            await store.put_final_report(task_id, attempt_no, report)
        except ReportFrozen:
            raise HTTPException(409, "attempt already finalized with a different report") from None

    return app


# --------------------------------------------------------------------------- process entrypoint


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self):
        # Two servers share one loop; main() owns the signals and stops both.
        yield


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    dsn = os.environ["DATABASE_URL"]
    with open(os.environ["GRANT_VERIFY_KEY_FILE"], "rb") as fh:
        verify_key = fh.read()
    pool = await create_pool(dsn, min_size=1, max_size=20)
    hub = Hub()
    deps = Deps(ApiStore(pool), hub, verify_key, gateway_capabilities(os.environ.get("GATEWAY_CAPABILITIES_FILE")),
                attach_url=os.environ.get("ATTACH_URL", "ws://localhost:8082/v1/terminal"))
    servers = [
        _Server(uvicorn.Config(build_public_app(deps), host="0.0.0.0", port=8080, proxy_headers=False, timeout_graceful_shutdown=5)),
        _Server(uvicorn.Config(build_ingest_app(deps), host="0.0.0.0", port=8081, proxy_headers=False, timeout_graceful_shutdown=5)),
    ]
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: [setattr(s, "should_exit", True) for s in servers])
    hub_task = asyncio.create_task(hub.run(dsn))
    try:
        await asyncio.gather(*(s.serve() for s in servers))
    finally:
        hub_task.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
