"""dispatch-api: the public API on :8080 and sandbox ingest on :8081, in one process as role aidlc_api.

The API never talks to Kubernetes. It writes intent to Postgres and NOTIFYs; the reconciler acts.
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

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from aidlc.contracts import AgentKind, RunnerEvent, RunnerReport
from aidlc.dispatch.domain import TaskPhase, TaskSpec, derive_run_state, work_branch
from aidlc.dispatch.store import (
    ApiStore,
    IdempotencyMismatch,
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


class ResultView(BaseModel):
    branch: str
    head_sha: str
    summary: str
    files_changed: int
    verification_passed: bool | None


class TaskView(BaseModel):
    id: str
    run_id: str
    key: str
    state: TaskPhase
    reason: str
    attempt: int | None
    cancelling: bool
    created_at: datetime
    finished_at: datetime | None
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
    result = None
    if t.phase is TaskPhase.SUCCEEDED and t.published_sha and t.report is not None:
        result = ResultView(
            branch=work_branch(t.id),
            head_sha=t.published_sha,
            summary=t.report.get("summary", ""),
            files_changed=t.report.get("files_changed", 0),
            verification_passed=t.report.get("verification_passed"),
        )
    return TaskView(
        id=t.id,
        run_id=t.run_id,
        key=t.key,
        state=t.phase,
        reason=t.phase_reason,
        attempt=t.attempt_no,
        cancelling=t.cancel_requested_at is not None and not t.phase.terminal,
        created_at=t.created_at,
        finished_at=t.terminal_at,
        result=result,
    )


def run_view(r: RunRecord) -> RunView:
    return RunView(
        id=r.id,
        state=derive_run_state([t.phase for t in r.tasks]),
        labels=r.labels,
        created_at=r.created_at,
        tasks=[task_view(t) for t in r.tasks],
    )


def request_sha256(body: object) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def respond(view: BaseModel, status: int) -> JSONResponse:
    return JSONResponse(view.model_dump(mode="json"), status_code=status)


# --------------------------------------------------------------------------- notifications fan-out


class Hub:
    """Fans Postgres notifications out to SSE subscribers. ('*', '*') means: you may have missed some."""

    CHANNELS = ("task_changed", "task_status", "task_events")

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

    async def run(self, dsn: str) -> None:
        await listen_forever(dsn, self.CHANNELS, self.publish, self.resync)


# --------------------------------------------------------------------------- apps


@dataclass
class Deps:
    store: ApiStore
    hub: Hub
    grant_verify_key: bytes
    claude_available: Callable[[], Awaitable[bool]]


def claude_probe(url: str | None) -> Callable[[], Awaitable[bool]]:
    async def available() -> bool:
        if not url:
            return False
        try:
            async with httpx.AsyncClient(timeout=3) as http:
                response = await http.get(url)
            return response.status_code == 200 and response.json().get("claude") is True
        except (httpx.HTTPError, ValueError):
            return False

    return available


def _healthz(deps: Deps):
    async def healthz() -> JSONResponse:
        try:
            await deps.store.ping()
        except Exception as exc:  # noqa: BLE001 - any database failure means not ready
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
        return JSONResponse({"ok": True})

    return healthz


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

    @app.post("/v1/runs")
    async def create_run(request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        key = request.headers.get("idempotency-key", "")
        if not 1 <= len(key) <= 200:
            raise HTTPException(400, "Idempotency-Key header required (1..200 chars)")
        try:
            raw = await request.json()
            body = CreateRunRequest.model_validate(raw)
        except ValueError as exc:
            errors = exc.errors(include_url=False) if isinstance(exc, ValidationError) else str(exc)
            return JSONResponse({"error": "invalid_body", "detail": errors}, status_code=422)
        digest = request_sha256(raw)

        existing = await store.existing_run(tenant.id, key)
        if existing is not None:
            if existing[1] != digest:
                raise HTTPException(422, "Idempotency-Key reused with a different body")
            return respond(run_view(await store.run(tenant.id, existing[0])), 200)

        keys = [t.key for t in body.tasks]
        if len(set(keys)) != len(keys):
            raise HTTPException(422, "task keys must be unique within a run")
        if over := [t.key for t in body.tasks if t.limits.timeout_s > tenant.max_timeout_s]:
            raise HTTPException(422, f"timeout_s above the tenant limit {tenant.max_timeout_s}: {over}")
        if any(t.agent.kind is AgentKind.CLAUDE_CODE for t in body.tasks) and not await deps.claude_available():
            return JSONResponse(
                {"error": "agent_unavailable", "detail": "claude_code needs the llm-gateway provider key"}, status_code=422
            )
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
        task = await store.task(tenant.id, task_id)
        if task is None:
            raise HTTPException(404, "task not found")
        return respond(task_view(task), 200)

    @app.post("/v1/tasks/{task_id}/cancel")
    async def cancel_task(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        task = await store.task(tenant.id, task_id)
        if task is None:
            raise HTTPException(404, "task not found")
        if task.phase.terminal:
            return respond(task_view(task), 200)
        await store.request_cancel(tenant.id, task_id=task_id)
        return respond(task_view(await store.task(tenant.id, task_id)), 202)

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

    @app.get("/v1/tasks/{task_id}/patch")
    async def get_patch(task_id: str, request: Request) -> PlainTextResponse:
        tenant = await tenant_of(request)
        patch = await store.patch(tenant.id, task_id)
        if patch is None:
            raise HTTPException(404, "no patch reported")
        return PlainTextResponse(patch, media_type="text/x-diff")

    @app.get("/v1/runs/{run_id}/events")
    async def run_events(run_id: str, request: Request) -> StreamingResponse:
        tenant = await tenant_of(request)
        if await store.run(tenant.id, run_id) is None:
            raise HTTPException(404, "run not found")
        try:
            cursor = int(request.headers.get("last-event-id", "0"))
        except ValueError:
            cursor = 0
        return StreamingResponse(
            _event_stream(deps, tenant.id, run_id, cursor),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app


def _sse(event: str, data: object, event_id: int | None = None) -> str:
    head = f"id: {event_id}\n" if event_id is not None else ""
    return f"{head}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def _event_stream(deps: Deps, tenant_id: str, run_id: str, cursor: int) -> AsyncIterator[str]:
    """A `state` snapshot per task on connect, then live states and runner events after `cursor`."""
    store = deps.store
    with deps.hub.subscribe() as queue:
        run = await store.run(tenant_id, run_id)
        keys = {t.id: t.key for t in run.tasks}

        async def states(task_ids: set[str] | None = None) -> AsyncIterator[str]:
            current = await store.run(tenant_id, run_id)
            for t in current.tasks:
                if task_ids is None or t.id in task_ids:
                    yield _sse("state", task_view(t).model_dump(mode="json"))

        async def events() -> AsyncIterator[str]:
            nonlocal cursor
            while batch := await store.events_after(run_id, cursor):
                for e in batch:
                    cursor = e.id
                    data = {"task_id": e.task_id, "key": keys[e.task_id], "attempt": e.attempt_no, "seq": e.seq,
                            "ts": e.ts.isoformat(), "type": e.type, "data": e.data}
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
            elif payload not in keys:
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

    def grant_for(request: Request, task_id: str, attempt_no: int) -> AttemptGrant:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "grant required")
        try:
            grant = verify(token, deps.grant_verify_key)
        except (GrantError, ValidationError):
            raise HTTPException(401, "invalid or expired grant") from None
        if (grant.task_id, grant.attempt_no) != (task_id, attempt_no):
            raise HTTPException(403, "grant is for another attempt")
        return grant

    @app.post("/internal/v1/attempts/{task_id}/{attempt_no}/events", status_code=204)
    async def post_events(task_id: str, attempt_no: int, request: Request) -> None:
        grant_for(request, task_id, attempt_no)
        try:
            batch = EventBatch.model_validate_json(await request.body())
            rows = [(e.seq, datetime.fromisoformat(e.ts), e.type, e.data) for e in batch.events]
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if any(ts.tzinfo is None for _, ts, _, _ in rows):
            raise HTTPException(422, "event ts needs a UTC offset")
        try:
            await store.append_events(task_id, attempt_no, rows)
        except UnknownTask:
            raise HTTPException(404, "unknown task") from None

    @app.put("/internal/v1/attempts/{task_id}/{attempt_no}/report", status_code=204)
    async def put_report(task_id: str, attempt_no: int, request: Request) -> None:
        grant_for(request, task_id, attempt_no)
        try:
            report = RunnerReport.model_validate_json(await request.body())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        try:
            await store.put_report(task_id, attempt_no, report)
        except UnknownTask:
            raise HTTPException(404, "unknown task") from None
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
    pool = await create_pool(dsn, min_size=1, max_size=10)
    hub = Hub()
    deps = Deps(ApiStore(pool), hub, verify_key, claude_probe(os.environ.get("CLAUDE_AVAILABLE_URL")))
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
