"""dispatch-api: FastAPI. Two listeners in one process:
  :8080  public  /v1/...        (AIDLC app; OIDC bearer -> tenant)        role: api
  :8081  ingest  /ingest/v1/... (sandboxes only; NetworkPolicy + grant)   role: ingest

The API never talks to Kubernetes. It writes intent to Postgres and NOTIFYs the
reconciler. Wire models live here; they are parsed into domain types immediately.
"""
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, Field
from sse_starlette.sse import EventSourceResponse

from contract.runner_contract import AgentSpec, RepoRef, RunnerEvent, RunnerReport
from dispatch.domain import Limits, TaskPhase

public = APIRouter(prefix="/v1")
ingest = APIRouter(prefix="/ingest/v1")


# --------------------------------------------------------------------------- wire models

class TaskRequest(BaseModel):
    key: str                                   # stable per run, e.g. AIDLC unit name "orders"
    repo: RepoRef
    instruction: str
    context_files: list[str] = []
    agent: AgentSpec = AgentSpec()
    limits: Limits = Limits()
    verify_commands: list[str] = []


class CreateRunRequest(BaseModel):
    tasks: list[TaskRequest] = Field(min_length=1)
    labels: dict[str, str] = {}
    callback_url: str | None = None            # webhook: phase 2, not in PoC


class ResultView(BaseModel):
    branch: str
    head_sha: str | None
    summary: str | None
    files_changed: int | None
    patch_url: str | None                      # /v1/tasks/{id}/patch when a patch was reported
    cost_usd_estimate: float | None
    artifacts: list[str] = []                  # names; GET /v1/tasks/{id}/artifacts/{name}


class TaskView(BaseModel):
    id: str
    key: str
    state: TaskPhase
    cancelling: bool
    reason: str
    attempt: int | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    result: ResultView | None                  # present iff state is terminal and something was produced


class RunView(BaseModel):
    id: str
    state: Literal["running", "succeeded", "failed", "partial", "cancelled"]
    counts: dict[TaskPhase, int]
    tasks: list[TaskView]
    created_at: datetime


# --------------------------------------------------------------------------- public routes

@public.post("/runs", status_code=201)
async def create_run(
    body: CreateRunRequest,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=8, max_length=128)],
    request: Request,
) -> RunView:
    """
    TODO:
      tenant = auth(request)                                  # OIDC -> tenant id
      specs = [TaskSpec(**t) for t in body.tasks]             # domain validation
      enforce tenant caps: len(specs) <= max_tasks_per_run, timeout <= max_timeout_s,
        agent.kind == claude_code requires settings.llm_enabled (Secret present) else 422 agent_unavailable
      run_id, created = writes.create_run(tenant, idempotency_key, sha256(canonical(body)), specs, ...)
        IdempotencyMismatch -> 422
      return 201 if created else 200, with the CURRENT RunView (replay returns live state, not a stale copy)
    """
    raise NotImplementedError


@public.get("/runs/{run_id}")
async def get_run(run_id: str) -> RunView: raise NotImplementedError


@public.get("/tasks/{task_id}")
async def get_task(task_id: str) -> TaskView: raise NotImplementedError


@public.post("/tasks/{task_id}/cancel", status_code=202)
async def cancel_task(task_id: str) -> TaskView:
    """Idempotent. 202 with cancelling=true, or 200 with the terminal view if already terminal."""
    raise NotImplementedError


@public.post("/runs/{run_id}/cancel", status_code=202)
async def cancel_run(run_id: str) -> RunView: raise NotImplementedError


@public.post("/tasks/{task_id}/retry", status_code=201)
async def retry_task(
    task_id: str, idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
) -> RunView:
    """Only from failed / timed_out / cancelled. Creates a new single-task run (see store.create_retry)."""
    raise NotImplementedError


@public.get("/runs/{run_id}/events")
async def run_events(run_id: str, request: Request) -> EventSourceResponse:
    """SSE. On connect: one `state` event per task (current TaskView snapshot), then runner
    events after Last-Event-ID. Event id = "<task_id>:<attempt_no>:<seq>" for runner events;
    `state` events carry no id (snapshots are idempotent, always re-sent on reconnect).
    Fed by LISTEN task_status / task_events; a hub per process fans out to subscribers."""
    raise NotImplementedError


@public.get("/tasks/{task_id}/events")
async def task_events(task_id: str, request: Request) -> EventSourceResponse: raise NotImplementedError


@public.get("/tasks/{task_id}/patch")
async def task_patch(task_id: str) -> str: raise NotImplementedError


# --------------------------------------------------------------------------- ingest routes (sandbox -> control plane)

@ingest.post("/attempts/{attempt}/events", status_code=204)
async def post_events(attempt: str, events: list[RunnerEvent], request: Request) -> None:
    """grant = verifier.verify(bearer, 'report'); require grant.att == attempt.
    Max 500 events / 1 MiB per batch. Idempotent by (task, attempt, seq)."""
    raise NotImplementedError


@ingest.put("/attempts/{attempt}/report", status_code=204)
async def put_report(attempt: str, report: RunnerReport, request: Request) -> None:
    """Same auth. Upsert. NOTIFY task_changed so the reconciler re-evaluates promptly."""
    raise NotImplementedError
