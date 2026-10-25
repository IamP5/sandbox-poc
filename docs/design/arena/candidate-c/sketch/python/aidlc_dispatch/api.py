"""HTTP surface. Seven endpoints, no k8s types in any signature. The API holds NO sandbox-creating credentials:
it can create/read/cancel AgentTask CRs and read pod logs, nothing else.

Views are projections of TaskRecord; there is no second model to keep in sync (derive, don't sync).
"""
from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, FastAPI, Header, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from .contracts import Phase, Reason, ResultEnvelope, RunRequest
from .store import TaskRecord


class TaskView(BaseModel):
    task_id: str
    run_id: str
    client_ref: str
    state: Phase
    reason: Reason | None
    message: str | None
    cancel_requested: bool
    seq: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    result: ResultEnvelope | None  # branch, head_sha, summary, cost: the only thing the app needs to read back

    @classmethod
    def of(cls, r: TaskRecord) -> "TaskView":
        raise NotImplementedError


class RunView(BaseModel):
    run_id: str
    state: str  # derived: creating | queued | running | succeeded | partial | failed | cancelled  (never stored)
    counts: dict[Phase, int]
    complete: bool  # len(tasks) == run_size; False only while a POST is mid-flight or half-crashed
    tasks: list[TaskView]

    @classmethod
    def of(cls, tasks: list[TaskRecord]) -> "RunView":
        raise NotImplementedError  # TODO: pure reduce over phases; run_size from spec.run_size


router = APIRouter(prefix="/v1")


@router.post("/runs", status_code=201)
async def create_run(req: RunRequest, request: Request, response: Response,
                     idempotency_key: Annotated[str, Header(min_length=8, max_length=128)]) -> RunView:
    """201 new, 200 replay, 422 same key + different payload / unknown profile / stub in prod profile."""
    raise NotImplementedError  # tenant from auth -> dispatch.create_run -> RunView.of


@router.get("/runs/{run_id}")
async def get_run(run_id: str, request: Request) -> RunView: raise NotImplementedError


@router.post("/runs/{run_id}/cancel", status_code=202)
async def cancel_run(run_id: str, request: Request) -> RunView:
    raise NotImplementedError  # list_run -> request_cancel each non-terminal (idempotent; partial failure => client retries)


@router.get("/tasks/{task_id}")
async def get_task(task_id: str, request: Request) -> TaskView: raise NotImplementedError


@router.post("/tasks/{task_id}/cancel", status_code=202)
async def cancel_task(task_id: str, request: Request) -> TaskView:
    raise NotImplementedError  # store.request_cancel; terminal task => unchanged view, still 202


@router.get("/runs/{run_id}/events")
async def run_events(run_id: str, request: Request) -> StreamingResponse:
    """SSE, snapshot-first: `event: task` with a full TaskView per change, preceded by the current state of every
    task. Clients dedupe on (task_id, seq). Reconnect = new snapshot; no Last-Event-ID replay log to maintain.
    Keep-alive comment every 15s. 410 from the watch => relist and continue."""
    raise NotImplementedError


@router.get("/tasks/{task_id}/logs")
async def task_logs(task_id: str, request: Request, follow: bool = False) -> StreamingResponse:
    """NDJSON from the pod while it exists (LogReader). After GC: 410 Gone. Not durable in the PoC (see risks)."""
    raise NotImplementedError


internal = APIRouter(prefix="/internal")


@internal.get("/load")
async def load() -> dict[str, int]:
    """For KEDA's metrics-api scaler only (NetworkPolicy: keda namespace). {"live_sandboxes": n, "queued": m}"""
    raise NotImplementedError


def create_app() -> FastAPI:
    raise NotImplementedError  # wire K8sTaskStore (RBAC: AgentTasks + pods/log), Profiles, auth dependency, routers
