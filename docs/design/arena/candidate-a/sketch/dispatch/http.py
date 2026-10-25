"""HTTP surface. Two FastAPI apps on two ports so NetworkPolicy can separate them:

  :8080 public    /v1/...          OIDC bearer (PoC: static dev token -> tenant "dev")
  :8081 internal  /internal/v1/... only reachable from aidlc-sandboxes (and llm-gateway)

Handlers are thin: parse -> Dispatcher (writes) or Ledger (reads) -> serialize.
Error mapping: IdempotencyMismatch 422, ConcurrencyKeyBusy 409, ProfileRejected 422,
Unauthenticated 401, unknown/foreign-tenant id 404, missing Idempotency-Key 400.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

from .domain import (
    ClaimRequest,
    ClaimResponse,
    CreateRunRequest,
    EventAck,
    EventId,
    RunId,
    RunnerEventBatch,
    RunnerResult,
    RunView,
    TaskId,
    TaskView,
    TenantId,
)

# ---------------------------------------------------------------------------------------------
# Public :8080
# ---------------------------------------------------------------------------------------------


async def post_run(
    body: CreateRunRequest, idempotency_key: str, tenant: TenantId
) -> tuple[int, RunView]:
    """POST /v1/runs  (header Idempotency-Key required)
    201 + RunView on create; 200 + the same RunView on replay."""
    raise NotImplementedError


async def get_run(run_id: RunId, tenant: TenantId) -> RunView:
    """GET /v1/runs/{run_id}"""
    raise NotImplementedError


async def get_task(task_id: TaskId, tenant: TenantId) -> TaskView:
    """GET /v1/tasks/{task_id}  (outcome includes summary, patch ArtifactRef, usage)"""
    raise NotImplementedError


async def get_artifact(task_id: TaskId, kind: str, tenant: TenantId) -> AsyncIterator[bytes]:
    """GET /v1/tasks/{task_id}/artifacts/{patch|transcript}  -> text/x-diff | application/x-ndjson"""
    raise NotImplementedError


async def post_cancel_task(task_id: TaskId, tenant: TenantId) -> TaskView:
    """POST /v1/tasks/{task_id}/cancel  -> 202 + TaskView (idempotent)"""
    raise NotImplementedError


async def post_cancel_run(run_id: RunId, tenant: TenantId) -> RunView:
    """POST /v1/runs/{run_id}/cancel  -> 202 + RunView (idempotent)"""
    raise NotImplementedError


async def sse_run_events(run_id: RunId, tenant: TenantId, last_event_id: EventId | None) -> AsyncIterator[str]:
    """GET /v1/runs/{run_id}/events   text/event-stream; also /v1/tasks/{task_id}/events.

    TODO loop:
      page = ledger.events_after(scope, last_event_id or 0, 500); emit each as
        id: <event.id>\nevent: <event.kind>\ndata: <json>\n\n
      if run is terminal and page empty: emit `event: run.done` and close
      else await ledger.wait_for_events(scope, timeout_s=15); on timeout emit `: keepalive`
    """
    raise NotImplementedError


# ---------------------------------------------------------------------------------------------
# Internal :8081 (sandbox runners)
# ---------------------------------------------------------------------------------------------


async def post_claim(body: ClaimRequest, authorization: str) -> ClaimResponse:
    """POST /internal/v1/claims   Authorization: Bearer <projected SA token | launch token>
    200 ClaimGrant | 200 NoWork | 401. Safe to retry (replays the same attempt)."""
    raise NotImplementedError


async def post_events(batch: RunnerEventBatch, authorization: str) -> EventAck:
    """POST /internal/v1/attempt/events   Authorization: Bearer <lease>
    401 once the attempt is no longer current (cancelled, timed out, requeued): the runner
    treats 401 as "stop now" and exits. runner.started in the batch triggers STARTING->RUNNING."""
    raise NotImplementedError


async def put_artifact(kind: str, body: AsyncIterator[bytes], authorization: str) -> dict[str, object]:
    """PUT /internal/v1/attempt/artifacts/{patch|transcript}   (<= 10 MiB patch, 50 MiB transcript)"""
    raise NotImplementedError


async def post_result(body: RunnerResult, authorization: str) -> None:
    """POST /internal/v1/attempt/result   204; 401 if lease dead; 400 if patch sha unknown."""
    raise NotImplementedError


async def get_lease_introspect(authorization: str) -> dict[str, object]:
    """GET /internal/v1/lease   used by llm-gateway (cached 30s): {task_id, attempt, model_allow,
    budget_usd}. 401 when the lease no longer authorizes."""
    raise NotImplementedError
