"""Postgres ledger: the only owner of runs, tasks, attempts, events, and artifacts.

Rules:
- `apply` is the only way a task changes state. It locks the row, calls lifecycle.decide,
  writes the next snapshot + a task.state event, and NOTIFYs, all in one transaction.
- Reads (views, event pages) are served straight from here by the HTTP layer.
- The ledger never talks to Redis or Kubernetes. It stores `WorkloadRef` as opaque columns.

Schema: see ../schema.sql.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import datetime

from .domain import (
    Active,
    ArtifactRef,
    ClaimGrant,
    CreateRunRequest,
    EventAck,
    EventId,
    EventView,
    Queued,
    RunId,
    RunnerEventBatch,
    RunView,
    TaskId,
    TaskView,
    TenantId,
    WorkloadRef,
)
from .lifecycle import Decision, Policy, Signal


class IdempotencyMismatch(Exception):
    """Same Idempotency-Key, different request body -> HTTP 422."""


class ConcurrencyKeyBusy(Exception):
    """A non-terminal task already holds this (tenant, concurrency_key) -> HTTP 409 with its id."""

    def __init__(self, existing: TaskId) -> None:
        self.existing = existing


@dataclass(frozen=True)
class AttemptCtx:
    """What a valid lease resolves to. Built only by `authorize`."""

    tenant: TenantId
    task_id: TaskId
    attempt: int


@dataclass(frozen=True)
class EventScope:
    run_id: RunId | None = None
    task_id: TaskId | None = None


class Ledger:
    def __init__(self, pool: object, policy: Policy) -> None:  # pool: asyncpg.Pool
        self._pool = pool
        self._policy = policy

    # -- runs -----------------------------------------------------------------------------

    async def create_run(
        self, tenant: TenantId, idempotency_key: str, req: CreateRunRequest
    ) -> tuple[RunView, bool]:
        """Returns (view, created). Replays return the stored run with created=False.

        TODO (one tx):
          h = sha256(canonical_json(req))
          INSERT INTO idempotency_keys(tenant, key, request_sha256) ON CONFLICT DO NOTHING RETURNING
          if conflict: row = SELECT ...; if row.request_sha256 != h -> IdempotencyMismatch
                       return (await self.run_view(tenant, row.run_id), False)
          INSERT run; INSERT tasks (state=queued, next_attempt=1)
            unique-violation on tasks_concurrency_key_live -> ConcurrencyKeyBusy(existing)
          INSERT task.state events (queued); NOTIFY run_events
        """
        raise NotImplementedError

    async def run_view(self, tenant: TenantId, run_id: RunId) -> RunView:
        """RunState derived from task states here; never stored."""
        raise NotImplementedError

    async def task_view(self, tenant: TenantId, task_id: TaskId) -> TaskView:
        raise NotImplementedError

    async def run_task_ids(self, tenant: TenantId, run_id: RunId) -> Sequence[TaskId]:
        raise NotImplementedError

    # -- the single state-transition entry point --------------------------------------------

    async def apply(self, task_id: TaskId, signal: Signal, now: datetime) -> Decision | None:
        """SELECT ... FOR UPDATE -> decide() -> UPDATE + INSERT event + NOTIFY -> COMMIT.

        Called only by service.Dispatcher, which runs the returned effects after commit.
        """
        raise NotImplementedError

    # -- claim -----------------------------------------------------------------------------

    async def grant_for_workload(self, workload: WorkloadRef, new_lease_hash: bytes) -> ClaimGrant | None:
        """Idempotent claim replay: if this workload already holds a STARTING attempt (the HTTP
        response was lost and the init container retried), rotate the lease hash and return the
        same grant. The old lease was never usable by anyone but this pod, so rotation is safe."""
        raise NotImplementedError

    async def build_grant(self, task_id: TaskId, lease_plaintext: str) -> ClaimGrant:
        """Called right after apply(Claimed) returned a decision. Reads spec + deadline."""
        raise NotImplementedError

    # -- runner traffic (lease-authenticated) ---------------------------------------------

    async def authorize(self, lease: str) -> AttemptCtx | None:
        """Valid iff sha256(lease) matches the task's *current* attempt and the task is Active.
        No revocation list: terminal/requeue transitions invalidate leases by construction."""
        raise NotImplementedError

    async def ingest(self, ctx: AttemptCtx, batch: RunnerEventBatch) -> EventAck:
        """INSERT ... ON CONFLICT (task_id, attempt, runner_seq) DO NOTHING; bump last_seen_at;
        NOTIFY. Retried batches are harmless. Returns the highest contiguous seq stored."""
        raise NotImplementedError

    async def put_artifact(
        self, ctx: AttemptCtx, kind: str, body: AsyncIterator[bytes], max_bytes: int
    ) -> ArtifactRef:
        """Idempotent by (task, attempt, kind, sha256). PoC: bytea row. Prod: presigned S3 PUT."""
        raise NotImplementedError

    async def resolve_artifact(self, ctx: AttemptCtx, sha256: str) -> ArtifactRef | None:
        raise NotImplementedError

    # -- reads for SSE -----------------------------------------------------------------------

    async def events_after(self, scope: EventScope, after: EventId, limit: int) -> Sequence[EventView]:
        raise NotImplementedError

    async def wait_for_events(self, scope: EventScope, timeout_s: float) -> None:
        """LISTEN run_events; returns on a matching NOTIFY or timeout. NOTIFY is a doorbell;
        the events table is the record. Lost notifications cost at most `timeout_s` latency."""
        raise NotImplementedError

    # -- reconciler queries ----------------------------------------------------------------

    async def queued(self) -> Sequence[Queued]:
        raise NotImplementedError

    async def active(self) -> Sequence[Active]:
        raise NotImplementedError

    async def queued_past_ttl(self, now: datetime) -> Sequence[TaskId]:
        raise NotImplementedError

    async def attempt_for_workload(self, workload_name: str) -> tuple[TaskId, int] | None:
        """Job name -> (task, attempt). This row is the *only* Job->task mapping that code reads.
        Jobs that never claimed (idle exits) have no row and are ignored."""
        raise NotImplementedError

    async def current_workloads(self) -> frozenset[str]:
        """Workload names of all Active attempts. Anything live outside this set gets terminated."""
        raise NotImplementedError
