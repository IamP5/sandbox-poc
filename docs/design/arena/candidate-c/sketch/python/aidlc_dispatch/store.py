"""TaskStore: the AgentTask custom resource, behind a typed interface.

Ownership (one writer per field, enforced by CRD subresources + RBAC, not by convention):
  .spec.task    written once by the API at create; immutable (CEL).
  .spec.cancel  one-way latch false -> true, written by the API only (CEL).
  .status       written only by the reconciler through the status subresource.
Dict <-> typed conversion happens here and nowhere else (per boundary-discipline).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import AsyncIterator, Literal, Protocol

from .contracts import StatusPatch, TaskSpec, TaskStatus


@dataclass(frozen=True)
class TaskRecord:
    """Parsed, immutable snapshot of one AgentTask. `resource_version` is the optimistic-lock token."""

    task_id: str
    tenant: str          # == namespace owner; namespace is derived by tenant_namespace()
    uid: str             # CR uid: identity of this incarnation (name can be reused after GC)
    resource_version: str
    created_at: datetime
    spec: TaskSpec
    cancel: bool
    status: TaskStatus


@dataclass(frozen=True)
class Created:
    record: TaskRecord


@dataclass(frozen=True)
class Existing:
    """Create hit AlreadyExists. Caller compares request_hash to tell replay from conflict."""

    record: TaskRecord


class StatusConflict(Exception):
    """resourceVersion precondition failed. Reconciler drops the plan and re-reads next tick."""


def tenant_namespace(tenant: str) -> str:
    raise NotImplementedError  # TODO: PoC: f"tenant-{tenant}" (validated slug); prod: same, one ns per tenant


class TaskStore(Protocol):
    async def create(self, spec: TaskSpec) -> Created | Existing:
        """POST the CR with name=spec.task_id. 409 AlreadyExists -> GET -> Existing. Idempotent by construction."""

    async def get(self, tenant: str, task_id: str) -> TaskRecord | None: ...

    async def list_run(self, tenant: str, run_id: str) -> list[TaskRecord]:
        """Label selector aidlc.io/run-id=<run_id>."""

    async def request_cancel(self, tenant: str, task_id: str) -> TaskRecord:
        """Merge-patch spec.cancel=true. Idempotent; allowed on terminal tasks (no effect there)."""

    async def list_all(self) -> list[TaskRecord]:
        """Reconciler only: every AgentTask in every tenant namespace (label aidlc.io/managed=true)."""

    async def patch_status(self, rec: TaskRecord, patch: StatusPatch) -> TaskRecord:
        """status-subresource update with rec.resource_version; raises StatusConflict. Uses contracts.advance()."""

    async def delete(self, rec: TaskRecord) -> None:
        """Background-propagation delete (ownerReferences cascade to Job + input Secret)."""

    def watch(self, tenant: str, run_id: str | None = None, task_id: str | None = None
              ) -> AsyncIterator[tuple[Literal["ADDED", "MODIFIED", "DELETED"], TaskRecord]]:
        """Resumable CR watch for SSE. 410 Gone -> caller restarts from a fresh list (snapshot-first SSE)."""


class K8sTaskStore:
    """lightkube/kr8s generic-resource implementation of TaskStore (see open question on client choice)."""

    def __init__(self, client: object) -> None:
        raise NotImplementedError
