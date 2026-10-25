"""The provider seam. Sits BELOW the reconciler and ABOVE any runtime.

A backend runs one attempt of the runner image to completion, in isolation, under
the backend's own admission control, and reports what it sees. It does NOT know
about tasks, retries, cancellation policy, tenants' business rules, or the DB.
Those live in domain.decide (pure) and the reconciler (shell).

Why run-to-completion and not the exec/files "sandbox session" verbs from
research 03: the AIDLC caller wants a task result, not a shell. The runner image
already encapsulates clone -> agent -> verify -> push -> report, and the runner
contract (contract/runner_contract.py) is what ports across providers. A session
API would push that orchestration up into the control plane and make it
provider-chatty (N round trips per task through a remote exec API).
"""
from __future__ import annotations

from typing import AsyncIterator, Protocol

from pydantic import BaseModel, ConfigDict

from contract.runner_contract import RunnerInput
from dispatch.domain import AttemptRef, Observation, TenantId


class SandboxProfile(BaseModel):
    """Isolation knobs, named in config ("poc-runc", "poc-gvisor", "prod-gvisor", "prod-kata").
    Callers never choose isolation; the tenant's config does. Each backend maps it."""
    model_config = ConfigDict(frozen=True)
    name: str
    runtime_class: str | None          # None on kind/runc; "gvisor" prod
    cpu_request: str = "500m"
    cpu_limit: str = "2"
    memory: str = "2Gi"
    workspace_size: str = "4Gi"
    image: str = "aidlc/agent-runner:poc"


class AttemptSpec(BaseModel):
    """Everything a backend needs to launch one attempt. Built by the reconciler."""
    model_config = ConfigDict(frozen=True)
    ref: AttemptRef
    tenant: TenantId
    queue: str                         # admission queue id (k8s: Kueue LocalQueue name)
    profile: SandboxProfile
    runner_input: RunnerInput
    grant: str                         # signed AttemptGrant; the only credential the sandbox gets
    hard_deadline_s: int


class BackendCapabilities(BaseModel):
    model_config = ConfigDict(frozen=True)
    atomic_named_create: bool          # True: duplicate ensure() is safe without the leader lock
    native_admission: bool             # True: backend queues/admits; False: backend must gate itself
    max_hard_deadline_s: int


class SandboxBackend(Protocol):
    capabilities: BackendCapabilities

    async def start(self) -> None:
        """Prime the observation cache (list + watch). Reconciler workers start only after this returns."""

    async def ensure(self, spec: AttemptSpec) -> None:
        """Make the attempt exist and eventually run, subject to backend admission.
        Idempotent on spec.ref.name. Never creates a second sandbox for the same name.
        Must be safe to call after the attempt finished (no-op if it exists, any phase)."""

    async def terminate(self, ref: AttemptRef) -> None:
        """Request graceful stop (SIGTERM, grace period, then kill). Idempotent. Returns before
        the sandbox is gone; completion is observed as DELETING -> GONE."""

    async def release(self, ref: AttemptRef) -> None:
        """Outcome is durably recorded; the backend may now garbage-collect. Idempotent."""

    def observe(self, ref: AttemptRef) -> Observation | None:
        """Cached latest observation. None only if never seen since start()."""

    def changes(self) -> AsyncIterator[AttemptRef]:
        """Stream of refs whose observation changed (incl. GONE). Includes a full resync
        periodically so a missed event self-heals."""

    def managed_refs(self) -> list[AttemptRef]:
        """Every attempt the backend currently holds. Used for orphan detection."""
