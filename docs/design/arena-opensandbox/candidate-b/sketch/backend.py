"""The provider seam: give me a box, start the session runner in it, tell me what you observe, take it away.

A backend knows nothing about tasks, turns, retries, the database or the fence. It owns one fact: how to make a
sandbox named `ref.name` exist exactly once, and how to list what exists. Every method is idempotent on the name.

Two implementations, chosen per tenant (`tenant.backend`, copied to `sandbox.backend` at insert and never changed):
  opensandbox  warm pooled sandboxes, execd, PTY. The interactive backend.                (opensandbox_backend.py)
  k8s_job      today's Job + Kueue. No execd, so no terminal. The batch backend and the fallback if the OpenSandbox
               1.x API (lifecycle spec still 0.1.0) moves under us. It needs four small changes, no new concepts:
                 claim()        creates Job + env Secret exactly as `ensure` does now; `may_create` is ignored (the
                                apiserver's 409 is its own fence); provider_id = the Job name
                 start_runner() no-op: the Job's container command is already `python -m aidlc.runner session`
                 observe_all()  Complete -> STOPPED, Failed -> FAILED, suspended -> PENDING; no digest is read
                 activeDeadlineSeconds = lease deadline; no termination-log handling
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

from pydantic import BaseModel, ConfigDict

from aidlc.domain import Observation, SandboxRef


class BackendCaps(BaseModel):
    """Surfaced on the task view so the app greys out what this tenant's backend cannot do."""

    model_config = ConfigDict(frozen=True)
    terminal: bool
    warm_start: bool


class SandboxSpec(BaseModel):
    """Everything a backend needs to claim and start one sandbox. Built by the reconciler from the stored rows."""

    model_config = ConfigDict(frozen=True)
    ref: SandboxRef
    run_id: str
    tenant: str
    pool: str  # opensandbox: Pool CR name ('runner', or 'runner-kiro'); k8s_job: Kueue LocalQueue
    deadline_at: datetime
    runner_env: dict[str, str]  # AIDLC_TASK_ID, AIDLC_GEN, AIDLC_GRANT, INGEST_URL, ... see contracts.py


@dataclass(frozen=True)
class ClaimResult:
    status: Literal["adopted", "created", "busy", "deferred"]
    provider_id: str | None  # set for adopted and created
    # busy:     provider has no capacity; known not to have created anything. Caller releases the fence.
    # deferred: may_create was False and nothing was found. Try again after the fence settles.


class SandboxBackend(Protocol):
    caps: BackendCaps

    async def claim(self, spec: SandboxSpec, may_create: bool) -> ClaimResult:
        """Claim protocol, in this order (the fence itself is the reconciler's: it is a database CAS):
        1. list provider objects labelled aidlc.io/sandbox=<ref.name>. Always. If any: adopt the earliest-created
           (ties: lowest id) and return 'adopted'. Adoption is always safe.
        2. none found and not may_create: return 'deferred'.
        3. none found and may_create: create with that label. Provider 'no capacity' -> 'busy' (nothing was created).
           Any other error or timeout -> raise: the outcome is unknown, the fence stays, and the next claim lists first."""

    async def start_runner(self, spec: SandboxSpec) -> None:
        """Start `python -m aidlc.runner session` with spec.runner_env, once. A second call while the runner lives is
        a no-op because the runner takes a flock. Only called when the sandbox is observed RUNNING."""

    async def terminate(self, ref: SandboxRef) -> None:
        """Stop the sandbox(es) carrying this name. Returns before they are gone. Safe when none exist."""

    async def delete(self, ref: SandboxRef) -> None:
        """Remove everything created for the name. Called only after the outcome is recorded."""

    async def reap(self, ref: SandboxRef, keep: str) -> None:
        """Delete every provider object with this name whose id is not `keep`."""

    async def observe_all(self) -> dict[str, Observation]:
        """One consistent read of everything this backend holds that carries our managed-by label, keyed by name.
        Several provider objects under one name come back as one Observation: provider_id = earliest, rest in extra_ids."""


class Backends:
    """Routes by `sandbox.backend`. The reconciler never branches on a backend name anywhere else."""

    def __init__(self, by_name: dict[str, SandboxBackend]) -> None:
        self.by_name = by_name

    def of(self, name: str) -> SandboxBackend:
        return self.by_name[name]

    async def observe_all(self) -> dict[str, Observation]:
        raise NotImplementedError("merge every backend's map; names are unique across backends because they embed task and gen")
