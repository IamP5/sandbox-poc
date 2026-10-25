"""The provider seam: run one attempt of the runner image to completion and report what is observed.

A backend knows nothing about tasks, retries, cancel policy or the database. Those live in
`domain.decide` and the reconciler. Every method is idempotent on `AttemptRef.name`.
"""
from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, ConfigDict

from aidlc.contracts import RunnerInput
from aidlc.dispatch.domain import AttemptRef, Observation


class AttemptSpec(BaseModel):
    """Everything a backend needs to launch one attempt. Built by the reconciler."""

    model_config = ConfigDict(frozen=True)
    ref: AttemptRef
    run_id: str
    tenant: str
    queue: str  # admission queue (k8s: Kueue LocalQueue name)
    runner_input: RunnerInput
    grant: str  # signed AttemptGrant, the only credential the sandbox receives
    hard_deadline_s: int


class SandboxBackend(Protocol):
    async def ensure(self, spec: AttemptSpec) -> None:
        """Make the attempt exist (admission is the backend's). A second call never makes a second sandbox."""

    async def terminate(self, ref: AttemptRef) -> None:
        """Graceful stop. Returns before the sandbox is gone; that shows up as GONE or a terminal phase."""

    async def delete(self, ref: AttemptRef) -> None:
        """Forget the attempt and everything created for it. Called only after its outcome is recorded."""

    async def observe_all(self) -> dict[str, Observation]:
        """One consistent read of every attempt this backend holds, keyed by `AttemptRef.name`."""
