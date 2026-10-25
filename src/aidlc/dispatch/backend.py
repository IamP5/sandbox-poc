"""The provider seam: claim a sandbox for an attempt, start the runner in it, observe, delete.

A backend knows nothing about tasks, turns, retries or the database. Those live in `domain.decide`
and the reconciler. Because the runner pulls its work, a backend only has to start one process with
env and report what it sees; terminals are a separate capability (`aidlc.dispatch.attach`).
"""
from __future__ import annotations

from typing import Protocol

from aidlc.dispatch.domain import AttemptRef, RunnerState, SandboxObservation


class BackendUnavailable(Exception):
    """The provider did not answer. The tick stops: an empty answer is never read as 'everything is gone'."""


class PoolBusy(Exception):
    """No warm sandbox and the pool is at its cap. The attempt stays queued."""


class SandboxBackend(Protocol):
    async def observe_all(self) -> list[SandboxObservation]:
        """Every sandbox carrying our labels, in one consistent read."""

    async def ensure(self, ref: AttemptRef, pool: str, timeout_s: int) -> str:
        """The oldest sandbox labelled `ref.name`, else a new one claimed from `pool`. Returns its id.
        A lost response can leave a duplicate; the caller binds one id once and reaps the rest."""

    async def start_runner(self, sandbox_id: str, env: dict[str, str]) -> None:
        """Start `python -m aidlc.runner daemon` in the background with `env`. Safe to repeat: the runner's lock."""

    async def runner_state(self, sandbox_id: str) -> RunnerState:
        """Run `python -m aidlc.runner status` in the sandbox."""

    async def delete(self, sandbox_id: str) -> None:
        """Idempotent; an unknown id is success."""
