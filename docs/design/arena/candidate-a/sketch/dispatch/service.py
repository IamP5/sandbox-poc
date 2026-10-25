"""Dispatcher: the write path. Ledger transition first, backend effects after commit.

Rule for contributors: anything that changes a task goes through `Dispatcher`. Reads go to
`Ledger` directly. If an effect is lost (crash after commit), the reconciler re-derives it from
state, so skipping the Dispatcher delays convergence but cannot corrupt it.
"""

from __future__ import annotations

import hashlib
import secrets
from datetime import datetime

from .backend import LaunchRequest, SandboxBackend
from .domain import (
    AgentKind,
    ClaimGrant,
    ClaimResponse,
    CreateRunRequest,
    NoWork,
    Profile,
    ProfileName,
    RunId,
    RunnerResult,
    RunView,
    TaskId,
    TaskView,
    TenantId,
)
from .ledger import AttemptCtx, Ledger
from .lifecycle import CancelRequested, Claimed, Decision, Effect, EnsureStarted, ResultPosted, RunnerStarted, Signal, Terminate


class ProfileRejected(Exception):
    """Unknown profile, timeout above profile.max_timeout_s, or agent kind not enabled -> 422."""


class Dispatcher:
    def __init__(
        self,
        ledger: Ledger,
        backend: SandboxBackend,
        profiles: dict[ProfileName, Profile],
        claude_available: object,  # async () -> bool; llm-gateway /healthz, cached 30s
        clock: object,  # () -> datetime
    ) -> None:
        self._ledger = ledger
        self._backend = backend
        self._profiles = profiles
        self._claude_available = claude_available
        self._now = clock

    # -- caller-facing writes ---------------------------------------------------------------

    async def create_run(self, tenant: TenantId, idempotency_key: str, req: CreateRunRequest) -> tuple[RunView, bool]:
        """TODO:
          for t in req.tasks: profile exists; t.limits.timeout_s <= profile.max_timeout_s;
                              t.agent.kind in profile.agent_kinds;
                              kind == CLAUDE -> await claude_available() else ProfileRejected
          view, created = await ledger.create_run(...)
          if created: await backend.ensure_started([LaunchRequest(t.task_id, 1, profile) ...])
             # fast path only; if this raises, the reconciler sweep enqueues within 10s
          return view, created
        """
        raise NotImplementedError

    async def cancel_task(self, tenant: TenantId, task_id: TaskId) -> TaskView:
        """Queued -> cancelled at once (its ticket becomes dead and is skipped at claim).
        Starting/Running -> cancelled at once in the ledger + Terminate(Job). The pod gets SIGTERM;
        anything it posts afterwards is rejected because its lease no longer authorizes.
        Terminal -> no-op, returns current view (idempotent). Always 202 + view."""
        raise NotImplementedError

    async def cancel_run(self, tenant: TenantId, run_id: RunId) -> RunView:
        """cancel_task for each non-terminal task; per-task idempotent, so a retried call is safe."""
        raise NotImplementedError

    # -- runner-facing writes -----------------------------------------------------------------

    async def claim(self, credential: str, hint: TaskId | None) -> ClaimResponse:
        """TODO:
          claimant = await backend.admit(credential, hint)          # Unauthenticated -> 401
          lease = secrets.token_urlsafe(32); h = sha256(lease)
          if g := await ledger.grant_for_workload(claimant.workload, h): return g with lease
          async for offer in claimant.offers():
              d = await self.signal(offer.task_id, Claimed(offer.attempt, claimant.workload, h))
              await offer.settle()                                  # ack win or lose
              if d is not None: return await ledger.build_grant(offer.task_id, lease)
          return NoWork()

        Crash windows:
          after pop, before ledger commit -> ticket stuck in PEL; ensure_started re-tickets it
          after commit, before settle      -> PEL entry for a non-queued task; sweep acks it
          after commit, response lost      -> init container retries; grant_for_workload replays
        """
        raise NotImplementedError

    async def runner_started(self, ctx: AttemptCtx) -> None:
        await self.signal(ctx.task_id, RunnerStarted(ctx.attempt))

    async def runner_result(self, ctx: AttemptCtx, result: RunnerResult) -> None:
        """Resolve result.patch_sha256 via ledger.resolve_artifact (400 if missing), then
        signal ResultPosted. Duplicate posts are no-ops (task already terminal)."""
        raise NotImplementedError

    # -- the one place effects run -------------------------------------------------------------

    async def signal(self, task_id: TaskId, sig: Signal) -> Decision | None:
        """d = await ledger.apply(task_id, sig, now); if d: await self._run(d.effects); return d"""
        raise NotImplementedError

    async def _run(self, effects: tuple[Effect, ...]) -> None:
        """EnsureStarted -> backend.ensure_started([...]); Terminate -> backend.terminate(name).
        Errors are logged, not raised: the reconciler repeats both from state."""
        raise NotImplementedError
