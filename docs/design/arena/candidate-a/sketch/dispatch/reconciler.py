"""Reconciler: converges backend reality and ledger state. Runs inside the dispatch-api process.

It owns no state. Every repair is either a Signal into Dispatcher.signal (ledger decides) or an
idempotent backend call derived from ledger state. Prod runs N API replicas; only the holder of
pg_try_advisory_lock(<reconciler>) runs this loop.

Invariants it enforces (each is a pure function of ledger state + one backend observation):
  I1 every Queued task has a live ticket                -> backend.ensure_started(all queued)
  I2 every live workload maps to an Active attempt      -> backend.terminate(the rest)
  I3 every Active attempt has a heartbeat < 90s old     -> LeaseStale
  I4 every Active attempt is within deadline + grace    -> DeadlinePassed
  I5 every Queued task is younger than queue_ttl        -> QueueTtlPassed
  I6 every exited workload's attempt is not Active      -> WorkloadExited
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from .backend import SandboxBackend
from .ledger import Ledger
from .service import Dispatcher


@dataclass(frozen=True)
class ReconcilerSettings:
    sweep_every: timedelta = timedelta(seconds=10)


async def reconcile_forever(
    dispatcher: Dispatcher, ledger: Ledger, backend: SandboxBackend, settings: ReconcilerSettings
) -> None:
    """async with asyncio.TaskGroup() as tg:
           tg.create_task(_follow(dispatcher, ledger, backend))
           tg.create_task(_sweep_loop(dispatcher, ledger, backend, settings))"""
    raise NotImplementedError


async def _follow(dispatcher: Dispatcher, ledger: Ledger, backend: SandboxBackend) -> None:
    """TODO:
    async for obs in backend.observe():
      match obs:
        case WorkloadExit(name, reason):                                          # I6
          if m := await ledger.attempt_for_workload(name):
              await dispatcher.signal(m.task_id, WorkloadExited(m.attempt, reason))
          # else: idle-exit pod or never-claimed Job: nothing to do
        case WorkloadsLive(names, young_unclaimed):                               # I2
          owned = await ledger.current_workloads()
          for n in names - owned - young_unclaimed: await backend.terminate(n)
    """
    raise NotImplementedError


async def _sweep_loop(
    dispatcher: Dispatcher, ledger: Ledger, backend: SandboxBackend, settings: ReconcilerSettings
) -> None:
    """TODO every sweep_every:
      await backend.ensure_started([LaunchRequest(q.task_id, q.next_attempt, q.profile)
                                    for q in await ledger.queued()])               # I1
      for a in await ledger.active():
          if now - a.attempt.last_seen_at > policy.lease_stale_after:
              await dispatcher.signal(a.task_id, LeaseStale(a.attempt.no))          # I3
          elif now > a.attempt.deadline_at + policy.deadline_grace:
              await dispatcher.signal(a.task_id, DeadlinePassed(a.attempt.no))      # I4
      for t in await ledger.queued_past_ttl(now):
          await dispatcher.signal(t, QueueTtlPassed())                              # I5
    """
    raise NotImplementedError
