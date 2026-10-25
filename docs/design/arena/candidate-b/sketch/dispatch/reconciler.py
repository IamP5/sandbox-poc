"""The reconciler: the ONLY process that writes to Kubernetes (or any backend) and the
only writer of attempt rows and task.phase.

Shape: classic controller. Three event sources feed one keyed work queue of task ids;
N workers drain it with per-key exclusivity; each item runs `reconcile(task_id)`:
gather snapshot -> domain.decide (pure) -> apply actions in order.

  sources:  backend.changes()        (Job watch, incl. periodic full resync)
            store.listen("task_changed")  (API inserted tasks / requested cancel)
            resync ticker (60 s)     (every non-terminal task + every backend-managed ref)

Correctness does NOT depend on being the only reconciler: every k8s write is
deterministic-name and idempotent, every DB write is set-once or monotonic. The leader
lock only prevents wasted duplicate work. Exception: a backend with
atomic_named_create=False, where the lock becomes required (enforced in run()).
"""
from __future__ import annotations

import asyncio
from datetime import datetime

from dispatch.backends.base import AttemptSpec, SandboxBackend, SandboxProfile
from dispatch.domain import (
    Action, AttemptRef, EnsureSandbox, Finalize, InsertAttempt, RecordPhase, Release,
    SetTaskPhase, TaskId, TaskSnapshot, Terminate, decide,
)
from dispatch.grant import GrantMinter
from dispatch.store import ReconcilerWrites, Reads


class Reconciler:
    def __init__(
        self,
        reads: Reads,
        writes: ReconcilerWrites,
        backend: SandboxBackend,
        minter: GrantMinter,
        profiles: dict[str, SandboxProfile],
        workers: int = 8,
    ) -> None:
        raise NotImplementedError

    async def run(self) -> None:
        """
        TODO:
          await acquire_leader_lock()        # pg_try_advisory_lock(hashtext('aidlc-reconciler')) loop;
                                             # on connection loss: stop workers, re-acquire
          await self.backend.start()         # cache primed BEFORE any decide() -> no false LOST
          spawn pumps: backend.changes() -> enqueue(ref.task_id)
                       listen('task_changed') -> enqueue(task_id) ('*' -> enqueue all nonterminal)
                       ticker 60s -> enqueue(all nonterminal) + orphan sweep
          spawn `workers` x _worker()
        """
        raise NotImplementedError

    async def reconcile(self, task_id: TaskId) -> None:
        """
        TODO:
          task = await reads.task(task_id); attempts = await reads.attempts(task_id)
          latest = attempts[-1] if attempts else None
          live = backend.observe(latest.ref) if latest else None
          report = await reads.report(latest.ref) if latest else None
          for action in decide(TaskSnapshot(task, tuple(attempts), live, report), now()):
              await self._apply(task, action)       # stop at first exception; item is re-queued with backoff
        """
        raise NotImplementedError

    async def _apply(self, task, action: Action) -> None:
        """
        match action:
          InsertAttempt(ref)    -> writes.insert_attempt(ref, backend name)
          EnsureSandbox(ref)    -> backend.ensure(self._attempt_spec(task, ref))
          Terminate(ref, why)   -> writes.mark_terminating(ref, why); backend.terminate(ref)
          RecordPhase(ref, p)   -> writes.record_phase(ref, p, now)
          Finalize(ref, o)      -> writes.finalize(ref, o)          # DB first ...
          Release(ref)          -> backend.release(ref)             # ... then let k8s forget
          SetTaskPhase(p, why)  -> writes.set_task_phase(task.task_id, p, why)
        Ordering invariants encoded by decide()'s action order:
          InsertAttempt before EnsureSandbox   (no Job without a row -> no orphans by construction)
          mark_terminating before terminate    (a deleted Job is always explained)
          Finalize before Release              (k8s cannot GC an unrecorded outcome)
        """
        raise NotImplementedError

    def _attempt_spec(self, task, ref: AttemptRef) -> AttemptSpec:
        """TaskSpec + tenant config -> AttemptSpec. Renders RunnerInput (work_branch derived,
        deadlines from domain.deadline_budget), mints the grant (exp = hard deadline +
        queue_timeout + 10 min slack). Deterministic except the grant, which is fine: ensure()
        is a no-op if the Secret already exists, so a re-mint is simply discarded."""
        raise NotImplementedError

    async def _sweep_orphans(self) -> None:
        """backend.managed_refs() with no attempt row (e.g. DB restored from backup)
        -> mark nothing in DB (there is no row), terminate + release after a 10 min grace."""
        raise NotImplementedError
