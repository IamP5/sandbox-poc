"""Reconciler: the thin imperative shell around planner.plan(). Single process, stateless, restart-safe.

    while True:
        tasks    = store.list_all()           # 1 call
        observed = backend.observe_all()      # 2 calls (jobs, pods), all namespaces
        for p in plan(Snapshot(tasks, observed), now(), cfg): apply(p)
        sleep(tick)                           # 3s; a CR/Job watch can later wake the loop early, never replaces the resync

Concurrency: two replicas are SAFE, not required. Every write is idempotent (Job name = task_id, Secret create 409 ok,
status writes carry resourceVersion). Worst case with two replicas is the soft capacity cap overshooting by one tick.
So there is no leader election in the PoC; add a coordination.k8s.io Lease only if the overshoot matters.
"""
from __future__ import annotations

import asyncio
from datetime import datetime

from .backend import SandboxBackend, SandboxKey, SandboxSpec
from .planner import Plan, PlannerConfig, Snapshot, plan
from .profiles import Profiles
from .store import StatusConflict, TaskStore


class Reconciler:
    def __init__(self, store: TaskStore, backend: SandboxBackend, profiles: Profiles,
                 cfg: PlannerConfig, signing_key: bytes, tick_seconds: float = 3.0) -> None:
        raise NotImplementedError

    async def run_forever(self) -> None:
        raise NotImplementedError  # TODO: loop run_once(); log+continue on any exception (a bad tick must not kill the loop)

    async def run_once(self, now: datetime) -> list[Plan]:
        raise NotImplementedError  # TODO: snapshot -> plan -> [apply(p) for p in plans, each in try/except]

    async def apply(self, p: Plan) -> None:
        """Order per plan: create -> patch -> destroy. Each step independently idempotent.
        - create: render TaskInput (mint token, branch, git_remote), backend.ensure(SandboxSpec). Retryable error
                  (quota/API 5xx) => swallow, task stays Queued, next tick retries.
        - patch:  store.patch_status; StatusConflict => drop, next tick re-plans from fresh state.
        - destroy: backend.destroy(key); NotFound ok.
        Crash between create and patch: next tick sees obs PENDING with phase QUEUED -> decide_one row 6 patches it."""
        raise NotImplementedError

    def render_input(self, p: Plan) -> SandboxSpec:
        raise NotImplementedError  # TODO: TaskInput(from spec) + tokens.mint(Claims(exp=deadline)) + deadline_for()
