"""The whole lifecycle policy as ONE pure function. No I/O, no clock reads, no k8s types.

    plan(snapshot, now, cfg) -> list[Plan]

Level-triggered: it looks only at (spec, cancel latch, stored status, observed sandbox, now). Running it twice
on unchanged inputs yields the same plans; applying a plan and re-planning yields no plan (idempotent).
Crash anywhere between "apply" steps is repaired by the next tick because nothing lives in memory.

Invariant I1: a task is declared terminal only when its sandbox is confirmed EXITED or ABSENT.
              => a terminal task has no live process that can still push to its branch.
Invariant I2: terminal is immutable (EDGES has no out-edges); a late observation never rewrites it.
Invariant I3: result wins races. If the sandbox exited on its own, that outcome beats cancel/timeout.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from .backend import SandboxObservation, SandboxState
from .contracts import Phase, Reason, StatusPatch
from .store import TaskRecord


@dataclass(frozen=True)
class PlannerConfig:
    max_running_global: int = 6        # PoC soft cap sized for 2 kind workers. Prod: Kueue ClusterQueue.
    max_running_per_tenant: int = 4
    resync_grace: timedelta = timedelta(seconds=120)  # backstop = startup + timeout + grace


@dataclass(frozen=True)
class Snapshot:
    tasks: list[TaskRecord]
    observed: dict[str, SandboxObservation]  # keyed by task uid; missing key == ABSENT


@dataclass(frozen=True)
class Plan:
    task: TaskRecord | None            # None only for orphan sandboxes (no CR)
    patch: StatusPatch | None = None   # apply via store.patch_status (optimistic concurrency)
    create: bool = False               # backend.ensure(spec) BEFORE patch (create-then-record; either order converges)
    destroy: bool = False              # backend.destroy(key)
    orphan_uid: str | None = None
    delete_cr: bool = False            # retention GC


def plan(snapshot: Snapshot, now: datetime, cfg: PlannerConfig) -> list[Plan]:
    """Per-task decisions first (decide_one), then one allocation pass that grants `create` to Queued tasks
    in (created_at) order while global/per-tenant slots remain. Orphans (observed uid with no CR) -> destroy."""
    raise NotImplementedError
    # TODO:
    #   plans = [decide_one(t, snapshot.observed.get(t.uid), now) for t in snapshot.tasks]
    #   running = count(t for t in tasks if t.status.phase in {SCHEDULED, RUNNING} or obs live)   # global + per tenant
    #   for p in sorted(plans where p.wants_slot, key=created_at):         # FIFO; Kueue replaces this in prod
    #       if slots free: p = replace(p, create=True, patch=SCHEDULED); take slot
    #       else: leave Queued (no patch)
    #   plans += [Plan(task=None, destroy=True, orphan_uid=uid) for uid in observed if uid not in {t.uid}]
    #   plans += retention GC: terminal and finished_at + profile.retain_seconds < now and no live sandbox


@dataclass(frozen=True)
class _Want:
    """decide_one's output before slot allocation."""

    plan: Plan
    wants_slot: bool = False


def decide_one(t: TaskRecord, obs: SandboxObservation | None, now: datetime) -> _Want:
    """Priority order matters; first match wins.

    1. status.phase terminal:
         obs live (PENDING/RUNNING)  -> Plan(destroy)            # self-heal: terminal written, destroy crashed
         else                         -> no-op                    # (retention GC handled in plan())
    2. obs.state == EXITED  (I3: the sandbox's own outcome wins)
         obs.hit_backstop                         -> TIMED_OUT / DEADLINE_BACKSTOP
         obs.infra_retries_exhausted, no result   -> FAILED / INFRA_RETRIES_EXHAUSTED
         result is None                           -> FAILED / NO_RESULT
         result.status == succeeded               -> SUCCEEDED / COMPLETED   (+ result)
         result.status == capped                  -> FAILED / CAPPED          (+ result)
         result.status == failed                  -> FAILED / AGENT_FAILED    (+ result)
    3. t.cancel (latch set):
         obs is None  -> CANCELLED / CANCEL_REQUESTED     # includes Queued: never created
         obs live     -> Plan(destroy)                    # next tick sees ABSENT -> row above
    4. deadline:
         running_for = now - status.started_at   (only once started_at is set)
         running_for > spec.limits.timeout_seconds          -> same shape as cancel, reason TIMEOUT
         scheduled_for = now - status.scheduled_at (no started_at)
         scheduled_for > profile.startup_timeout_seconds    -> same shape, reason STARTUP_TIMEOUT
         "same shape": obs None -> terminal TIMED_OUT; obs live -> destroy
    5. obs None:
         phase QUEUED                      -> _Want(wants_slot=True)
         phase SCHEDULED|RUNNING           -> FAILED / SANDBOX_LOST     # vanished without cancel/timeout
    6. obs PENDING / RUNNING:
         map to SCHEDULED / RUNNING, record started_at (first seen RUNNING), sandbox_ref, attempts, message=obs.detail
         no patch if nothing changed (keeps seq stable => idempotent)
    """
    raise NotImplementedError


def deadline_for(t: TaskRecord, startup_timeout_seconds: int, grace: timedelta) -> int:
    """Hard backstop handed to the backend (k8s activeDeadlineSeconds). Reconciler enforces the precise
    timeout; this only matters if the reconciler is down. = startup + limits.timeout + grace."""
    raise NotImplementedError
