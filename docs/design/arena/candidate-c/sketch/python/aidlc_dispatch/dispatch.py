"""Run creation: deterministic ids + convergent replay. Pure core, store call in the shell.

Dedup without a dedup table (per make-operations-idempotent): ids are a function of (tenant, Idempotency-Key,
client_ref), so a retried POST computes the same task names and k8s' own create-conflict (409) is the lock.
A crash after k of N creates is repaired by replaying the same request.
"""
from __future__ import annotations

from dataclasses import dataclass

from .contracts import RunRequest, TaskSpec
from .profiles import Profiles
from .store import TaskRecord, TaskStore


class RequestHashMismatch(Exception):
    """Same Idempotency-Key, different payload => HTTP 422 (IETF idempotency-key draft)."""


def run_id_for(tenant: str, idempotency_key: str) -> str:
    raise NotImplementedError  # TODO: "run-" + base32(sha256(f"{tenant}\0{key}"))[:16].lower()


def request_hash(req: RunRequest) -> str:
    raise NotImplementedError  # TODO: sha256 of canonical JSON (sorted keys, defaults resolved)


def build_run(tenant: str, idempotency_key: str, req: RunRequest, profiles: Profiles,
              max_runtime_seconds: int | None) -> list[TaskSpec]:
    """PURE. Resolve defaults -> profile -> clamp limits; derive task_id/work_branch; reject (ValueError -> 422):
    unknown profile, agent kind not in profile.allowed_agents (e.g. stub in a prod profile), timeout > profile max.
    Total inline context > 512 KB => 413 (the CR lives in etcd and is copied into a 1 MiB Secret); prod uses bundle_uri."""
    raise NotImplementedError


@dataclass(frozen=True)
class RunOutcome:
    run_id: str
    tasks: list[TaskRecord]
    replayed: bool  # True => HTTP 200, False => 201


async def create_run(store: TaskStore, tenant: str, idempotency_key: str, req: RunRequest,
                     profiles: Profiles, max_runtime_seconds: int | None) -> RunOutcome:
    raise NotImplementedError
    # TODO:
    #   specs = build_run(...)
    #   results = [await store.create(s) for s in specs]            # Created | Existing; order-independent
    #   if any Existing.record.spec.request_hash != specs[0].request_hash: raise RequestHashMismatch
    #   return RunOutcome(run_id, [r.record for r in results], replayed=all(isinstance(r, Existing) for r in results))
