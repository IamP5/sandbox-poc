"""SandboxBackend on OpenSandbox 1.1.1 (replaces k8s_backend.py, which is deleted in the same change).

Talks only to the lifecycle server (`OPEN-SANDBOX-API-KEY`), never to the kube-apiserver and never to a pod
IP. execd is reached through the server proxy `/v1/sandboxes/{id}/proxy/44772/...`.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime

import httpx

from aidlc.dispatch.backend import BackendUnavailable, PoolExhausted, RunnerLaunch, SandboxSpec
from aidlc.dispatch.domain import AttemptRef, RunnerStatus, SandboxObservation, SandboxPhase

MANAGED_BY = "aidlc-dispatch"
EXECD_PORT = 44772
# OpenSandbox states -> backend-neutral phases. Pausing/Paused/Resuming are never requested by us; if seen,
# they read as RUNNING so nothing is classified on them.
_PHASE = {
    "Pending": SandboxPhase.PENDING,
    "Running": SandboxPhase.RUNNING,
    "Pausing": SandboxPhase.RUNNING,
    "Paused": SandboxPhase.RUNNING,
    "Resuming": SandboxPhase.RUNNING,
    "Stopping": SandboxPhase.STOPPING,
    "Terminated": SandboxPhase.GONE,
    "Failed": SandboxPhase.FAILED,
}


def sandbox_metadata(spec: SandboxSpec) -> dict[str, str]:
    """Labels on the BatchSandbox (OpenSandbox metadata). `opensandbox.io/` is reserved, so ours use aidlc.io/."""
    return {
        "aidlc.io/managed-by": MANAGED_BY,
        "aidlc.io/attempt": spec.ref.name,  # the dedup key for ensure() and the stray reaper
        "aidlc.io/task-id": spec.ref.task_id,
        "aidlc.io/run-id": spec.run_id,
        "aidlc.io/tenant": spec.tenant,
    }


def create_body(spec: SandboxSpec) -> dict:
    """Pool mode: no image, no env, no volumes, no networkPolicy (all rejected or pre-set by the Pool).
    No entrypoint either: the per-allocation task is the server default (bootstrap + execd, idle). Nothing
    secret is in the CR; the grant arrives later in the execd command env, and only for the bound sandbox."""
    return {
        "timeout": max(60, spec.expires_in_s),
        "metadata": sandbox_metadata(spec),
        "extensions": {"poolRef": spec.pool},
    }


def to_observation(item: dict) -> SandboxObservation | None:
    """One `Sandbox` from GET /v1/sandboxes. None for sandboxes without a parsable aidlc.io/attempt label."""
    raise NotImplementedError


@dataclass(frozen=True)
class OpenSandboxConfig:
    base_url: str  # http://opensandbox-server.opensandbox-system/v1
    api_key: str  # Secret opensandbox-api-key, mounted in the reconciler and dispatch-attach only
    create_timeout_s: float = 30  # covers a pool miss (measured 1.7-3.4 s)

    @classmethod
    def from_env(cls) -> OpenSandboxConfig:
        return cls(os.environ["OPENSANDBOX_URL"], open(os.environ["OPENSANDBOX_API_KEY_FILE"]).read().strip())


class OpenSandboxBackend:
    def __init__(self, cfg: OpenSandboxConfig, http: httpx.AsyncClient) -> None:
        self.cfg = cfg
        self.http = http  # headers={"OPEN-SANDBOX-API-KEY": cfg.api_key}

    async def observe_all(self) -> dict[str, SandboxObservation]:
        # GET /sandboxes?metadata=aidlc.io%2Fmanaged-by%3Daidlc-dispatch&pageSize=200, follow pages.
        # Any non-200 or transport error -> BackendUnavailable (never an empty dict).
        raise NotImplementedError

    async def ensure(self, spec: SandboxSpec) -> str:
        # existing = GET /sandboxes?metadata=aidlc.io%2Fattempt%3D<ref.name>&state=Pending&state=Running
        # if existing: return min(existing, key=(created_at, id)).id
        # resp = POST /sandboxes create_body(spec), timeout=cfg.create_timeout_s
        #   429 or 503 pool-capacity codes -> PoolExhausted
        #   timeout -> raise (the request may still complete server-side; the next tick's list adopts it)
        # return resp["id"]
        raise NotImplementedError

    async def start_runner(self, sandbox_id: str, launch: RunnerLaunch) -> str:
        # POST /sandboxes/{id}/proxy/44772/command {"argv": [...], "envs": launch.env, "cwd": ..., "background": true}
        # read SSE until the `init` event; return its id. Retry 503 for up to 5 s (execd starting, measured ~280 ms).
        raise NotImplementedError

    async def runner_status(self, sandbox_id: str, command_id: str) -> RunnerStatus:
        raise NotImplementedError

    async def delete(self, sandbox_id: str) -> None:
        raise NotImplementedError
