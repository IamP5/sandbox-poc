"""OpenSandbox 1.1.1 backend. Holds the server API key (also held by dispatch-attach and nothing else).

Wire facts this relies on (specs/sandbox-lifecycle.yml, specs/execd-api.yaml at release-1.1.1; spikes in research 09):
  create   POST /v1/sandboxes {timeout >= 60, extensions:{poolRef}, metadata}; id is server-generated, no idempotency
           key. metadata becomes Kubernetes labels (keys/values must be label-valid, <= 63 chars), so list-by-metadata
           is a label selector against the apiserver, not an informer cache: a CR that exists is listed.
           create blocks until the pod is Running; a pool miss waits 2-4 s; exhaustion is a retryable 429.
  list     GET /v1/sandboxes?metadata=<urlencoded k=v&k=v>&pageSize=...
  delete   DELETE /v1/sandboxes/{id} -> 204, then Stopping, then 404
  exec     POST /v1/sandboxes/{id}/proxy/44772/command {argv, cwd, envs, background:true, timeout}. envs live in the
           request, not in any CR. [I] background returns after the init event; confirm in spike S1.
Only this process and dispatch-attach ever call execd, and only through the server proxy.
"""
from __future__ import annotations

import httpx

from aidlc.backend import BackendCaps, ClaimResult, SandboxSpec
from aidlc.domain import Observation, SandboxPhase, SandboxRef

MANAGED_BY = {"aidlc.io/managed-by": "aidlc-dispatch"}
NAME_LABEL = "aidlc.io/sandbox"
STATE_TO_PHASE = {
    "Pending": SandboxPhase.PENDING,
    "Running": SandboxPhase.RUNNING,
    "Pausing": SandboxPhase.RUNNING,
    "Stopping": SandboxPhase.STOPPED,
    "Terminated": SandboxPhase.STOPPED,
    "Failed": SandboxPhase.FAILED,
}


class OpenSandboxBackend:
    caps = BackendCaps(terminal=True, warm_start=True)

    def __init__(self, base_url: str, api_key: str, http: httpx.AsyncClient | None = None) -> None:
        self.base = base_url.rstrip("/") + "/v1"
        self.headers = {"OPEN-SANDBOX-API-KEY": api_key}
        self.http = http or httpx.AsyncClient(timeout=httpx.Timeout(120, connect=5))

    # ---- claim protocol -------------------------------------------------------------------------------------

    async def claim(self, spec: SandboxSpec, may_create: bool) -> ClaimResult:
        """
        found = await self._list(NAME_LABEL, spec.ref.name)          # always first
        if found:
            return ClaimResult("adopted", min(found, key=lambda sb: (sb.created_at, sb.id)).id)
        if not may_create:
            return ClaimResult("deferred", None)
        resp = await POST /sandboxes {
            "timeout": seconds until spec.deadline_at + DRAIN_GRACE_S + 60,    # provider TTL is a backstop behind ours
            "extensions": {"poolRef": spec.pool},
            "metadata": {**MANAGED_BY, NAME_LABEL: spec.ref.name, "aidlc.io/task": spec.ref.task_id,
                         "aidlc.io/gen": str(spec.ref.gen), "aidlc.io/tenant": spec.tenant},
        }
        if resp.status == 429: return ClaimResult("busy", None)         # pool exhausted; nothing exists
        resp.raise_for_status()                                         # timeout or 5xx: unknown, let the fence hold
        return ClaimResult("created", resp.json()["id"])
        """
        raise NotImplementedError

    async def start_runner(self, spec: SandboxSpec) -> None:
        """
        id = (await self._list(NAME_LABEL, spec.ref.name))[0].id        # no DB here; the label is the join key
        POST {proxy(id)}/command {
            "argv": ["python", "-m", "aidlc.runner", "session"], "cwd": "/workspace", "background": True,
            "timeout": ms until spec.deadline_at, "envs": spec.runner_env }
        The runner flocks /workspace/.aidlc/runner.lock, so a repeated call is a no-op, and a runner that died
        is restarted by the next call (the lock is released with the process)."""
        raise NotImplementedError

    # ---- the rest of the seam -------------------------------------------------------------------------------

    async def terminate(self, ref: SandboxRef) -> None:
        raise NotImplementedError("for each id listed under the name: DELETE /sandboxes/{id}; 404 is success")

    async def delete(self, ref: SandboxRef) -> None:
        await self.terminate(ref)  # OpenSandbox has one removal; kept distinct in the seam for the Job backend

    async def reap(self, ref: SandboxRef, keep: str) -> None:
        raise NotImplementedError("list by name; DELETE every id != keep")

    async def observe_all(self) -> dict[str, Observation]:
        """
        pages = GET /sandboxes?metadata=aidlc.io/managed-by=aidlc-dispatch, all pages, state any
        group by metadata[NAME_LABEL]; within a group sort by (createdAt, id);
        Observation(ref_name=name, phase=STATE_TO_PHASE[first.status.state], provider_id=first.id, extra_ids=rest)
        a group whose members disagree on phase: report the canonical (first) one's phase; extras get reaped."""
        raise NotImplementedError

    # ---- data plane, used by dispatch-attach through its own instance ---------------------------------------

    def proxy_base(self, provider_id: str, port: int = 44772) -> str:
        return f"{self.base}/sandboxes/{provider_id}/proxy/{port}"

    async def _list(self, key: str, value: str) -> list:
        raise NotImplementedError("metadata param = quote(f'{key}={value}'); follow pagination")
