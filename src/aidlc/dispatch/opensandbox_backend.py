"""SandboxBackend on the OpenSandbox lifecycle API (1.1.x) and execd, through the server proxy.

The server generates sandbox ids and has no idempotency key, so every sandbox carries metadata
`aidlc.io/attempt=<AttemptRef.name>` and `ensure` lists by it before it creates. Only the reconciler
holds the server key; the grant reaches the sandbox only in the env of the runner's start command.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import quote

import httpx

from aidlc.dispatch.backend import BackendUnavailable, PoolBusy
from aidlc.dispatch.domain import AttemptRef, RunnerState, SandboxObservation, SandboxPhase

log = logging.getLogger(__name__)
ATTEMPT_KEY = "aidlc.io/attempt"
MANAGED_KEY = "aidlc.io/managed"
EXECD_PORT = 44772
EXECD_READY_S = 15.0
RUNNER_CWD = "/workspace"

_PHASES = {
    "Pending": SandboxPhase.PENDING,
    "Running": SandboxPhase.RUNNING,
    "Pausing": SandboxPhase.RUNNING,
    "Paused": SandboxPhase.RUNNING,
    "Resuming": SandboxPhase.RUNNING,
    "Stopping": SandboxPhase.STOPPING,
    "Terminated": SandboxPhase.GONE,
    "Failed": SandboxPhase.FAILED,
}


@dataclass(frozen=True)
class OpenSandboxConfig:
    base_url: str  # http://opensandbox-server.opensandbox-system/v1
    api_key: str

    @classmethod
    def from_env(cls) -> OpenSandboxConfig:
        with open(os.environ["OPENSANDBOX_API_KEY_FILE"]) as fh:
            key = fh.read().strip()
        return cls(base_url=os.environ.get("OPENSANDBOX_URL", "http://opensandbox-server.opensandbox-system/v1"), api_key=key)


def _metadata_filter(pairs: dict[str, str]) -> str:
    return quote("&".join(f"{k}={v}" for k, v in pairs.items()), safe="")


def observation(item: dict) -> SandboxObservation | None:
    """A list item -> our observation, or None when it is not one of ours."""
    name = (item.get("metadata") or {}).get(ATTEMPT_KEY)
    try:
        ref = AttemptRef.parse(name or "")
    except ValueError:
        return None
    state = (item.get("status") or {}).get("state", "")
    return SandboxObservation(
        sandbox_id=item["id"],
        ref=ref,
        phase=_PHASES.get(state, SandboxPhase.PENDING),
        created_at=datetime.fromisoformat(item["createdAt"].replace("Z", "+00:00")),
    )


def sse_stdout(body: str) -> str:
    """Concatenate the stdout text of an execd /command SSE body (one JSON object per line)."""
    out = []
    for line in body.splitlines():
        line = line.removeprefix("data:").strip()
        if not line.startswith("{"):
            continue
        frame = json.loads(line)
        if frame.get("type") == "stdout":
            out.append(frame.get("text", ""))
    return "".join(out)


class OpenSandboxBackend:
    def __init__(self, cfg: OpenSandboxConfig, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.cfg = cfg
        self.http = httpx.AsyncClient(
            base_url=cfg.base_url.rstrip("/"), headers={"OPEN-SANDBOX-API-KEY": cfg.api_key},
            timeout=httpx.Timeout(30, connect=5), transport=transport,
        )

    async def aclose(self) -> None:
        await self.http.aclose()

    async def _list(self, pairs: dict[str, str]) -> list[dict]:
        items: list[dict] = []
        page = 1
        while True:
            try:
                resp = await self.http.get(f"/sandboxes?metadata={_metadata_filter(pairs)}&page={page}&pageSize=200")
            except httpx.HTTPError as exc:
                raise BackendUnavailable(f"list: {type(exc).__name__}") from exc
            if resp.status_code != 200:
                raise BackendUnavailable(f"list: HTTP {resp.status_code}")
            body = resp.json()
            items.extend(body.get("items", []))
            if not (body.get("pagination") or {}).get("hasNextPage"):
                return items
            page += 1

    async def observe_all(self) -> list[SandboxObservation]:
        return [o for item in await self._list({MANAGED_KEY: "true"}) if (o := observation(item)) is not None]

    async def ensure(self, ref: AttemptRef, pool: str, timeout_s: int) -> str:
        existing = sorted(
            (o for item in await self._list({ATTEMPT_KEY: ref.name}) if (o := observation(item)) and o.phase is not SandboxPhase.GONE),
            key=lambda o: o.created_at,
        )
        if existing:
            return existing[0].sandbox_id
        body = {"timeout": timeout_s, "metadata": {ATTEMPT_KEY: ref.name, MANAGED_KEY: "true"}, "extensions": {"poolRef": pool}}
        try:
            # Create blocks until a pool pod is allocated: seconds when the pool has to grow.
            resp = await self.http.post("/sandboxes", json=body, timeout=httpx.Timeout(120, connect=5))
        except httpx.HTTPError as exc:
            raise BackendUnavailable(f"create: {type(exc).__name__}") from exc
        if resp.status_code == 429:
            raise PoolBusy(pool)
        if resp.status_code >= 300:
            raise BackendUnavailable(f"create: HTTP {resp.status_code} {resp.text[:300]}")
        return resp.json()["id"]

    async def _command(self, sandbox_id: str, body: dict, timeout_s: float) -> str:
        """POST execd /command through the proxy, retrying while execd is still starting (503 or reset)."""
        url = f"/sandboxes/{sandbox_id}/proxy/{EXECD_PORT}/command"
        loop = asyncio.get_running_loop()
        give_up = loop.time() + EXECD_READY_S
        while True:
            try:
                resp = await self.http.post(url, json=body, timeout=httpx.Timeout(timeout_s + 10, connect=5))
                if resp.status_code == 200:
                    return resp.text
                if resp.status_code == 404:
                    raise BackendUnavailable(f"sandbox {sandbox_id} not found")
                detail = f"HTTP {resp.status_code}"
            except httpx.HTTPError as exc:
                detail = type(exc).__name__
            if loop.time() > give_up:
                raise BackendUnavailable(f"execd in {sandbox_id}: {detail}")
            await asyncio.sleep(0.2)

    async def start_runner(self, sandbox_id: str, env: dict[str, str]) -> None:
        await self._command(sandbox_id, {"command": "python -m aidlc.runner daemon", "cwd": RUNNER_CWD,
                                         "background": True, "envs": env}, 15)

    async def runner_state(self, sandbox_id: str) -> RunnerState:
        out = await self._command(sandbox_id, {"command": "python -m aidlc.runner status", "cwd": RUNNER_CWD,
                                               "timeout": 15_000}, 15)
        text = sse_stdout(out).strip()
        try:
            return RunnerState.model_validate_json(text.splitlines()[-1])
        except (ValueError, IndexError):
            return RunnerState(running=False, exit_code=-1)

    async def delete(self, sandbox_id: str) -> None:
        try:
            resp = await self.http.delete(f"/sandboxes/{sandbox_id}")
        except httpx.HTTPError as exc:
            raise BackendUnavailable(f"delete: {type(exc).__name__}") from exc
        if resp.status_code not in (200, 202, 204, 404):
            raise BackendUnavailable(f"delete: HTTP {resp.status_code}")
