"""The provider seam (candidate A): hold sandboxes that run the runner daemon, and report what is observed.

Narrower than "run an attempt to completion": the runner pulls its own work from ingest, so a backend only
claims, starts the daemon once, probes it, and deletes. A backend knows nothing about tasks, turns, retries
or the database. Every method is idempotent: ensure on the attempt label, start_runner on the in-sandbox
lock, delete on 404.

Only the reconciler holds a SandboxBackend. dispatch-attach reaches the sandbox's PTY through
`TerminalUpstream`, a separate, read-and-stream-only seam (see attach.py).
"""
from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, ConfigDict

from aidlc.dispatch.domain import AttemptRef, RunnerStatus, SandboxObservation


class SandboxSpec(BaseModel):
    """Everything a backend needs to claim one sandbox. Built by the reconciler from the task and registry."""

    model_config = ConfigDict(frozen=True)
    ref: AttemptRef
    run_id: str
    tenant: str
    pool: str  # AgentProfile.pool
    expires_in_s: int  # remaining session time + grace: the server's own deadline is the backstop


class RunnerLaunch(BaseModel):
    """The execd background command that starts the runner daemon. The grant travels only here."""

    model_config = ConfigDict(frozen=True)
    argv: tuple[str, ...] = ("python", "-m", "aidlc.runner", "daemon")
    env: dict[str, str]  # AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL, EGRESS_PROXY_URL?, HOME, WORKSPACE
    cwd: str = "/workspace"


class PoolExhausted(Exception):
    """Pool at poolMax (server 429) or acquisition timed out. Not an error: the attempt stays queued."""


class BackendUnavailable(Exception):
    """The server could not be read. The tick must stop: an empty list is never evidence that sandboxes are gone."""


class SandboxBackend(Protocol):
    async def observe_all(self) -> dict[str, SandboxObservation]:
        """Every sandbox carrying `aidlc.io/managed-by=aidlc-dispatch`, keyed by server id.
        Raises BackendUnavailable rather than returning a partial or empty view."""

    async def ensure(self, spec: SandboxSpec) -> str:
        """Return the id of a sandbox for spec.ref, claiming one only if the label list has none.

        1. list ?metadata=aidlc.io/attempt=<ref.name>; if non-empty return the oldest (created_at, id).
        2. POST /v1/sandboxes {extensions.poolRef, timeout, metadata} -> blocks until allocated -> id.
        The list is informer-cached, so a create whose response was lost may not show yet and step 2 may claim
        a duplicate. That is allowed: the reconciler binds exactly one id (set-once CAS) and decide reaps the rest.
        Raises PoolExhausted on 429 / acquisition timeout."""

    async def start_runner(self, sandbox_id: str, launch: RunnerLaunch) -> str:
        """POST proxy/44772/command {argv, envs, cwd, background: true}; return the execd command id from the
        `init` event. A second call starts a second process, which exits DUPLICATE on the runner's flock."""

    async def runner_status(self, sandbox_id: str, command_id: str) -> RunnerStatus:
        """GET proxy/44772/command/status/{id}. 404 (execd restarted, retention) -> running False, exit None."""

    async def delete(self, sandbox_id: str) -> None:
        """DELETE /v1/sandboxes/{id}. 404 is success."""
