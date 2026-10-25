"""dispatch-attach (candidate A): the terminal relay. `python -m aidlc.dispatch.attach`, same image as dispatch-api.

Browser --WSS--> dispatch-attach --WS + OPEN-SANDBOX-API-KEY--> opensandbox-server /proxy/44772/pty/{id}/ws --> execd

Why its own process: it needs the OpenSandbox key (the proxy requires it, and the key is not scoped), and
the process sandboxes can reach (ingest in dispatch-api) must not hold that key. dispatch-attach exposes
one route, accepts no traffic from sandboxes (NetworkPolicy), and can only build PTY proxy URLs: it does
not import SandboxBackend and cannot create, exec into, or delete a sandbox through this module.

Stateless across replicas: execd fans out output to every viewer and keeps the replay buffer; Postgres
holds the one controller lease. Nothing in memory is needed after a restart; clients just reconnect.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal, Protocol

from fastapi import FastAPI, WebSocket

CLOSE_ENDED = 4000  # attempt over / sandbox gone
CLOSE_BAD_TICKET = 4401
CLOSE_NOT_ATTACHABLE = 4404
CLOSE_CONTROLLED = 4409  # someone else controls; reply detail names the actor
CLOSE_TAKEN_OVER = 4410
AUTH_TIMEOUT_S = 5
LEASE_S = 30
HEARTBEAT_S = 10

Mode = Literal["control", "view"]


@dataclass(frozen=True)
class Attach:
    """A redeemed ticket, bound to the live attempt it attaches to."""

    task_id: str
    attempt_no: int
    sandbox_id: str
    actor: str
    mode: Mode
    takeover: bool
    conn_id: str  # uuid4 per connection; the lease holder identity


class TerminalUpstream(Protocol):
    """The only OpenSandbox surface dispatch-attach uses."""

    async def ensure_pty(self, sandbox_id: str) -> str:
        """POST proxy/44772/pty {"cwd": "/workspace/repo"} -> session_id."""

    async def connect(self, sandbox_id: str, pty_id: str, mode: Mode):
        """WS proxy/44772/pty/{pty_id}/ws, with ?mode=viewer for view and ?takeover=1 for control.
        execd's own lock is not trusted for exclusivity (the proxy hides its 409, measured); the lease is."""


class AttachStore(Protocol):
    async def redeem(self, ticket_sha256: str) -> Attach | None:
        """UPDATE attach_ticket SET used_at=now() WHERE sha=$1 AND used_at IS NULL AND expires_at > now()
        RETURNING ...; then join the task's latest attempt: bound sandbox, no outcome, task not terminal."""

    async def pty_for(self, a: Attach, create) -> str:
        """SELECT terminal row; else under pg_advisory_xact_lock(task) call create() and INSERT. One PTY per attempt,
        shared by every viewer and the controller, so everyone sees the same screen."""

    async def acquire_lease(self, a: Attach) -> str | None:
        """INSERT terminal_lease ... ON CONFLICT (task_id) DO UPDATE SET conn_id, actor, lease_until = now()+30s
        WHERE terminal_lease.lease_until < now() OR terminal_lease.conn_id = $conn OR $takeover
        RETURNING conn_id. A row back = we hold it, return None. No row = SELECT actor and return that holder.
        On takeover NOTIFY terminal_lease so the evicted connection closes within milliseconds, not a heartbeat."""

    async def heartbeat(self, a: Attach) -> bool:
        """Extend the lease iff conn_id still holds it. False = taken over (close CLOSE_TAKEN_OVER)."""

    async def release(self, a: Attach) -> None: ...

    async def audit(self, a: Attach, action: str, detail: dict | None = None) -> None: ...


def client_frame_allowed(mode: Mode, frame: dict | bytes) -> bool:
    """Pure. view: only {"type": "ping"}. control: stdin | resize | signal | ping. Binary client frames: never
    (execd's binary channels are server -> client). Defense in depth: viewers also connect upstream with
    ?mode=viewer, which execd enforces (measured)."""
    raise NotImplementedError


def build_attach_app(store: AttachStore, upstream: TerminalUpstream) -> FastAPI:
    app = FastAPI(title="aidlc attach")

    @app.websocket("/v1/terminal")
    async def terminal(ws: WebSocket) -> None:
        """
        accept; first frame within AUTH_TIMEOUT_S must be {"type": "auth", "ticket": "..."} else close 4401
        a = store.redeem(sha256(ticket)) or close 4401 (unknown, used, expired) / 4404 (task not attachable)
        if a.mode == control: holder = store.acquire_lease(a); if holder: audit(denied); close 4409 {holder}
        pty = store.pty_for(a, lambda: upstream.ensure_pty(a.sandbox_id))
        up = upstream.connect(a.sandbox_id, pty, a.mode)      # execd sends replay first, then live output
        audit(attached | took_over)
        run concurrently until either side closes:
          up -> ws: forward every frame unchanged (binary stdout/stderr/replay, JSON connected/exit/error)
          ws -> up: drop unless client_frame_allowed; count stdin bytes/lines
          every HEARTBEAT_S (control): if not store.heartbeat(a): close 4410
          on NOTIFY terminal_lease for this task (control): re-check heartbeat at once
        finally: release lease (control); audit(detached, {"input_bytes": n, "input_lines": m}); close up
        upstream closed because the sandbox went away -> close ws CLOSE_ENDED
        """
        raise NotImplementedError

    return app


def new_conn_id() -> str:
    return str(uuid.uuid4())
