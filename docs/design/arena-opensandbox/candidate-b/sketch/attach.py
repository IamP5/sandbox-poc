"""dispatch-attach: the terminal byte pump. A third entrypoint of the dispatch image (`python -m aidlc.attach`), its
own Deployment and Postgres role (aidlc_attach), and the only holder of the OpenSandbox API key besides the
reconciler. dispatch-api stays free of it: a compromised public API cannot run commands in sandboxes.

Authorization is decided by dispatch-api when it mints the ticket. This process only redeems a ticket and enforces
exclusivity and audit. The browser never sees the OpenSandbox key or the execd address.

Frames pass through unchanged (research 09): binary frames carry a channel byte (0x00 stdin, 0x01 stdout,
0x02 stderr, 0x03 replay); text frames are JSON {connected|exit|error|stdin|resize|signal}.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Literal

from fastapi import FastAPI, WebSocket

LEASE_TTL_S = 30
LEASE_RENEW_S = 10
CLOSE_NO_SANDBOX = 4404
CLOSE_BAD_TICKET = 4401
CLOSE_TAKEN = 4409  # another controller holds the lease; reason carries their name
CLOSE_EVICTED = 4410  # you were taken over
CLOSE_ENDED = 4411  # the sandbox is gone


@dataclass(frozen=True)
class Redeemed:
    task_id: str
    user: str
    mode: Literal["view", "control"]
    takeover: bool


class AttachStore:
    """Role aidlc_attach. Every method is one statement or one short transaction."""

    async def redeem(self, token_sha256: str) -> Redeemed | None:
        raise NotImplementedError("UPDATE terminal_ticket SET used_at = now() WHERE used_at IS NULL AND expires_at > now() RETURNING ...")

    async def sandbox_of(self, task_id: str):
        raise NotImplementedError("latest sandbox row joined to task: (gen, provider_id, phase in starting/running/idle/closing)")

    async def acquire_lease(self, task_id: str, gen: int, user: str, conn_id: str, takeover: bool) -> str | None:
        """None on success, else the current holder. One statement:
        INSERT INTO terminal_lease ... ON CONFLICT (task_id) DO UPDATE SET holder = ..., since = now(), renewed_at = now()
        WHERE terminal_lease.renewed_at < now() - ttl OR terminal_lease.holder_conn = $conn OR $takeover
        RETURNING ... ; zero rows -> SELECT holder. NOTIFY task_status so every task view shows the controller."""
        raise NotImplementedError

    async def renew_lease(self, task_id: str, conn_id: str, saw_input: bool) -> bool:
        """False if the lease is no longer ours (taken over or expired): close with CLOSE_EVICTED."""
        raise NotImplementedError

    async def release_lease(self, task_id: str, conn_id: str) -> None: ...

    async def pty_id(self, task_id: str, gen: int) -> str | None: ...

    async def set_pty_id(self, task_id: str, gen: int, pty_id: str) -> str:
        """INSERT ... ON CONFLICT DO NOTHING, then SELECT: the first writer's id wins; a loser's execd PTY is an unused
        shell that dies with the sandbox. This is the same server-generated-id pattern as the sandbox claim, with a
        harmless failure mode, so it needs no fence."""
        raise NotImplementedError

    async def audit(self, task_id: str, gen: int, user: str, kind: str, detail: dict | None = None) -> None: ...


def build_app(store: AttachStore, os_api_key: str, os_base_url: str) -> FastAPI:
    app = FastAPI(title="aidlc attach")

    @app.websocket("/attach")
    async def attach(ws: WebSocket, ticket: str) -> None:
        """
        redeemed = await store.redeem(sha256(ticket))            # single use; None -> close 4401, no detail
        sb = await store.sandbox_of(redeemed.task_id)            # None -> close 4404
        conn_id = uuid4().hex
        await ws.accept()
        if redeemed.mode == "control":
            holder = await store.acquire_lease(task, sb.gen, user, conn_id, redeemed.takeover)
            if holder: audit('denied', {holder}); close(4409, holder)
            if redeemed.takeover and there was a holder: audit('takeover', {from: holder})   # old conn sees CLOSE_EVICTED
        audit('attach_view' | 'attach_control')
        pty = await store.pty_id(...) or await store.set_pty_id(..., await create_pty(sb.provider_id))   # POST /pty {cwd:/workspace}
        upstream = await connect(f"{proxy_base(sb.provider_id)}/pty/{pty}/ws" + ("?mode=viewer" if view else ""),
                                 headers={OPEN-SANDBOX-API-KEY: key})
        async with TaskGroup:
            pump_down: upstream -> ws, frame by frame, unchanged
            pump_up:   ws -> upstream; for a viewer, drop everything (execd would refuse stdin anyway: defence in depth).
                       for a controller: only while the lease is ours; every stdin frame is appended to an input buffer
                       and flushed to terminal_audit('input', {line, n}) per line, capped per row and per session
            renew:     every LEASE_RENEW_S -> renew_lease(saw_input); False -> close(CLOSE_EVICTED)
        finally: release_lease (controller), audit('detach', {bytes_in, bytes_out}), close upstream
        An upstream close with exit -> close(CLOSE_ENDED). One PTY per (task, gen) is shared: a viewer attached
        mid-session gets execd's replay frame first.
        """
        raise NotImplementedError

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True}

    return app
