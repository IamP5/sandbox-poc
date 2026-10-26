"""dispatch-attach: relays a browser terminal to the sandbox's shared execd PTY, as role aidlc_attach.

It is its own process because it holds the OpenSandbox server key, which can exec into any sandbox,
and dispatch-api (which sandboxes can reach on :8081) must not. It accepts no traffic from sandboxes.

  1. dispatch-api authorizes the person and mints a single-use 60 s ticket that names them.
  2. The browser connects to /v1/terminal and sends {"type": "auth", "ticket": ...} as its first frame.
     Redeeming it runs `authorize` again for the ticket's person: a subscription terminal is its owner's alone.
  3. One controller per task, held by a Postgres lease (the server proxy hides execd's own 409).
     Viewers attach upstream with ?mode=viewer, and their frames are dropped here too.
  4. Frames are execd's PTY protocol, unchanged: binary 0x01 stdout / 0x02 stderr / 0x03 replay out,
     JSON stdin / resize / signal (or binary 0x00 stdin) in.

Control of the terminal follows the live session's driver lease (live_domain.terminal_control_allowed): a control
ticket is refused while another person drives, and when the driver changes hands (NOTIFY driver_lease, or a LISTEN
reconnect that may have lost one) the old holder's controller is evicted. A connection watches for that before its
driver check, so no change slips between the two. attach reads driver_lease and writes nothing of the live session.

Close codes: 4401 bad ticket, 4403 not this person's terminal or not allowed to control, 4404 no live sandbox, 4409 another
controller holds the lease (reason = who), 4410 evicted by a takeover or a driver change.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
import uvicorn
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from aidlc.dispatch.domain import Act, Actor, authorize
from aidlc.dispatch.live_domain import terminal_control_allowed
from aidlc.dispatch.opensandbox_backend import EXECD_PORT, OpenSandboxConfig
from aidlc.dispatch.store import AttachStore, create_pool, listen_forever

log = logging.getLogger(__name__)
AUTH_TIMEOUT_S = 10
LEASE_RENEW_S = 10
PTY_CWD = "/workspace/repo"


class Upstream:
    """The execd PTY of one sandbox, through the OpenSandbox server proxy."""

    def __init__(self, cfg: OpenSandboxConfig, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.cfg = cfg
        self.headers = {"OPEN-SANDBOX-API-KEY": cfg.api_key}
        self.http = httpx.AsyncClient(base_url=cfg.base_url.rstrip("/"), headers=self.headers, timeout=15, transport=transport)

    def _proxy(self, sandbox_id: str) -> str:
        return f"/sandboxes/{sandbox_id}/proxy/{EXECD_PORT}"

    async def alive(self, sandbox_id: str, pty_id: str) -> bool:
        resp = await self.http.get(f"{self._proxy(sandbox_id)}/pty/{pty_id}")
        return resp.is_success

    async def create(self, sandbox_id: str) -> str:
        for _ in range(50):
            resp = await self.http.post(f"{self._proxy(sandbox_id)}/pty", json={"cwd": PTY_CWD})
            if resp.is_success:  # execd answers 201 Created
                return resp.json()["session_id"]
            await asyncio.sleep(0.2)
        raise RuntimeError(f"execd pty create failed: HTTP {resp.status_code}")

    async def start_shell(self, sandbox_id: str, pty_id: str) -> None:
        """execd starts a PTY's shell on the first controller connection and refuses viewers (409) before that.
        Connect once as controller and leave: the shell keeps running, so viewers can always attach."""
        async with websockets.connect(self.ws_url(sandbox_id, pty_id, viewer=False), additional_headers=self.headers) as ws:
            async with asyncio.timeout(10):
                async for frame in ws:
                    if isinstance(frame, str) and json.loads(frame).get("type") == "connected":
                        return

    def ws_url(self, sandbox_id: str, pty_id: str, viewer: bool) -> str:
        base = self.cfg.base_url.replace("http://", "ws://").replace("https://", "wss://").rstrip("/")
        # Our lease is the authority on who controls; take execd's lock from any stale holder.
        return f"{base}{self._proxy(sandbox_id)}/pty/{pty_id}/ws?" + ("mode=viewer" if viewer else "takeover=1")


class Evictions:
    """Open connections that must close. A terminal_lease notification names one ("<task_id>:<conn_id>"). A driver
    change names a task, and every controller whose person may no longer control its terminal goes."""

    def __init__(self) -> None:
        self.waiting: dict[str, tuple[str | None, asyncio.Event]] = {}  # key -> (the controller's person, event)

    def notify(self, _channel: str, payload: str) -> None:
        if watched := self.waiting.get(payload):
            watched[1].set()

    def watched_tasks(self) -> set[str]:
        return {key.split(":", 1)[0] for key in self.waiting}

    def evict_controllers(self, task_id: str, allowed: Callable[[str], bool]) -> None:
        for key, (actor, event) in self.waiting.items():
            if key.startswith(f"{task_id}:") and actor is not None and not allowed(actor):
                event.set()

    @contextlib.contextmanager
    def watch(self, task_id: str, conn_id: str, controller: str | None = None):
        """controller = the person, for a controlling connection; None for a viewer."""
        _, event = self.waiting.setdefault(f"{task_id}:{conn_id}", (controller, asyncio.Event()))
        try:
            yield event
        finally:
            self.waiting.pop(f"{task_id}:{conn_id}", None)


async def driver_changed(store: AttachStore, evictions: Evictions, task_id: str) -> None:
    """driver_lease changed hands: control of the terminal follows the driver, so close the old holder's
    controller with 4410. Viewers stay."""
    lease, now = await store.driver_lease(task_id), datetime.now(UTC)
    evictions.evict_controllers(task_id, lambda actor: terminal_control_allowed(lease, Actor(actor), now))


def listen_handlers(store: AttachStore, evictions: Evictions) -> tuple[Callable[[str, str], None], Callable[[], None]]:
    """(on_notify, on_connect) for listen_forever. Notifications sent while LISTEN was down are lost, so a reconnect
    re-reads the driver of every watched task. A missed terminal_lease takeover needs nothing: the old controller's
    next renew fails and evicts it."""
    loop = asyncio.get_running_loop()

    def on_notify(channel: str, payload: str) -> None:
        if channel == "driver_lease":
            loop.create_task(driver_changed(store, evictions, payload))
        else:
            evictions.notify(channel, payload)

    def on_connect() -> None:
        for task_id in evictions.watched_tasks():
            loop.create_task(driver_changed(store, evictions, task_id))

    return on_notify, on_connect


@dataclass
class AttachDeps:
    store: AttachStore
    upstream: Upstream
    evictions: Evictions


def input_counts(frame: str | bytes) -> tuple[int, int]:
    """(bytes, newlines) of stdin in one client frame, for the audit. Never the bytes themselves."""
    if isinstance(frame, bytes):
        data = frame[1:] if frame[:1] == b"\x00" else b""
        return len(data), data.count(b"\n") + data.count(b"\r")
    try:
        msg = json.loads(frame)
    except ValueError:
        return 0, 0
    if msg.get("type") != "stdin":
        return 0, 0
    data = str(msg.get("data", ""))
    return len(data.encode()), data.count("\n") + data.count("\r")


async def shared_pty(store: AttachStore, upstream: Upstream, task_id: str, attempt_no: int, sandbox_id: str) -> str:
    """The attempt's one PTY, with its shell running. A session is shared only once its shell started: execd
    refuses a viewer before that, so a viewer that found the id early was closed 1008."""
    existing = await store.pty_session(task_id, attempt_no)
    if existing and await upstream.alive(sandbox_id, existing):
        return existing
    created = await upstream.create(sandbox_id)
    await upstream.start_shell(sandbox_id, created)
    if existing:  # the old shell exited
        await store.forget_pty_session(task_id, attempt_no, existing)
    return await store.save_pty_session(task_id, attempt_no, created)


def build_attach_app(deps: AttachDeps) -> FastAPI:
    app = FastAPI(title="aidlc attach")
    store = deps.store

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True}

    @app.websocket("/v1/terminal")
    async def terminal(ws: WebSocket) -> None:
        await ws.accept()
        try:
            first = json.loads(await asyncio.wait_for(ws.receive_text(), AUTH_TIMEOUT_S))
        except (TimeoutError, ValueError, WebSocketDisconnect):
            await ws.close(4401, "send {type: auth, ticket} first")
            return
        ticket = await store.redeem(str(first.get("ticket", ""))) if first.get("type") == "auth" else None
        if ticket is None:
            await ws.close(4401, "invalid, expired or used ticket")
            return
        live = await store.live_attempt(ticket.task_id)
        if live is None:
            await ws.close(4404, "no live sandbox")
            return
        attempt_no, sandbox_id = live
        audit = lambda action, detail=None: store.audit(ticket.task_id, attempt_no, ticket.actor, ticket.mode, action, detail)  # noqa: E731
        conn_id = uuid.uuid4().hex
        control = ticket.mode == "control"
        acts = [Act.TERMINAL_CONTROL if control else Act.TERMINAL_VIEW] + ([Act.TAKEOVER] if ticket.takeover else [])
        spec = await store.task_spec(ticket.task_id)
        # Terminal acts are never an admin's, so the ticket's person is enough to decide.
        if denied := next((d for act in acts if (d := authorize(spec, Actor(ticket.actor), act)) is not None), None):
            await audit("denied", {"why": denied.code})
            await ws.close(4403, denied.why[:120])
            return
        # Watch before the driver check: a driver change from here on evicts this connection, and one before it fails
        # the check, so none falls between the two.
        with deps.evictions.watch(ticket.task_id, conn_id, ticket.actor if control else None) as evicted:
            if control:
                if not await store.tenant_allows_control(ticket.tenant_id):
                    await audit("denied", {"why": "tenant is view-only"})
                    await ws.close(4403, "view only")
                    return
                if not terminal_control_allowed(await store.driver_lease(ticket.task_id), Actor(ticket.actor),
                                                datetime.now(UTC)):
                    await audit("denied", {"why": "not_driver"})
                    await ws.close(4403, "another person drives this session")
                    return
                ok, holder = await store.take_lease(ticket.task_id, conn_id, ticket.actor, ticket.takeover)
                if not ok:
                    await audit("denied", {"holder": holder})
                    await ws.close(4409, f"controlled by {holder}"[:120])
                    return
                await audit("took_over" if holder else "attached", {"from": holder} if holder else {})
            else:
                await audit("attached")

            counts = {"input_bytes": 0, "input_lines": 0, "dropped_frames": 0}
            try:
                pty_id = await shared_pty(store, deps.upstream, ticket.task_id, attempt_no, sandbox_id)
                if evicted.is_set():  # the driver changed hands while the PTY was being found or made
                    raise _Evicted
                url = deps.upstream.ws_url(sandbox_id, pty_id, viewer=not control)
                async with websockets.connect(url, additional_headers=deps.upstream.headers, max_size=2**22) as up:
                    await _relay(ws, up, control, counts, evicted, lambda: store.renew_lease(ticket.task_id, conn_id))
            except _Evicted:
                await audit("evicted")
                with contextlib.suppress(Exception):
                    await ws.close(4410, "another person took control")
            except (websockets.WebSocketException, OSError, RuntimeError) as exc:
                log.warning("task %s: upstream terminal failed: %s", ticket.task_id, exc)
                with contextlib.suppress(Exception):
                    await ws.close(1011, "terminal unavailable")
            finally:
                if control:
                    await store.release_lease(ticket.task_id, conn_id)
                await audit("detached", counts)

    return app


class _Evicted(Exception):
    pass


async def _relay(ws: WebSocket, up, control: bool, counts: dict, evicted: asyncio.Event, renew) -> None:
    async def down() -> None:
        async for frame in up:
            if isinstance(frame, bytes):
                await ws.send_bytes(frame)
            else:
                await ws.send_text(frame)

    async def upward() -> None:
        while True:
            msg = await ws.receive()
            if msg["type"] == "websocket.disconnect":
                return
            frame = msg.get("bytes") if msg.get("bytes") is not None else msg.get("text")
            if frame is None:
                continue
            if not control:
                counts["dropped_frames"] += 1
                continue
            n, lines = input_counts(frame)
            counts["input_bytes"] += n
            counts["input_lines"] += lines
            await up.send(frame)

    async def lease() -> None:
        if not control:
            await asyncio.Event().wait()  # viewers hold no lease; the relay ends with a socket
        while True:
            try:
                await asyncio.wait_for(evicted.wait(), LEASE_RENEW_S)
                raise _Evicted
            except TimeoutError:
                if not await renew():
                    raise _Evicted from None

    tasks = [asyncio.create_task(c) for c in (down(), upward(), lease())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in done:
            if (exc := t.exception()) is not None and not isinstance(exc, WebSocketDisconnect):
                raise exc
    finally:
        for t in tasks:
            t.cancel()


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    dsn = os.environ["DATABASE_URL"]
    pool = await create_pool(dsn, min_size=1, max_size=10)
    evictions = Evictions()
    deps = AttachDeps(AttachStore(pool), Upstream(OpenSandboxConfig.from_env()), evictions)
    on_notify, on_connect = listen_handlers(deps.store, evictions)
    listener = asyncio.create_task(listen_forever(dsn, ["terminal_lease", "driver_lease"], on_notify, on_connect))
    server = uvicorn.Server(uvicorn.Config(build_attach_app(deps), host="0.0.0.0", port=8082, proxy_headers=False, ws_ping_interval=20))
    try:
        await server.serve()
    finally:
        listener.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
