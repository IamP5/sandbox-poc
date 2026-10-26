"""Changes to src/aidlc/dispatch/attach.py: a session relay beside the terminal relay. Same process, same role
(aidlc_attach), same OpenSandbox client, same tickets, same lease code, one more channel.

Why attach and nothing new: it is already one of the two processes NetworkPolicy lets reach the OpenSandbox
server, and that reachability is the security boundary, because the single-tenant server proxy does not check the
API key (measured on kind). A new relay Deployment would be a third such process. dispatch-api must stay off
that list. So the live session rides the one path that already exists:

    client --(ticket)--> attach --(server proxy, no key needed)--> execd :44772 /proxy/47321 --> runner 127.0.0.1

No NetworkPolicy changes. The new surface inside the pod (the session server) is authenticated by a token only
attach can sign, so the unauthenticated hops in between gain nothing from it.

Routes:
  :8082  WS  /v1/session                 the app's live view
  :8084  GET /s/{task_id}/ui/{path}      the pod UI's static files, fetched from the pod (read-only image files)
         WS  /s/{task_id}/session        the pod UI's live socket: the same handler as /v1/session
The pod UI gets its own origin (8084 on kind, a separate host in production): no cookies, the ticket rides in
the URL fragment and the first frame, CSP connect-src 'self'. Its JS comes from the pod, so it is trusted no more
than the pod is: it can only ever act on its own session, as the person who opened the link.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from ..contracts_live import SESSION_PATH, SESSION_PORT, UI_PATH, RelayToken, Role
from ..wire import COMMANDS

EXECD_PORT: Final = 44772
RELAY_TOKEN_TTL_S: Final = 30
UI_FILES: Final = frozenset({"index.html", "app.js", "app.css"})  # the only paths fetched for the pod UI


def session_upstream_path(sandbox_id: str) -> str:
    """Takes no port: execd would proxy any loopback port, so the port must never come from a request."""
    return f"/sandboxes/{sandbox_id}/proxy/{EXECD_PORT}/proxy/{SESSION_PORT}{SESSION_PATH}"


def ui_upstream_path(sandbox_id: str, name: str) -> str:
    if name not in UI_FILES:
        raise ValueError("not a pod UI file")
    return f"/sandboxes/{sandbox_id}/proxy/{EXECD_PORT}/proxy/{SESSION_PORT}{UI_PATH}{name}"


@dataclass(frozen=True)
class Forward:
    frame: str


@dataclass(frozen=True)
class Drop:
    why: str


def filter_client_frame(role: Role, raw: str) -> Forward | Drop:
    """Parse only `type` (and the audited fields). A watcher's commands are dropped here and refused again in the
    pod. auth/relay_auth frames from a client are dropped: only attach speaks relay_auth upstream."""
    raise NotImplementedError


def audit_detail(raw: str) -> tuple[str, dict] | None:
    """For a forwarded command: ("answered", {request_id, decision}) | ("interrupted", {turn_no})
    | ("steered", {turn_no, chars}). Never the steer text: it is in the coarse event, redacted in the pod."""
    raise NotImplementedError


def mint_relay_token(signing_pem: bytes, *, task_id: str, attempt_no: int, sandbox_id: str, actor: str, role: Role,
                     epoch: int) -> str:
    """RelayToken signed with grant.sign's Ed25519 scheme (generalized to any frozen model). exp = now + 30 s."""
    raise NotImplementedError


async def session(ws, deps) -> None:
    """The handler for both /v1/session and /s/{task_id}/session. Mirrors terminal():

      1. first frame Auth{ticket} within 10 s, else 4401. redeem (mode drive | watch).
      2. live_attempt(task) else 4404. authorize(spec, actor, DRIVE or WATCH [+ TAKEOVER]) else 4403 + audit denied.
      3. drive: take_lease(task, Channel.SESSION, conn_id, actor, takeover) -> (ok, holder, epoch); 4409 if held.
         The epoch is the lease row's, from the global sequence.
      4. connect upstream (the server proxy, no key header needed but sent anyway: it costs nothing and keeps
         working if we move to a tenant provider, where the proxy would require it).
      5. send RelayAuth{mint_relay_token(...)} upstream. Then relay:
           down: runner frames to the client unchanged.
           up:   filter_client_frame; audit commands; forward.
           lease: renew every 10 s; eviction NOTIFY or a failed renew -> close 4410 (the runner also refuses this
                  connection's next command, because the new driver's token carries a higher epoch).
      6. on exit: release the lease (drive), audit detached with frame counts.
    A watcher holds no lease and renews nothing. A live driver counts as activity for the idle timer."""
    raise NotImplementedError


async def ui_file(task_id: str, name: str, deps) -> object:
    """GET the static file from the pod through the proxy and return it with CSP and nosniff headers.
    No ticket needed: the bundle is public. The live socket is what needs a ticket."""
    raise NotImplementedError
