"""aidlc-acp: the local ACP agent command for Zed, JetBrains, Neovim and any stdio ACP client. Python, in this repo.

Zed and the others launch agents as local stdio commands. The shim is that command: ACP over stdio to the editor,
ACP over WebSocket to the gateway. It is transport and auth only; it never interprets the session.

    // Zed settings.json
    "agent_servers": {
      "AIDLC orders": {"command": "aidlc-acp",
                       "args": ["--server", "https://aidlc.example.com", "--repo", "demo", "--agent", "codex"]},
      "AIDLC attach": {"command": "aidlc-acp", "args": ["--server", "https://aidlc.example.com"]}
    }

What it does that a bare stdio-to-WebSocket bridge would not:
  auth       a device-code login to the company IdP once (token in the OS keychain), then POST /v1/acp/tickets per
             connection; the ticket goes in initialize._meta.aidlc, never in a URL
  session/new  adds _meta.aidlc {idempotency_key, task} from its flags, so the gateway starts an interactive task
  reconnect  on a dropped socket: new ticket, initialize, session/load with _meta.aidlc.after = the last cursor it
             forwarded, so the editor never sees a second replay; jittered backoff, capped at 60 s
  ids        keeps the editor's JSON-RPC ids stable across reconnects: an open session/prompt stays open (the
             gateway answers it when its turn finishes); a re-issued permission request with a known request_id
             maps onto the editor's still-open request instead of opening a second dialog
  role       --watch connects as watcher; --takeover asks for the driver with takeover
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .contracts_live import Cursor, JsonRpcId


@dataclass
class ShimState:
    server: str
    cursor: Cursor | None = None
    editor_prompts: dict[int, JsonRpcId] = field(default_factory=dict)  # turn_no -> the editor's open prompt id
    editor_requests: dict[str, JsonRpcId] = field(default_factory=dict)  # request_id -> the editor's open request id
    pending_prompts: dict[JsonRpcId, str] = field(default_factory=dict)  # editor id -> idempotency_key, until accepted


async def main(argv: list[str]) -> int:
    raise NotImplementedError


async def bridge(state: ShimState) -> None:
    """stdin lines -> rewrite ids and add _meta -> socket; socket -> map ids back, drop cursors <= state.cursor ->
    stdout. On socket loss, `reconnect` and carry on; the editor's stream never closes until the editor closes it."""
    raise NotImplementedError


async def reconnect(state: ShimState) -> None:
    raise NotImplementedError
