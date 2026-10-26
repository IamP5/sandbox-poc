"""`aidlc live`: the local client. New console script in the `client` extra (httpx, websockets, textual optional).

    aidlc live <task-id>              terminal UI: the same items, answers with y/a/n, Ctrl-C interrupts
    aidlc live <task-id> --watch      read only
    aidlc live <task-id> --acp        an ACP agent over stdio for Zed, JetBrains or Neovim:
                                      {"agent_servers": {"aidlc": {"command": "aidlc", "args": ["live", "--acp", "<task>"]}}}

Auth: the user's AIDLC token from `aidlc login` (OIDC device flow in production). It calls dispatch-api for a
ticket and dispatch-attach for the socket, exactly like the web app. It never talks to a sandbox or OpenSandbox.

The ACP bridge is the one place ACP meets the outside, and it is a translation on the user's machine:
  our items                      -> session/update (agent_message_chunk as text deltas computed from whole-text
                                    upserts, tool_call / tool_call_update with diff content, plan)
  Approval pending               -> session/request_permission; the editor's choice -> Answer
  Question pending               -> elicitation/create
  session/prompt while idle      -> POST /turns, then wait for that turn's TurnItem to finish -> stopReason
  session/prompt while running   -> steer frame if caps.steer, else POST /turns (queued); ACP v1 has no rule
  session/cancel                 -> interrupt frame
  session/load                   -> replay the view (Hello after_seq 0) as session/update
  session/set_mode / config      -> PUT /config
The editor is one more client under the same lease: it drives only with a DRIVE ticket, and a takeover in the
app evicts it like any tab. Here the bridge is the ACP agent side, so the editor's fs and terminal capabilities
go unused: the files live in the pod.
"""
from __future__ import annotations


async def run_tui(task_id: str, role: str) -> int:
    raise NotImplementedError


async def run_acp_bridge(task_id: str) -> int:
    raise NotImplementedError
