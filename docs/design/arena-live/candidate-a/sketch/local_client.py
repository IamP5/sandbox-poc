"""Local clients on a developer's laptop. Lands in src/aidlc/client/ as the `aidlc` console script (extra `client`).

  aidlc login                       OIDC device flow against the AIDLC IdP (kind: tenant token + --actor)
  aidlc attach <task> [--watch]     a terminal UI on the session protocol: stream, prompts, interrupt (Esc),
                                    mode cycle (Shift-Tab), queue vs steer (Enter vs Alt-Enter)
  aidlc acp <task>                  an ACP agent over stdio, for Zed or any ACP client: the editor spawns it

Both are clients of client_protocol.py and nothing else. They hold no sandbox credential and reach only
dispatch-api's public port. A local client is one more watcher until it sends a command, which takes the driver
lease like any tab of the same person.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from client_protocol import Receipt, ServerFrame, SessionSnapshot
from live_domain import Command


@dataclass
class Transcript:
    """The client-side fold. Text is merged by (stream, offset) from both deltas and durable agent.text, so a
    reconnect never doubles or drops text; tool calls are last-write-wins by tool_call_id; requests by id."""

    cursor: int = 0
    text: dict[str, list[str]] = field(default_factory=dict)
    tools: dict[str, dict] = field(default_factory=dict)
    requests: dict[str, dict] = field(default_factory=dict)

    def apply(self, frame: ServerFrame) -> None:
        raise NotImplementedError


class LiveClient:
    """One task's socket with reconnect. Jittered backoff capped at 30 s; on reconnect subscribes with `after`
    = transcript.cursor. Commands are resent with the same id until a Receipt arrives (idempotent server side)."""

    def __init__(self, api_url: str, task_id: str, token: str, client_id: str) -> None: ...

    async def frames(self) -> AsyncIterator[ServerFrame]:
        raise NotImplementedError
        yield  # pragma: no cover

    async def send(self, cmd: Command) -> Receipt:
        raise NotImplementedError

    async def snapshot(self) -> SessionSnapshot:
        raise NotImplementedError


class AcpBridge:
    """`aidlc acp <task>`: ACP agent side toward the editor, session protocol toward dispatch-api.

      initialize        -> agentCapabilities {loadSession: true}; _meta.steering per the task's caps
      session/new       -> attaches to the task (one ACP session = one AIDLC task; cwd is informational)
      session/load      -> subscribe(after=None) and replay the durable log as session/update: the replay ACP v1
                           itself lacks, served from our log
      session/prompt    -> Send(queue), then stream updates until that turn's turn.finished -> stopReason
                           (succeeded -> end_turn, interrupted -> cancelled, others -> end_turn + a notice)
      session/cancel    -> InterruptTurn
      _session/steering -> Send(steer)
      set_mode / set_config_option -> Configure
      request.opened    -> session/request_permission (or elicitation/create) to the editor -> AnswerRequest
      deltas            -> agent_message_chunk / agent_thought_chunk; agent.tool_call -> tool_call(_update)
    The editor's fs/* and terminal/* are never called: the files live in the pod. A diff shows in the editor as
    tool-call diff content; the branch aidlc/<task_id> is how the work reaches the laptop."""

    def __init__(self, client: LiveClient) -> None: ...

    async def serve_stdio(self) -> int:
        raise NotImplementedError


def main(argv: list[str]) -> int:
    raise NotImplementedError
