"""The runner as an in-pod ACP proxy. Changes to aidlc/runner/daemon.py, events.py and driver.py.

Unchanged: the lock and state file, GET /input, the clone, the seat, snapshot and verify, clip and withhold_secrets,
PUT TurnReport and FinalReport, the 410 rule, exit codes, SIGTERM. Gone: the inbox long poll, POST /events, and one
CLI process per turn. New: one long-lived agent child per attempt (an ACP agent over stdio, or an in-process
translator with the same interface), and one outbound WebSocket to ingest that carries ACP both ways.

  agent child --stdio ACP--> AgentPeer --adapter.up--> Coalescer --Redactor--> seq --> GatewayLink --WS--> ingest
  agent child <--stdio ACP-- AgentPeer <--adapter.down-- LiveSession <------------------- GatewayLink <--WS-- ingest

The runner never decides policy. Every agent request goes up, and the answer comes down from the gateway, which
records who answered. The only things it answers itself are fs/* and terminal/* (-32601): the agent's tools run on the
pod's own disk and shell, so nothing is lost, and nothing can ever reach a client's machine.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from aidlc.contracts import RunnerInput, TurnReport

from .adapters_live import LiveAdapter
from .contracts_live import Frame, Hello, Json, JsonRpcId, LiveCaps, Status

CANCEL_GRACE_S = 10.0  # session/cancel, then respawn the child if the prompt has not answered
COALESCE_S = 0.05  # streaming chunks merge for 50 ms before they get a seq: t3code's figure, under human notice
MAX_UNACKED_BYTES = 64 * 1024 * 1024  # past this the runner stops reading the agent: backpressure, not loss
TOOL_CONTENT_CAP = 256 * 1024  # a tool_call content or diff block larger than this becomes a summary + _meta.truncated


class AgentPeer:
    """JSON-RPC over the child's stdin/stdout (newline-delimited), or over an in-process translator's queues.
    Own process group, minimal env (adapter.env, never the grant), 32 MB line limit, stderr tail kept for outcomes."""

    async def start(self, argv: list[str], env: dict[str, str], cwd: str) -> None:
        raise NotImplementedError

    async def request(self, method: str, params: Json) -> Json:
        raise NotImplementedError  # raises AgentRpcError(code, message, data) on a JSON-RPC error

    async def notify(self, method: str, params: Json) -> None:
        raise NotImplementedError

    def on_request(self, handler: Callable[[JsonRpcId, str, Json], Awaitable[None]]) -> None:
        """Agent -> client requests: session/request_permission, elicitation/create, fs/*, terminal/*."""
        raise NotImplementedError

    def on_notification(self, handler: Callable[[str, Json], None]) -> None:
        raise NotImplementedError

    async def respond(self, rpc_id: JsonRpcId, result: Json | None = None, error: Json | None = None) -> None:
        raise NotImplementedError

    async def kill(self) -> None:
        """SIGINT the group, 10 s, SIGKILL: driver.stop_group, reused."""
        raise NotImplementedError


class Coalescer:
    """Merges adjacent agent_message_chunk / agent_thought_chunk of one messageId, and successive tool_call_update
    of one toolCallId, within COALESCE_S. Any other frame flushes first, so order is kept."""

    def push(self, frame: Frame) -> list[Frame]:
        raise NotImplementedError

    def flush(self) -> list[Frame]:
        raise NotImplementedError


class StreamRedactor:
    """The existing Redactor, made safe for deltas. A secret can be split across two chunks, so the redactor holds
    back the last `window` characters of each streaming message (window >= the longest value it knows, at least
    256) until more text arrives or the message ends, and scrubs the joined text. Every frame passes it: updates,
    requests (tool inputs), lifecycle data. Nothing else leaves the runner."""

    def __init__(self, scrub: Callable[[object], object], window: int = 256) -> None:
        self.scrub = scrub
        self.window = window

    def feed(self, frame: Frame) -> list[Frame]:
        raise NotImplementedError

    def end_message(self, message_id: str) -> list[Frame]:
        raise NotImplementedError


@dataclass
class GatewayLink:
    """The outbound socket. Dials ws://INGEST/internal/v1/attempts/{t}/{n}/acp with the grant header (trust_env off,
    as today). Backoff 0.25 s to 5 s on failure; 4410 = Gone, exit like a 410. Keeps every frame after the last Ack
    and resends them on reconnect; ingest is idempotent on seq. Runs the gateway's initialize and session/resume
    as an ACP agent would, then sends Hello."""

    url: str
    grant: str
    unacked: list[Frame] = field(default_factory=list)
    acked_through: int = -1
    seq: int = 0

    async def run(self, hello: Callable[[], Hello], inbound: Callable[[str, JsonRpcId | None, Json], Awaitable[None]]) -> None:
        raise NotImplementedError

    def send_update(self, frame: Frame, turn_no: int | None) -> None:
        """Stamp _meta.aidlc {seq, turn_no}, append to unacked, write if connected. Never awaits the network."""
        raise NotImplementedError

    def send_event(self, type_: str, data: Json, turn_no: int | None) -> None:
        """A lifecycle `_aidlc/event` in the same seq space. Replaces EventSink.emit."""
        raise NotImplementedError

    async def request_up(self, request_key: str, method: str, params: Json) -> Json:
        """Forward an agent request with id = request_key; resent on reconnect until answered. Returns the answer."""
        raise NotImplementedError

    async def status(self, s: Status) -> None:
        raise NotImplementedError

    async def flush(self, within_s: float) -> None:
        """Wait until acked_through covers everything sent, or give up. Before each TurnReport, as sink.flush(5)."""
        raise NotImplementedError


@dataclass
class OpenTurn:
    turn_no: int
    tries: int
    upstream_id: JsonRpcId  # the gateway's session/prompt id, answered after the TurnReport is stored
    task: asyncio.Task[TurnReport]
    waited_s: float = 0.0  # time spent on open agent requests; the soft deadline excludes it


class LiveSession:
    """Replaces Session.serve and run_turn. One agent child for the attempt; turns are ACP prompts to it."""

    def __init__(self, inp: RunnerInput, adapter: LiveAdapter, link: GatewayLink, peer: AgentPeer) -> None:
        self.inp = inp
        self.adapter = adapter
        self.link = link
        self.peer = peer
        self.caps: LiveCaps | None = None
        self.native_session: str | None = None  # the vendor's session id: a ref, never shown upward
        self.turn: OpenTurn | None = None
        self.open_requests: dict[str, JsonRpcId] = {}  # request_key -> the agent's request id
        self.steers_applied: set[int] = set()
        self.settings_rev = 0
        self.reported: set[int] = set()

    async def start_agent(self) -> None:
        """Spawn, `initialize` (clientCapabilities: fs false, terminal false, elicitation.form {}), then `session/new`
        with cwd=/workspace/repo, mcpServers=[], the adapter's _meta (batch: the vendor's bypass mode, so batch asks
        nothing, as today; interactive: canonical `ask`). caps = adapter.caps(init, new). Apply the newest setting from
        RunnerInput.live (mode, model, allow rules). The task prompt file says "You run unattended" only in batch."""
        raise NotImplementedError

    async def on_gateway(self, method: str, rpc_id: JsonRpcId | None, params: Json) -> None:
        """Dispatch a frame from the gateway. Every item is idempotent by its id:
          session/prompt id turn:<n>:<t>   start `run_turn` unless turn n is running or reported (today's `current`)
          session/cancel                   cancel ladder on the open turn
          session/close                    stop a straggler, final(), respond, exit 0 (today's Close)
          response to request_key          peer.respond(agent id, adapter.down(answer)); drop from open_requests
          _session/steering id steer:<n>   adapter.down -> the agent; on its ok, steers_applied.add(n), respond
          session/set_config_option set:<rev>  adapter.down; settings_rev = rev on the agent's ok"""
        raise NotImplementedError

    async def on_agent_request(self, agent_id: JsonRpcId, method: str, params: Json) -> None:
        """session/request_permission and elicitation/create: key = f"{turn_no}:{n}" (n counts per turn), remember
        agent_id, redact, link.request_up. fs/* and terminal/*: respond -32601. Time spent open counts in waited_s."""
        raise NotImplementedError

    def on_agent_update(self, method: str, params: Json) -> None:
        """session/update: adapter.up (dialect), cap tool content, Coalescer, StreamRedactor, link.send_update.
        sessionId is replaced by the task id here, so the native id never leaves the pod."""
        raise NotImplementedError

    async def run_turn(self, turn_no: int, prompt: list[Json], timeout_s: int, history: list[Json]) -> TurnReport:
        """One turn = one ACP prompt.
          1. send_event turn.started; send_update user_message_chunk(prompt, actor) so the log holds the prompt.
          2. r = peer.request("session/prompt", adapter.down(prompt with history briefs as a leading text block)),
             raced against the soft deadline (timeout_s + waited_s) and the cancel event.
          3. outcome = adapter.outcome(stopReason or AgentRpcError, stderr tail): succeeded / interrupted / capped /
             agent_failed / infra / blocked (SIGNALS, as today).
          4. snapshot; verify, each command reported as a synthetic ACP tool_call (kind execute, terminal content),
             so any ACP client shows it; clip_patch; withhold_secrets; send_event turn.finished; link.flush(5).
          5. PUT TurnReport (agent_session_ref = native_session). Respond to the gateway's session/prompt."""
        raise NotImplementedError

    async def cancel_ladder(self, why: str) -> None:
        """session/cancel to the agent. If the prompt has not answered within CANCEL_GRACE_S: kill the child,
        send_event agent.restarted, start_agent again, then `session/load` of native_session when caps.native_load
        (Claude, Codex, Kiro), else the next turn starts cold with history briefs, as a new attempt does. The turn
        reports `interrupted` (or `timed_out`) with the partial patch either way."""
        raise NotImplementedError

    def hello(self) -> Hello:
        raise NotImplementedError

    async def serve(self) -> int:
        """Runs link.run, the agent's stdout/notifications, the seat watcher and the open turn until Close or Gone.
        A child that exits on its own between turns is respawned (agent.restarted); during a turn it ends the turn
        agent_failed, or infra if it cannot start (missing CLI, gateway unreachable), which ends the attempt as today."""
        raise NotImplementedError
