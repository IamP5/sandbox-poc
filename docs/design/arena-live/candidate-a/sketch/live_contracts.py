"""Live-session additions to aidlc.contracts (the runner contract). Lands in src/aidlc/contracts.py.

Three hops, three protocols:
  client  <-> dispatch-api   our session protocol (client_protocol.py): WS, or SSE + POST /commands
  runner  <-> dispatch-api   the link (this file): one outbound WS the runner dials to ingest :8081
  runner  <-> agent          ACP v1 over stdio (agent_driver.py), one long-lived agent process per attempt

The canonical event model and the directive set live here, because both the runner and the control plane read
them. ACP types never cross this file: the runner normalizes them into LiveEvent payloads before they leave the pod.
"""
from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentKind, Close, Interrupt, RunnerEvent, RunTurn

LINK_V = 3  # RunnerEvent.v stays 2; the link frames carry their own version in Hello

# --------------------------------------------------------------------------- modes, settings, capabilities

Mode = Literal["plan", "ask", "edits", "auto"]
"""The one mode axis a person sees. Each dialect maps it to the agent's native mode (agent_driver.DIALECTS), and the
runner's PermissionBroker applies the same mode to whatever the agent still asks.
  plan   the agent plans and does not edit; every tool that changes something asks
  ask    reads and searches run; edits, commands, fetches ask
  edits  reads and edits run; commands and fetches ask
  auto   nothing asks. Batch is always auto."""


class SessionSettings(BaseModel):
    """What the person wants the live agent to run with. API-owned on the task row, versioned by settings_rev."""

    model_config = ConfigDict(frozen=True)
    mode: Mode
    model: str | None = None  # None = the profile's default (gateway) or the plan's pick (subscription)


class AgentCaps(BaseModel):
    """What one pinned agent build can do live. The API gates commands on it; the runner asserts it against the
    agent's ACP initialize answer and reports a mismatch as runner.error. Static per AgentKind, so the API needs no
    runner round trip to refuse a steer or a model switch. Tests pin set(LIVE_CAPS) == set(AgentKind)."""

    model_config = ConfigDict(frozen=True)
    modes: frozenset[Mode]
    steer: bool  # a message can join the running turn
    model_switch: bool
    questions: bool  # the agent asks free-form questions (ACP elicitation), not only permissions
    diffs: bool  # tool calls carry file diffs
    usage: bool  # token or cost reporting
    reload: bool  # an agent process restart inside one attempt resumes the ACP session (session/load)
    deny_reason: Literal["native", "steer", "none"]  # how a deny-with-reason reaches the agent


_C = AgentCaps
_ALL: frozenset[Mode] = frozenset({"plan", "ask", "edits", "auto"})
LIVE_CAPS: Mapping[AgentKind, AgentCaps] = MappingProxyType({
    AgentKind.STUB: _C(modes=_ALL, steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                       reload=True, deny_reason="native"),
    # claude-agent-acp 0.95.x, pinned to ACP v1 (steering is v1-only in that adapter)
    AgentKind.CLAUDE_CODE: _C(modes=_ALL, steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                              reload=True, deny_reason="steer"),
    # codex-acp 2.2.x over codex app-server
    AgentKind.CODEX: _C(modes=_ALL, steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                        reload=True, deny_reason="steer"),
    # our aidlc-copilot-acp shim over @github/copilot-sdk; copilot --acp is not used (it auto-approves, #4537)
    AgentKind.COPILOT: _C(modes=frozenset({"ask", "edits", "auto"}), steer=True, model_switch=True, questions=True,
                          diffs=False, usage=True, reload=False, deny_reason="steer"),
    # kiro-cli acp (V3); experimental, never run against a real account
    AgentKind.KIRO: _C(modes=frozenset({"ask", "auto"}), steer=True, model_switch=True, questions=False,
                       diffs=False, usage=False, reload=True, deny_reason="none"),
})


class LivePolicy(BaseModel):
    """Part of TaskSpec (field `live`). Batch is a policy on the same path: mode auto, nobody is asked."""

    model_config = ConfigDict(frozen=True)
    mode: Mode | None = None  # None = "ask" when interactive, "auto" for batch. TaskSpec rejects batch + non-auto
    permission_timeout_s: int | None = Field(None, ge=30, le=8 * 3600)  # None = wait until the turn's soft deadline


# --------------------------------------------------------------------------- canonical events (durable lane)

LiveEventType = Literal[
    # kept from today
    "runner.started", "repo.cloned", "turn.started", "agent.usage", "verify.finished", "turn.finished",
    "runner.finished", "runner.error",
    # new
    "user.message",  # a turn's instruction or a steer, as delivered to the agent
    "agent.text",  # a coalesced chunk of assistant text or thinking, offset-addressed
    "agent.message",  # end of one text block; carries no text, only its id and length
    "agent.tool_call",  # whole-entity upsert of one tool call (status, input, diff content)
    "agent.plan",  # the agent's plan or todo list, whole
    "request.opened",  # a permission prompt or a question the agent is waiting on
    "request.resolved",  # how it ended, and who ended it
    "session.settings",  # settings the agent now runs with (applied rev, available modes and models)
]
"""Replaces contracts.EventType. agent.tool_use is gone (agent.tool_call supersedes it), and agent.message no
longer carries text (agent.text does). Every payload below passes the runner's redactor before it is framed."""


class UserMessage(BaseModel):
    source: Literal["turn", "steer"]
    turn_no: int
    steer_id: str | None = None  # set exactly when source is "steer"
    actor: str
    text: str


TextKind = Literal["text", "thought"]


class AgentText(BaseModel):
    """Durable chunk. Concatenating a stream's chunks by offset gives the block's text. Deltas (ephemeral) carry
    the same coordinates, so a client merges live and replayed text by (stream, offset) and never doubles it."""

    stream: str  # "m:<message_id>", minted by the runner per text block
    kind: TextKind
    offset: int = Field(ge=0)  # in redacted-text characters
    text: str = Field(max_length=16_000)


class AgentMessage(BaseModel):
    stream: str
    kind: TextKind
    chars: int  # final length; a client that has fewer characters asks for a resync


ToolKind = Literal["read", "edit", "delete", "move", "search", "execute", "think", "fetch", "other"]
ToolStatus = Literal["pending", "awaiting_answer", "in_progress", "completed", "failed", "cancelled"]


class DiffContent(BaseModel):
    type: Literal["diff"] = "diff"
    path: str
    old_text: str | None  # None = a new file
    new_text: str
    truncated: bool = False  # either side cut at 64 KB; the turn's commit has the full change


class TextContent(BaseModel):
    type: Literal["text"] = "text"
    text: str = Field(max_length=16_000)


class AgentToolCall(BaseModel):
    """Emitted whole on every status change, so the latest one per tool_call_id is the truth (idempotent replay).
    Live output between status changes goes on the ephemeral lane as `t:<tool_call_id>` deltas."""

    tool_call_id: str
    title: str
    kind: ToolKind
    status: ToolStatus
    input_summary: str = ""
    input: dict = Field(default_factory=dict)  # clipped like any event value
    locations: tuple[str, ...] = ()
    content: tuple[Annotated[DiffContent | TextContent, Field(discriminator="type")], ...] = ()


OptionKind = Literal["allow_once", "allow_always", "reject_once", "reject_always"]


class RequestOption(BaseModel):
    option_id: str  # the agent's own id, kept verbatim so the answer maps back exactly
    kind: OptionKind
    label: str


class RequestOpened(BaseModel):
    """The agent is blocked on a person. One request id per attempt; ingest projects it into permission_request."""

    request_id: str  # runner-minted, "r-<attempt>-<n>"
    kind: Literal["permission", "question"]
    turn_no: int
    tool_call_id: str | None = None  # permission only
    title: str
    options: tuple[RequestOption, ...] = ()  # permission only
    question_schema: dict | None = None  # question only: the ACP form elicitation schema
    deadline: str | None = None  # ISO time the runner will deny it by itself; None = the turn's soft deadline


ResolvedBy = Literal["person", "policy", "timeout", "turn_end"]


class RequestResolved(BaseModel):
    request_id: str
    outcome: Literal["allowed", "denied", "answered", "cancelled"]
    option_id: str | None = None
    by: ResolvedBy
    answer_id: str | None = None  # the command receipt that answered it; set exactly when by is "person"
    actor: str | None = None


class SessionSettingsApplied(BaseModel):
    rev: int
    settings: SessionSettings
    applied: bool
    reason: str = ""  # why not applied, e.g. "model not offered by the agent"
    available_modes: tuple[Mode, ...] = ()
    available_models: tuple[str, ...] = ()


# --------------------------------------------------------------------------- directives (control plane -> runner)


class Steer(BaseModel):
    kind: Literal["steer"] = "steer"
    steer_id: str
    turn_no: int  # deliver only while this turn runs
    text: str
    actor: str


class Answer(BaseModel):
    kind: Literal["answer"] = "answer"
    answer_id: str
    request_id: str
    decision: Literal["allow_once", "allow_always", "deny", "answer"]
    reason: str = ""  # deny only
    values: dict | None = None  # answer (a question) only
    actor: str


class ApplySettings(BaseModel):
    kind: Literal["settings"] = "settings"
    rev: int
    settings: SessionSettings


LiveDirective = Annotated[RunTurn | Interrupt | Close | Steer | Answer | ApplySettings, Field(discriminator="kind")]


class DirectiveSet(BaseModel):
    """The whole desired state for one attempt, recomputed by domain.directives_for whenever a row changes and
    pushed whole. Order is the order the runner applies: settings, answers, steers, interrupt, run, close.
    Every item carries its own identity (rev, answer_id, steer_id, turn_no), so a re-sent set is a no-op.
    The empty set replaces Wait."""

    items: tuple[LiveDirective, ...] = ()


# --------------------------------------------------------------------------- the link (runner <-> ingest WS)
# URL  ws://dispatch-api.aidlc-system:8081/internal/v1/attempts/{task_id}/{attempt_no}/link
# Auth Authorization: Bearer <grant> on the upgrade. 401 bad grant; 410 at the upgrade, or close 4410 later,
#      when the attempt is no longer the task's live one (the runner exits 0 without a FinalReport, as today).
# GET /input, PUT /turns/{n}/report and PUT /report stay plain HTTP: large, retried, frozen-report semantics.
# POST /events and GET /inbox are deleted; this socket replaces both.


class Hello(BaseModel):
    type: Literal["hello"] = "hello"
    v: Literal[3] = 3
    next_seq: int  # the daemon's next event seq; ingest already dedupes on (task, attempt, seq)
    current: int  # turn running now, 0 = none
    ready: bool
    signed_in: bool | None = None  # subscription only


class RunnerState(BaseModel):
    """Sent on change. The WS ping every 10 s is the heartbeat (runner_seen_at, throttled to 5 s)."""

    type: Literal["state"] = "state"
    current: int
    ready: bool
    signed_in: bool | None = None


class Events(BaseModel):
    """Durable batch. Flushed at once for request.*, turn.* and user.message; otherwise within 100 ms."""

    type: Literal["events"] = "events"
    events: tuple[RunnerEvent, ...]


class Delta(BaseModel):
    """Ephemeral: never stored. Coalesced to 50 ms in the runner, at most 4 KB of text per frame (it rides a
    Postgres NOTIFY payload across replicas). A durable agent.text covering the same offsets follows within 250 ms."""

    type: Literal["delta"] = "delta"
    turn_no: int
    stream: str  # "m:<message_id>" (text, thought) or "t:<tool_call_id>" (tool output)
    kind: Literal["text", "thought", "tool_output"]
    offset: int
    text: str = Field(max_length=4096)


RunnerFrame = Annotated[Hello | RunnerState | Events | Delta, Field(discriminator="type")]


class Directives(BaseModel):
    type: Literal["directives"] = "directives"
    set: DirectiveSet


class Ack(BaseModel):
    type: Literal["ack"] = "ack"
    upto_seq: int  # every event with seq <= upto_seq is committed; the runner drops them from its buffer


IngestFrame = Annotated[Directives | Ack, Field(discriminator="type")]
