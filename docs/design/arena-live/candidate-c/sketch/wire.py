"""Session protocol v1: the frames on the live WebSocket. One protocol on both legs:

  client  --WS /v1/session (attach :8082) or /s/<task>/session (link origin :8084)-->  dispatch-attach
  attach  --WS /v1/sandboxes/<id>/proxy/44772/proxy/47321/session (OpenSandbox server proxy, then execd)-->  runner

The only difference between the legs is the first frame: the client sends Auth{ticket} to attach, attach sends
RelayAuth{token} to the runner. After that attach forwards the client's frames (dropping a watcher's commands)
and the runner's frames unchanged. Attach parses `type` and the command fields it audits, nothing else, so a
new event kind needs no attach change.

The log model is t3code's: every Event is a whole-entity upsert of one Item, and the server keeps, per item, the
seq of its latest version. Replay from any `after_seq` is therefore exact and bounded by the number of items, not
by time: `SessionView.since(after_seq)` (runner/session_server.py). A wrong `epoch` (another attempt) means the
client starts from zero.
"""
from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

from .contracts_live import LiveCaps, Mode, Role

PROTOCOL = 1

# --------------------------------------------------------------------------- items (what a client renders)

ToolKind = Literal["read", "edit", "delete", "move", "search", "execute", "think", "fetch", "other"]  # ACP's


class FileDiff(BaseModel):
    path: str
    old_text: str | None = None  # None = new file
    new_text: str
    truncated: bool = False  # either side clipped at 64 KiB


class _Item(BaseModel):
    id: str  # stable for the item's life; also on the coarse event, so SSE and live dedupe
    turn_no: int | None = None


class TurnItem(_Item):
    kind: Literal["turn"] = "turn"  # id "turn-<n>"
    instruction: str
    actor: str
    status: Literal["running", "succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra", "blocked"]


class UserMessage(_Item):
    kind: Literal["user_message"] = "user_message"
    text: str
    actor: str
    via: Literal["turn", "steer"]


class AgentMessage(_Item):
    kind: Literal["agent_message"] = "agent_message"
    text: str  # the whole text so far, redacted, minus the redaction horizon until done
    done: bool = False


class Thought(_Item):
    kind: Literal["thought"] = "thought"
    text: str
    done: bool = False


class ToolCall(_Item):
    kind: Literal["tool_call"] = "tool_call"
    tool: ToolKind
    title: str
    input_summary: str
    status: Literal["pending", "running", "completed", "failed"]
    output: str = ""  # clipped tail, 64 KiB
    diffs: tuple[FileDiff, ...] = ()


class Approval(_Item):
    """A pending permission request is this item with status "pending". It lives in the runner, inside the
    turn that waits on it. Nothing else stores its liveness: the control plane derives "expired" from the
    attempt's outcome (domain.approval_view), because a request cannot outlive the agent process waiting on it."""

    kind: Literal["approval"] = "approval"
    tool_call_id: str | None
    title: str
    detail: str  # the command, the path, or the plan text for leaving plan mode
    options: tuple[Literal["allow_once", "allow_always", "deny"], ...]
    status: Literal["pending", "allowed", "denied", "expired", "cancelled"]
    by: str | None = None  # actor, "policy:auto", "policy:timeout"
    reason: str = ""
    deadline: str  # ISO time; min(approval_timeout_s, the turn's soft deadline)


class Question(_Item):
    """ACP elicitation (Claude AskUserQuestion, Codex requestUserInput), answered with Answer.answers."""

    kind: Literal["question"] = "question"
    prompt: str
    fields: tuple[dict, ...]  # ACP form schema, passed through
    status: Literal["pending", "answered", "dismissed", "expired"]
    by: str | None = None
    deadline: str


class PlanItem(_Item):
    kind: Literal["plan"] = "plan"
    entries: tuple[dict, ...]  # ACP plan entries {content, status, priority}


class SessionState(_Item):
    """id "session". The one item that is not part of a turn."""

    kind: Literal["session"] = "session"
    agent: str
    mode: Mode
    model: str | None
    config_rev: int
    running_turn: int | None
    driver: str | None  # the actor holding the highest epoch seen
    watchers: int
    caps: dict  # LiveCaps as JSON


Item = Annotated[
    TurnItem | UserMessage | AgentMessage | Thought | ToolCall | Approval | Question | PlanItem | SessionState,
    Field(discriminator="kind"),
]

# --------------------------------------------------------------------------- client -> server


class Auth(BaseModel):
    """Client to attach only. The ticket comes from POST /v1/tasks/{id}/session, single use, 60 s."""

    type: Literal["auth"] = "auth"
    ticket: str


class RelayAuth(BaseModel):
    """Attach to runner only. A signed RelayToken."""

    type: Literal["relay_auth"] = "relay_auth"
    token: str


class Hello(BaseModel):
    type: Literal["hello"] = "hello"
    epoch: str | None = None  # the epoch the client's cursor belongs to
    after_seq: int = 0


class _Command(BaseModel):
    command_id: str = Field(min_length=8, max_length=64)  # client-generated; a repeat gets the first Ack


class Answer(_Command):
    type: Literal["answer"] = "answer"
    request_id: str  # Approval.id or Question.id
    decision: Literal["allow_once", "allow_always", "deny"] | None = None
    answers: dict | None = None  # for a Question
    reason: str = Field("", max_length=2000)  # deny reason; ACP v1 has no field for it, see agent.py


class InterruptTurn(_Command):
    type: Literal["interrupt"] = "interrupt"
    turn_no: int  # must be the running turn, so a late click never stops the next one


class Steer(_Command):
    type: Literal["steer"] = "steer"
    turn_no: int
    text: str = Field(min_length=1, max_length=50_000)


class Ping(BaseModel):
    type: Literal["ping"] = "ping"


ClientFrame = Annotated[Auth | RelayAuth | Hello | Answer | InterruptTurn | Steer | Ping, Field(discriminator="type")]
COMMANDS = frozenset({"answer", "interrupt", "steer"})  # what attach drops from a watcher and audits for a driver

# --------------------------------------------------------------------------- server -> client


class Welcome(BaseModel):
    type: Literal["welcome"] = "welcome"
    protocol: int = PROTOCOL
    epoch: str  # "t-<task>-a<n>.<boot nonce>"
    role: Role
    actor: str
    high_water: int


class Event(BaseModel):
    type: Literal["event"] = "event"
    seq: int
    item: Item


class Synced(BaseModel):
    """End of catch-up. Live events follow."""

    type: Literal["synced"] = "synced"
    seq: int


class Ack(BaseModel):
    type: Literal["ack"] = "ack"
    command_id: str
    ok: bool
    error: Literal["not_driver", "stale_driver", "not_running", "unknown_request", "already_resolved",
                   "unsupported", "invalid"] | None = None


class Bye(BaseModel):
    """Sent before the runner closes a socket. Close codes: 4401 bad relay token, 4403 role, 4409 stale driver,
    4429 slow consumer (reconnect with after_seq), 4000 session over (attempt closed or lost)."""

    type: Literal["bye"] = "bye"
    code: int
    reason: str


ServerFrame = Annotated[Welcome | Event | Synced | Ack | Bye, Field(discriminator="type")]


def caps_json(caps: LiveCaps) -> dict:
    raise NotImplementedError
