"""The AIDLC ACP profile: what every hop speaks. Additions to aidlc/contracts.py.

One protocol on all three hops: ACP v1 (protocolVersion 1, stable schema pinned at schema-v1.26.0), JSON-RPC 2.0.

  client  <-> gateway   ACP over WebSocket (the RFD's WebSocket profile only; Streamable HTTP needs HTTP/2, which
                        uvicorn does not serve). The gateway is the ACP *agent*. Endpoint: wss://<api>/v1/acp
  gateway <-> runner    ACP over WebSocket that the runner dials out to ingest :8081. The gateway is the ACP *client*.
  runner  <-> agent     ACP over stdio. The runner is the ACP *client* of one long-lived agent child.

The runner and the gateway are both ACP proxies in the sense of the proxy-chains RFD. Everything that is not in
the ACP v1 stable schema is either `_meta.aidlc` on a standard message or an `_aidlc/*` method. Clients that know
nothing of AIDLC (Zed through `aidlc-acp`) never need either.

Vendor dialects stop at the runner: it presents one "AIDLC-profile" agent upward, whatever the vendor speaks.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentKind, AuthMode, TurnBrief

ACP_PROTOCOL_VERSION = 1
ACP_SCHEMA = "schema-v1.26.0"  # tests validate every frame we emit against this file, vendored under schema/
META = "aidlc"  # every AIDLC field rides in `_meta.aidlc` on a standard ACP message

JsonRpcId = int | str
Json = dict[str, Any]
ContentBlock = Json  # ACP ContentBlock, kept verbatim (text, image, resource_link, resource); validated by the schema


# --------------------------------------------------------------------------- extension methods


class Ext(StrEnum):
    """Every non-standard method. All are `_`-prefixed, as ACP reserves for extensions."""

    # runner -> gateway (on the runner link only)
    HELLO = "_aidlc/hello"  # request, first after initialize: what the runner holds; answered with Welcome
    EVENT = "_aidlc/event"  # notification: a lifecycle event (turn.started, verify.finished, ...)
    STATUS = "_aidlc/status"  # notification: ready / signed_in / current changed (replaces the poll's query params)
    # gateway -> runner
    ACK = "_aidlc/ack"  # notification: every seq <= through is committed; the runner may drop it
    # gateway -> client (only to clients that advertised `_meta.aidlc.events`)
    ACCEPTED = "_aidlc/accepted"  # notification: your session/prompt <id> became turn <n> (queued or running)
    ROLE = "_aidlc/role"  # notification: who drives now, and your own role
    # client -> gateway
    TAKE_CONTROL = "_aidlc/take_control"  # request: become the driver (takeover only where authorize allows)
    # both hops, the de facto steering extension (Claude and Codex adapters already speak it; Kiro is normalized)
    STEER = "_session/steering"


class RpcError(IntEnum):
    """JSON-RPC error codes the gateway returns. -32000..-32099 is the implementation-defined server range."""

    NOT_DRIVER = -32001  # a watcher sent a driving method
    NOT_ALLOWED = -32002  # domain.authorize said no (not_owner and friends); data.code carries the Denied code
    UNSUPPORTED = -32003  # this agent lacks the capability (steer, mode, model); data.capability names it
    CLOSING = -32004  # the session no longer accepts prompts (accepts_follow_up said why)
    UNKNOWN_SESSION = -32005


# --------------------------------------------------------------------------- cursors


@dataclass(frozen=True, order=True)
class Cursor:
    """A position in a task's log. Total order across attempts because one attempt is live at a time and
    attempt_no grows. It is known before the row is committed, so live frames carry it too."""

    attempt_no: int
    seq: int

    def __str__(self) -> str:
        return f"{self.attempt_no}:{self.seq}"

    @classmethod
    def parse(cls, text: str) -> Cursor:
        a, _, s = text.partition(":")
        return cls(int(a), int(s))


# --------------------------------------------------------------------------- client hop: `_meta.aidlc` shapes


Role = Literal["driver", "watcher"]


class InitializeMeta(BaseModel):
    """`initialize.params._meta.aidlc`. The ticket is the first frame's credential, as for terminals."""

    model_config = ConfigDict(frozen=True)
    ticket: str  # single-use, 60 s, names (tenant, actor); minted by POST /v1/acp/tickets
    role: Role = "watcher"
    takeover: bool = False
    events: bool = False  # also send `_aidlc/event` lifecycle notifications (the web app sets it; Zed does not)


class LoadMeta(BaseModel):
    """`session/load.params._meta.aidlc`. Replay only after this cursor: ACP v2's replayFrom, early, as _meta."""

    after: str | None = None  # Cursor text; None = full (compacted) history, which is what a stock client expects


class NewSessionMeta(BaseModel):
    """`session/new.params._meta.aidlc`: the shim's way to start a task. Same body and key as POST /v1/runs."""

    idempotency_key: str
    task: Json  # one CreateRunRequest task; `interactive` is forced true


class PromptMeta(BaseModel):
    """`session/prompt.params._meta.aidlc`."""

    idempotency_key: str  # client-generated message id; a resend after reconnect returns the same turn
    dispatch: Literal["queue", "interrupt"] = "queue"  # interrupt = cancel the running turn, then run this one


class AnswerMeta(BaseModel):
    """`_meta.aidlc` on a RequestPermissionResponse or an elicitation response. ACP v1 has no reason field."""

    reason: str | None = Field(None, max_length=2000)


class UpdateMeta(BaseModel):
    """What the gateway adds to every session/update it sends a client, live or replayed."""

    cursor: str
    turn_no: int | None = None
    actor: str | None = None  # on user_message_chunk: who sent the prompt or steer


class RequestMeta(BaseModel):
    """On a session/request_permission or elicitation/create the gateway sends a driver, and on the
    tool_call_update a watcher gets instead. Clients dedupe re-issued requests by `request_id`."""

    request_id: str  # stable across reconnects, driver changes and gateway restarts (agent_request.request_key)
    turn_no: int
    expires_at: str | None = None


# --------------------------------------------------------------------------- runner hop


class Hello(BaseModel):
    """`_aidlc/hello` params. Sent on every (re)connect. It replaces the poll's `current`, and says what the runner
    still holds open, so the gateway can re-deliver anything committed but never delivered."""

    acked_through: int  # highest seq the runner saw acknowledged; it resends everything after it
    current: int | None  # the turn it runs right now
    ready: bool
    signed_in: bool | None = None  # subscription only, as today
    open_requests: tuple[str, ...] = ()  # request keys the agent is still blocked on
    steers_applied: tuple[int, ...] = ()  # steer_nos the agent accepted during this attempt
    settings_rev: int = 0  # the newest session_setting revision applied to the agent
    caps: LiveCaps | None = None  # set once the agent child initialized


class Welcome(BaseModel):
    """`_aidlc/hello` result."""

    acked_through: int  # what ingest has committed for this attempt; the runner drops up to it


class Status(BaseModel):
    """`_aidlc/status` params: any change to the Hello fields, without reconnecting."""

    current: int | None
    ready: bool
    signed_in: bool | None = None


class Ack(BaseModel):
    through: int


class LifecycleEvent(BaseModel):
    """`_aidlc/event` params. Shares the seq space with the runner's session/update notifications."""

    seq: int = Field(ge=0)
    ts: str
    type: LifecycleType
    turn_no: int | None = None
    data: Json = Field(default_factory=dict)


LifecycleType = Literal[
    "runner.started", "repo.cloned", "turn.started", "verify.finished", "turn.finished", "runner.finished",
    "runner.error", "agent.restarted",  # agent.restarted: the child died or ignored cancel and was respawned
]

# The runner adds `_meta.aidlc = {"seq": n, "turn_no": t}` to every session/update it forwards. Ingest stores
# those as event rows with type "acp:<sessionUpdate>", so the existing SSE stream carries them as well.
ACP_EVENT_PREFIX = "acp:"


class PromptParams(BaseModel):
    """What the gateway sends the runner as session/prompt for a RunTurn. JSON-RPC id is f"turn:{n}:{tries}"."""

    turn_no: int
    timeout_s: int
    history: tuple[TurnBrief, ...] = ()  # non-empty only on an attempt's first turn after a retry, as today
    actor: str


# --------------------------------------------------------------------------- live capabilities


class CanonicalMode(StrEnum):
    """The one `mode` config option every AIDLC-profile agent shows (category "mode"). The runner maps it to the
    vendor's own options; the gateway filters it by policy. A vendor that cannot do one simply omits it."""

    PLAN = "plan"  # read-only planning; Claude `plan`, Codex collaboration_mode=plan, Kiro planner
    ASK = "ask"  # ask before edits and commands
    AUTO = "auto"  # edit and run without asking inside the sandbox


class LiveCaps(BaseModel):
    """What the runner learned from the agent's initialize and session/new, after normalization. The gateway
    advertises these to clients and refuses methods outside them. Features branch on these, never on kind."""

    model_config = ConfigDict(frozen=True)
    permissions: bool  # the agent really waits for session/request_permission (False for `copilot --acp`, #4537)
    steer: bool
    cancel: bool = True
    modes: tuple[CanonicalMode, ...] = ()
    models: tuple[str, ...] = ()  # model config option values; empty = not switchable
    elicitation: bool = False  # questions to the user (Claude AskUserQuestion, Codex requestUserInput)
    native_load: bool = False  # the agent can session/load its own session after a respawn within an attempt
    usage: bool = False
    prompt_capabilities: Json = Field(default_factory=dict)  # ACP PromptCapabilities, passed to clients verbatim


# --------------------------------------------------------------------------- the live agent registry


class Backend(StrEnum):
    VENDOR_ACP = "vendor_acp"  # the vendor's own ACP agent over stdio
    OUR_ACP = "our_acp"  # an ACP agent we ship (Node over a vendor SDK, or the Python stub)
    IN_PROCESS = "in_process"  # a translator inside the runner over the vendor CLI's own stdio protocol


@dataclass(frozen=True)
class Dialect:
    """How one vendor's ACP differs from the AIDLC profile. Data, so most vendors need no code at all."""

    steer_method: str | None = Ext.STEER  # None = no steering; "_session/steer" for Kiro
    mode_option: str | None = "mode"  # the vendor's configId for its mode selector
    mode_values: Mapping[CanonicalMode, str] = MappingProxyType({})  # canonical -> vendor value
    plan_option: tuple[str, str] | None = None  # (configId, value) when plan is a separate option (Codex)
    model_option: str | None = "model"
    hidden_auth_methods: tuple[str, ...] = ()  # never offered upward (the Claude subscription login)


@dataclass(frozen=True)
class LiveProfile:
    """Per agent: how the runner starts its live child, and what it costs the image."""

    backend: Backend
    command: Mapping[AuthMode, tuple[str, ...]]  # argv per auth mode; a missing mode has no live path
    dialect: Dialect
    node_package: str | None  # the npm package pinned in the image; None = nothing new in the image
    adapter: str  # dotted path in aidlc.runner.live_adapters
    experimental: bool = False


_D = Dialect
_CLAUDE_MODES = MappingProxyType({CanonicalMode.PLAN: "plan", CanonicalMode.ASK: "default", CanonicalMode.AUTO: "acceptEdits"})

LIVE: Mapping[AgentKind, LiveProfile] = MappingProxyType({
    AgentKind.STUB: LiveProfile(
        Backend.OUR_ACP, {AuthMode.GATEWAY: ("python", "-m", "aidlc.runner.stub_acp"),
                          AuthMode.SUBSCRIPTION: ("python", "-m", "aidlc.runner.stub_acp", "--subscription")},
        _D(mode_values=MappingProxyType({m: m.value for m in CanonicalMode})), None, "aidlc.runner.live_adapters:StubAcp"),
    # Gateway mode: the mature vendor adapter, which is the Agent SDK underneath. Subscription mode must not build a
    # product on the Agent SDK with a claude.ai login (Anthropic's SDK terms), so it drives the Claude Code CLI's own
    # stream-json control protocol in process instead. Both live in one module.
    AgentKind.CLAUDE_CODE: LiveProfile(
        Backend.VENDOR_ACP, {AuthMode.GATEWAY: ("claude-agent-acp",)},
        _D(mode_values=_CLAUDE_MODES, hidden_auth_methods=("claude-ai-login",)),
        "@agentclientprotocol/claude-agent-acp@0.95", "aidlc.runner.live_adapters:ClaudeAcp"),
    AgentKind.CODEX: LiveProfile(
        Backend.VENDOR_ACP, {AuthMode.GATEWAY: ("codex-acp",), AuthMode.SUBSCRIPTION: ("codex-acp",)},
        _D(mode_values=MappingProxyType({CanonicalMode.ASK: "workspace-write", CanonicalMode.AUTO: "agent"}),
           plan_option=("collaboration_mode", "plan")),
        "@agentclientprotocol/codex-acp@2.2", "aidlc.runner.live_adapters:CodexAcp"),
    # Not `copilot --acp`: it auto-approves again (#4537), has no steering (#5198), no model option (#4880).
    AgentKind.COPILOT: LiveProfile(
        Backend.OUR_ACP, {AuthMode.GATEWAY: ("aidlc-copilot-acp",), AuthMode.SUBSCRIPTION: ("aidlc-copilot-acp",)},
        _D(mode_option=None, mode_values=MappingProxyType({CanonicalMode.ASK: "ask", CanonicalMode.AUTO: "auto"})),
        "@github/copilot-sdk@1.0", "aidlc.runner.live_adapters:CopilotSdkAcp"),
    AgentKind.KIRO: LiveProfile(
        Backend.VENDOR_ACP, {AuthMode.GATEWAY: ("kiro-cli", "acp"), AuthMode.SUBSCRIPTION: ("kiro-cli", "acp")},
        _D(steer_method="_session/steer", mode_values=MappingProxyType({CanonicalMode.ASK: "default"})),
        None, "aidlc.runner.live_adapters:KiroAcp", experimental=True),
})

# Claude on a subscription: the in-process translator over `claude -p --input-format stream-json
# --output-format stream-json --include-partial-messages --permission-prompt-tool stdio`. Same module as ClaudeAcp.
CLAUDE_SUBSCRIPTION = LiveProfile(
    Backend.IN_PROCESS, {AuthMode.SUBSCRIPTION: ("claude",)}, _D(mode_values=_CLAUDE_MODES), None,
    "aidlc.runner.live_adapters:ClaudeStreamJson")


def live_profile(kind: AgentKind, auth: AuthMode) -> LiveProfile:
    """The one lookup the runner makes. Tests pin that every (kind, auth) the API accepts has a command."""
    if kind is AgentKind.CLAUDE_CODE and auth is AuthMode.SUBSCRIPTION:
        return CLAUDE_SUBSCRIPTION
    return LIVE[kind]


# --------------------------------------------------------------------------- domain-facing wire types

RequestKind = Literal["permission", "elicitation"]
Via = Literal["driver", "rule", "policy", "timeout", "cancelled"]


class Decision(BaseModel):
    """A resolved agent request, normalized. `outcome` is the ACP response body sent to the runner verbatim."""

    model_config = ConfigDict(frozen=True)
    outcome: Json  # {"outcome": {"outcome": "selected", "optionId": ...}} or {"outcome": {"outcome": "cancelled"}}
    option_kind: Literal["allow_once", "allow_always", "reject_once", "reject_always"] | None = None
    reason: str | None = None
    via: Via
    actor: str | None = None  # the person, for via=driver


Frame = Annotated[Json, Field(description="one JSON-RPC message, already validated against ACP_SCHEMA")]


class LiveInput(BaseModel):
    """RunnerInput gains `live: LiveInput`, fixed for the attempt: what a new attempt must re-apply after a lost
    sandbox, because the agent's own session died with it."""

    mode: CanonicalMode | None = None  # newest setting revision at attempt start; later ones come as set:<rev>
    model: str | None = None
    settings_rev: int = 0
    # Allow-always rules are not here: the gateway answers matching requests itself (via=rule), one place.
    interactive: bool = True  # batch asks for the vendor's bypass mode at session/new


Hello.model_rebuild()
LifecycleEvent.model_rebuild()
