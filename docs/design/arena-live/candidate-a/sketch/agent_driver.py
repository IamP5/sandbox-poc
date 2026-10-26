"""The in-pod agent driver: one long-lived agent process per attempt, spoken to in ACP v1 over stdio.
Lands in src/aidlc/runner/agent.py (driver) and src/aidlc/runner/dialects.py (the vendor table). Replaces
driver.py and the per-turn CliAdapter classes; signals.py (blocker classification) stays.

ACP is the one protocol at this hop, for all five agents:
  stub         python -m aidlc.runner.stub_acp           ours, Python, no Node
  claude_code  claude-agent-acp 0.95.x (Node)             the Claude Agent SDK underneath; ACP pinned to v1
  codex        codex-acp 2.2.x (Node) -> codex app-server translation maintained by the ACP org
  copilot      aidlc-copilot-acp (Node, ours, ~400 lines) over @github/copilot-sdk. Not `copilot --acp`, which
               auto-approves tool calls since 1.0.81 (#4537) and has no steering (#5198) or model option (#4880)
  kiro         kiro-cli acp (V3)                          native; experimental

The runner is the ACP client and also the "proxy" of the proxy-chains RFD: it advertises fs and terminal as
false (every adapter runs tools against the pod's own disk anyway) and elicitation.form as true, answers
session/request_permission and elicitation/create through PermissionBroker, and normalizes session/update into
the canonical events of live_contracts. No ACP type leaves this module. `Dialect` is the one place that knows a
vendor's quirks: argv, env, mode ids, the model option, the steering method, and how its errors classify.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol

from aidlc.contracts import AgentKind, Blocker, RunnerInput, TurnStatus
from live_contracts import LIVE_CAPS, AgentCaps, AgentToolCall, Mode, RequestOption, SessionSettings

# --------------------------------------------------------------------------- what the driver hands the runner


@dataclass(frozen=True)
class TextChunk:
    kind: Literal["text", "thought"]
    text: str
    block_hint: str | None = None  # ACP messageId when the agent sends one; else the runner splits on kind change


@dataclass(frozen=True)
class ToolUpdate:
    call: AgentToolCall  # merged by the driver into the whole entity; the runner emits it on status change


@dataclass(frozen=True)
class ToolOutput:
    tool_call_id: str
    text: str


@dataclass(frozen=True)
class PlanUpdate:
    entries: tuple[dict, ...]


@dataclass(frozen=True)
class UsageUpdate:
    input_tokens: int | None
    output_tokens: int | None
    cost_usd: float | None


@dataclass(frozen=True)
class SettingsUpdate:
    mode: Mode | None  # the native mode mapped back; None = not one of ours
    model: str | None
    available_modes: tuple[Mode, ...]
    available_models: tuple[str, ...]


AgentUpdate = TextChunk | ToolUpdate | ToolOutput | PlanUpdate | UsageUpdate | SettingsUpdate


@dataclass(frozen=True)
class AgentRequest:
    """session/request_permission or elicitation/create, as the runner sees it."""

    kind: Literal["permission", "question"]
    title: str
    tool_kind: str | None  # ACP ToolKind of the call asking, for the mode policy
    tool_call_id: str | None
    options: tuple[RequestOption, ...]
    question_schema: dict | None


@dataclass(frozen=True)
class RequestAnswer:
    outcome: Literal["selected", "cancelled", "answered", "declined"]
    option_id: str | None = None
    values: dict | None = None
    reason: str = ""  # deny-with-reason; the dialect decides how it reaches the agent (caps.deny_reason)


@dataclass(frozen=True)
class PromptResult:
    stop: Literal["end_turn", "cancelled", "max_tokens", "max_turn_requests", "refusal", "error"]
    error: str = ""  # JSON-RPC error message, when stop is "error"
    error_code: int | None = None


OnUpdate = Callable[[AgentUpdate], None]
OnRequest = Callable[[AgentRequest], Awaitable[RequestAnswer]]


class AgentDriver(Protocol):
    """One agent session for one attempt. Calls are serialized by the runner except cancel and steer, which may
    arrive while prompt() is in flight. Implemented once, by AcpDriver."""

    caps: AgentCaps

    async def start(self, settings: SessionSettings) -> str:
        """Spawn, initialize (protocolVersion 1), authenticate if the dialect needs it, session/new with
        cwd=WORKSPACE and no MCP servers, apply settings. Returns the ACP sessionId (the TurnReport's
        agent_session_ref). Raises AgentInfra (missing binary, missing key, unreachable gateway)."""

    async def prompt(self, text: str) -> PromptResult:
        """session/prompt. Returns at the end of the turn; updates and requests arrive through the callbacks
        meanwhile. ACP v1's prompt spans the whole turn, which is exactly our turn boundary."""

    async def steer(self, text: str) -> bool:
        """The dialect's steering method into the running prompt. False = the agent refused (not running)."""

    async def cancel(self) -> None:
        """session/cancel. The in-flight prompt then returns stop="cancelled"; open requests are answered
        cancelled by the agent (ACP requires it), and the runner resolves them by "turn_end"."""

    async def configure(self, settings: SessionSettings) -> SettingsUpdate:
        """session/set_mode (or the dialect's mode config option) and session/set_config_option for the model."""

    async def restart(self) -> bool:
        """The agent process died between or during turns. Respawn, then session/load the same sessionId when
        caps.reload. False = the session is gone; the runner then starts fresh with history briefs."""

    async def close(self) -> None:
        """session/close if offered, then SIGTERM the process group, SIGKILL after 10 s."""


# --------------------------------------------------------------------------- the vendor table


@dataclass(frozen=True)
class SessionContext:
    """Per attempt. Built from today's TurnContext minus the per-turn fields."""

    inp: RunnerInput
    workspace: Path
    home: Path
    grant: str
    gateway_url: str
    egress_proxy_url: str | None
    path: str
    lang: str
    seat_env: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Dialect:
    """Everything that differs per vendor at the ACP hop. Data, plus three small functions."""

    kind: AgentKind
    argv: Callable[[SessionContext], list[str]]
    env: Callable[[SessionContext], dict[str, str]]  # own vars only; the driver adds PATH/HOME/LANG and seat_env
    native_mode: Mapping[Mode, str]  # our mode -> the agent's mode id (or mode config value); absent = unsupported
    mode_via: Literal["set_mode", "config_option"]
    mode_config_id: str | None  # when mode_via is config_option (codex: "collaboration_mode" and "mode")
    model_config_id: str | None  # ACP config option id for the model; None = no model switch
    steer_method: str | None  # "_session/steering" (claude, codex, copilot shim, stub) or "_session/steer" (kiro)
    hide_auth_methods: tuple[str, ...] = ()  # claude: "claude-ai-login"; we never offer a consumer login flow
    classify: Callable[[PromptResult, str], tuple[TurnStatus, str, Blocker | None]] | None = None
    # error -> (status, reason, blocker). Uses signals.SIGNALS on a subscription. None = generic mapping

    @property
    def caps(self) -> AgentCaps:
        return LIVE_CAPS[self.kind]


def _todo(_: SessionContext) -> list[str]:
    raise NotImplementedError


def _todo_env(_: SessionContext) -> dict[str, str]:
    raise NotImplementedError


DIALECTS: Mapping[AgentKind, Dialect] = MappingProxyType({
    AgentKind.STUB: Dialect(
        AgentKind.STUB, _todo, _todo_env,
        # argv: [python, -m, aidlc.runner.stub_acp, --slug, ..., --sleep, ...]; env as the Claude gateway env
        native_mode={"plan": "plan", "ask": "ask", "edits": "edits", "auto": "auto"},
        mode_via="set_mode", mode_config_id=None, model_config_id="model", steer_method="_session/steering"),
    AgentKind.CLAUDE_CODE: Dialect(
        AgentKind.CLAUDE_CODE, _todo, _todo_env,
        # argv: [claude-agent-acp]. env, gateway: ANTHROPIC_BASE_URL, ANTHROPIC_AUTH_TOKEN=<grant>, IS_SANDBOX=1,
        #   CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1, CLAUDE_AGENT_ACP_PROTOCOL=v1, the pinned claude binary
        #   passed through _meta.claudeCode.options.pathToClaudeCodeExecutable.
        # env, subscription: CLAUDE_CONFIG_DIR=$HOME/.claude, HTTPS_PROXY; no ANTHROPIC_*, as today.
        native_mode={"plan": "plan", "ask": "default", "edits": "acceptEdits", "auto": "bypassPermissions"},
        mode_via="set_mode", mode_config_id=None, model_config_id="model", steer_method="_session/steering",
        hide_auth_methods=("claude-ai-login",)),
    AgentKind.CODEX: Dialect(
        AgentKind.CODEX, _todo, _todo_env,
        # argv: [codex-acp]. env: CODEX_HOME, the gw provider as config (gateway) or the file store (subscription).
        # plan is the collaboration_mode option; the other three are its approval modes. Nearest match, not yet
        # verified against codex-acp 2.2.x: a contract test pins what each mode asks for before this ships.
        native_mode={"plan": "plan", "ask": "read-only", "edits": "workspace-write", "auto": "agent-full-access"},
        mode_via="config_option", mode_config_id="mode", model_config_id="model", steer_method="_session/steering"),
    AgentKind.COPILOT: Dialect(
        AgentKind.COPILOT, _todo, _todo_env,
        # argv: [node, /opt/aidlc/copilot-acp/index.js]. env: today's BYOK set (COPILOT_OFFLINE, PROVIDER_*),
        #   or COPILOT_GITHUB_TOKEN from the seat. The shim always forwards permission requests; the runner's
        #   PermissionBroker applies the mode, so the shim has no modes of its own beyond auto.
        native_mode={"ask": "ask", "edits": "ask", "auto": "auto"},
        mode_via="set_mode", mode_config_id=None, model_config_id="model", steer_method="_session/steering"),
    AgentKind.KIRO: Dialect(
        AgentKind.KIRO, _todo, _todo_env,
        # argv: [kiro-cli, acp]. env: KIRO_API_KEY (fetched as today), KIRO_HOME, HTTPS_PROXY.
        # Mode ids are read from session/new's modes; these two are guesses until a real run captures them.
        native_mode={"ask": "default", "auto": "trust-all"},
        mode_via="set_mode", mode_config_id=None, model_config_id="model", steer_method="_session/steer"),
})


class AcpDriver:
    """The only AgentDriver. JSON-RPC 2.0, newline-delimited, over the child's stdin/stdout; stderr is kept as a
    40-line tail for classification, as today. The child runs in its own process group with a minimal env, so
    AIDLC_GRANT stays in the runner (the gateway grant reaches the child only as the vendor's API key var)."""

    def __init__(self, dialect: Dialect, ctx: SessionContext, on_update: OnUpdate, on_request: OnRequest) -> None:
        self.dialect = dialect
        self.ctx = ctx
        self.caps = dialect.caps
        self._on_update = on_update
        self._on_request = on_request
        self._proc: asyncio.subprocess.Process | None = None
        self._session_id: str | None = None
        self._tools: dict[str, AgentToolCall] = {}  # tool_call + tool_call_update merged into whole entities

    async def start(self, settings: SessionSettings) -> str:
        raise NotImplementedError

    async def prompt(self, text: str) -> PromptResult:
        raise NotImplementedError

    async def steer(self, text: str) -> bool:
        raise NotImplementedError

    async def cancel(self) -> None:
        raise NotImplementedError

    async def configure(self, settings: SessionSettings) -> SettingsUpdate:
        raise NotImplementedError

    async def restart(self) -> bool:
        raise NotImplementedError

    async def close(self) -> None:
        raise NotImplementedError

    def _on_session_update(self, update: dict) -> list[AgentUpdate]:
        """ACP session/update -> canonical updates. The whole mapping, for every vendor:
          agent_message_chunk          -> TextChunk("text")       content.type "text" only; images dropped
          agent_thought_chunk          -> TextChunk("thought")
          user_message_chunk           -> nothing (we emit user.message ourselves, from what we sent)
          tool_call, tool_call_update  -> ToolUpdate(merged)      content "diff" -> DiffContent, "content" ->
                                                                  TextContent; "terminal" -> ignored (fs/terminal off)
          (raw output on in_progress)  -> ToolOutput              when the adapter streams it in content
          plan                         -> PlanUpdate
          usage_update                 -> UsageUpdate
          current_mode_update, config_option_update -> SettingsUpdate (native ids mapped back via native_mode)
          available_commands_update, session_info_update, notice, compaction_* -> runner.error-free log only
        Vendor `_meta` is ignored except where a Dialect names it."""
        raise NotImplementedError

    async def _on_permission(self, params: dict) -> dict:
        """session/request_permission -> AgentRequest -> on_request -> {"outcome": {"outcome": "selected",
        "optionId": ...}} or {"outcome": {"outcome": "cancelled"}}. A deny with a reason picks the reject_once
        option, then, where caps.deny_reason is "steer", steers "<title> was denied: <reason>" into the turn."""
        raise NotImplementedError

    async def _on_elicitation(self, params: dict) -> dict:
        """elicitation/create (form) -> AgentRequest(kind="question") -> accept with values, or decline."""
        raise NotImplementedError


def map_stop(result: PromptResult, stopped_by: Literal["interrupt", "deadline"] | None) -> TurnStatus:
    """end_turn -> succeeded (then verify); cancelled -> interrupted, or timed_out when our deadline cancelled
    it; max_turn_requests -> capped; refusal, max_tokens -> agent_failed; error -> Dialect.classify."""
    raise NotImplementedError
