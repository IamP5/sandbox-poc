"""The in-pod agent driver. Replaces src/aidlc/runner/{adapters,driver}.py.

ACP v1 over stdio is the one runner-to-agent protocol, for all five agents:

  claude_code  claude-agent-acp 0.95.x (Node, the Claude Agent SDK underneath), CLAUDE_AGENT_ACP_PROTOCOL=v1
  codex        codex-acp 2.2.x (Node, spawns `codex app-server` and translates it)
  copilot      aidlc-copilot-acp: our Node shim over @github/copilot-sdk, which speaks ACP (copilot_acp_shim.ts).
               Not `copilot --acp`: it auto-approves tool calls again (#4537), so an approve button would be a lie
  kiro         kiro-cli acp (native, V3)
  stub         python -m aidlc.runner.stub_acp (deterministic, keyless; covers every capability)

One process per attempt, started at the first RunTurn after the sign-in gate, alive until Close. A turn is one
session/prompt; its stop reason is the turn boundary, not a process exit. The runner is the ACP client: it
advertises fs:false and terminal:false (agents use the pod's disk and shell anyway) and elicitation.form.

VENDORS below is the one place that knows a vendor's quirks. AcpDriver is generic.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal, Protocol

from ..contracts_live import LIVE_CAPS, AgentKind, LiveCaps, Mode, SessionConfig
from ..wire import Approval, Item, Question

TurnStatus = Literal["succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra", "blocked"]


# --------------------------------------------------------------------------- what a turn returns


@dataclass(frozen=True)
class TurnOutcome:
    """Unchanged from adapters.TurnOutcome, so daemon.run_turn and the TurnReport stay as they are."""

    status: TurnStatus
    reason: str = ""
    summary: str = ""
    session_ref: str | None = None
    num_turns: int | None = None
    cost_usd: float | None = None
    blocker: object | None = None


STOP_REASON: Mapping[str, TurnStatus] = MappingProxyType({
    "end_turn": "succeeded",
    "max_tokens": "capped",
    "max_turn_requests": "capped",
    "refusal": "agent_failed",
    "cancelled": "interrupted",
})


# --------------------------------------------------------------------------- the seam daemon.Session calls


class LiveSink(Protocol):
    """Where the driver puts what it hears. Implemented by daemon.Session over the SessionServer, the
    PermissionBroker and the EventSink (coarse events)."""

    def item(self, item: Item, done: bool) -> None: ...  # live upsert; done items also become coarse events
    async def ask(self, item: Approval | Question) -> tuple[dict, str]: ...  # (ACP response body, by)


class AgentSession(Protocol):
    """One live agent for the attempt. Small on purpose: everything else is vendor data."""

    caps: LiveCaps
    session_ref: str | None  # ACP sessionId; reported as TurnReport.agent_session_ref

    async def start(self, config: SessionConfig) -> None: ...
    async def prompt(self, turn_no: int, text: str, sink: LiveSink) -> TurnOutcome: ...
    async def steer(self, text: str) -> None: ...  # only if caps.steer
    async def cancel(self) -> None: ...  # session/cancel; prompt() then returns "interrupted"
    async def configure(self, config: SessionConfig) -> None: ...
    async def close(self) -> None: ...


# --------------------------------------------------------------------------- vendor data


ModeBinding = tuple[Literal["set_mode", "config", "runner"], str, str]  # (how, id, value)


@dataclass(frozen=True)
class VendorProfile:
    """Everything that differs per vendor, as data plus three small functions. The gateway-versus-subscription env
    rules move here verbatim from adapters.py (ANTHROPIC_BASE_URL/AUTH_TOKEN, the Codex gw provider,
    COPILOT_PROVIDER_*, the Kiro key fetch, CLAUDE_CONFIG_DIR, proxy env). SIGNALS still classifies a plan's
    refusals into blockers, now from the JSON-RPC error text instead of stderr."""

    kind: AgentKind
    argv: Callable[[object], list[str]]  # (TurnContext-like ctx) -> command
    env: Callable[[object], dict[str, str]]  # minimal base + vendor vars + seat env; never the runner's env
    steer_method: str | None  # ACP extension; None when caps.steer is False
    modes: Mapping[Mode, ModeBinding]
    model_config_id: str | None  # SessionConfigOption id for the model
    new_session_meta: Callable[[object], dict]  # _meta for session/new (caps, budget, settings)
    deny_with_reason: Literal["option_only", "steer_after"]  # ACP v1 permission outcomes carry no reason


VENDORS: Mapping[AgentKind, VendorProfile] = MappingProxyType({
    # Claude: maxTurns, maxBudgetUsd and settingSources=[] (the --bare equivalent) go through
    # _meta.claudeCode.options on session/new. The adapter's claude.ai login method is hidden; on a subscription
    # the owner's in-session sign-in at the terminal writes ~/.claude/.credentials.json, which the SDK reads.
    AgentKind.CLAUDE_CODE: VendorProfile(
        AgentKind.CLAUDE_CODE, argv=lambda ctx: ["claude-agent-acp"], env=lambda ctx: {},
        steer_method="_session/steering",
        modes=MappingProxyType({Mode.AUTO: ("set_mode", "mode", "bypassPermissions"),
                                Mode.ASK: ("set_mode", "mode", "default"), Mode.PLAN: ("set_mode", "mode", "plan")}),
        model_config_id="model", new_session_meta=lambda ctx: {}, deny_with_reason="steer_after"),
    # Codex: plan is config `collaboration_mode` (whose category breaks the `_` rule; harmless to us).
    # AUTO = agent-full-access. ASK = approvals on, Codex's own sandbox off (gVisor), unverified.
    AgentKind.CODEX: VendorProfile(
        AgentKind.CODEX, argv=lambda ctx: ["codex-acp"], env=lambda ctx: {}, steer_method="_session/steering",
        modes=MappingProxyType({Mode.AUTO: ("set_mode", "mode", "agent-full-access"),
                                Mode.ASK: ("set_mode", "mode", "agent"),
                                Mode.PLAN: ("config", "collaboration_mode", "plan")}),
        model_config_id="model", new_session_meta=lambda ctx: {}, deny_with_reason="steer_after"),
    # Copilot: our shim implements steer as send({mode: "immediate"}) and maps onPermissionRequest to
    # session/request_permission. Modes are the runner's own policy.
    AgentKind.COPILOT: VendorProfile(
        AgentKind.COPILOT, argv=lambda ctx: ["aidlc-copilot-acp"], env=lambda ctx: {},
        steer_method="_session/steering",
        modes=MappingProxyType({Mode.AUTO: ("runner", "", "allow"), Mode.ASK: ("runner", "", "forward")}),
        model_config_id="model", new_session_meta=lambda ctx: {}, deny_with_reason="option_only"),
    # Kiro: its own steer dialect. ASK is its default consent flow; AUTO is the runner answering.
    AgentKind.KIRO: VendorProfile(
        AgentKind.KIRO, argv=lambda ctx: ["kiro-cli", "acp"], env=lambda ctx: {}, steer_method="_session/steer",
        modes=MappingProxyType({Mode.AUTO: ("runner", "", "allow"), Mode.ASK: ("set_mode", "mode", "default")}),
        model_config_id="model", new_session_meta=lambda ctx: {}, deny_with_reason="option_only"),
    AgentKind.STUB: VendorProfile(
        AgentKind.STUB, argv=lambda ctx: ["python", "-m", "aidlc.runner.stub_acp"], env=lambda ctx: {},
        steer_method="_session/steering",
        modes=MappingProxyType({Mode.AUTO: ("set_mode", "mode", "auto"), Mode.ASK: ("set_mode", "mode", "ask"),
                                Mode.PLAN: ("set_mode", "mode", "plan")}),
        model_config_id="model", new_session_meta=lambda ctx: {}, deny_with_reason="steer_after"),
})


# --------------------------------------------------------------------------- ACP client (ours, ~250 lines)


class AcpClient:
    """Newline-delimited JSON-RPC 2.0 over the child's stdin/stdout. Ours, not a library: we use a dozen methods,
    and the pinned adapters disagree on extensions anyway. Requests from the agent (session/request_permission,
    elicitation/create) are dispatched to handlers; fs/* and terminal/* answer -32601."""

    def __init__(self, proc: asyncio.subprocess.Process, on_request: Callable, on_notify: Callable) -> None:
        raise NotImplementedError

    async def call(self, method: str, params: dict, timeout: float | None = None) -> dict:
        raise NotImplementedError

    def notify(self, method: str, params: dict) -> None:
        raise NotImplementedError


class AcpDriver:
    """AgentSession over ACP for every vendor.

    start: spawn argv in its own process group with PR_SET_PDEATHSIG, so the agent dies with the runner;
           initialize(protocolVersion 1, clientCapabilities {fs: false, terminal: false, elicitation: {form}});
           session/new(cwd=workspace, _meta); then configure(config).
    prompt: session/prompt([text]); while it runs, session/update notifications become items:
            agent_message_chunk / agent_thought_chunk -> AgentMessage / Thought text (accumulated; the server's
            stable_prefix decides what leaves), tool_call / tool_call_update -> ToolCall with diffs, plan -> PlanItem,
            current_mode_update -> session.config event by "agent", usage_update -> agent.usage.
            session/request_permission -> sink.ask(Approval) -> {outcome: selected, optionId} mapped back to the
            vendor's own option ids (they must survive normalization). The response's stopReason maps through
            STOP_REASON; a JSON-RPC error goes through the vendor's classifier (infra, agent_failed, blocked).
    cancel: session/cancel. Hard floor: no stop within 10 s -> SIGINT the group, then SIGKILL; the turn reports
            interrupted, and the next prompt restarts the process and session/load(session_ref) where caps.reload.
    steer:  the vendor's steer_method with the text. Unsupported -> the client queues a turn instead.
    deny with a reason: ACP v1 has no field for it. "steer_after" sends the reason as a steer right after the
            reject_once outcome; "option_only" records it in the live log and the coarse event only.
    """

    def __init__(self, vendor: VendorProfile, ctx: object) -> None:
        self.vendor = vendor
        self.ctx = ctx
        self.caps: LiveCaps = LIVE_CAPS[vendor.kind]
        self.session_ref: str | None = None

    async def start(self, config: SessionConfig) -> None:
        raise NotImplementedError

    async def prompt(self, turn_no: int, text: str, sink: LiveSink) -> TurnOutcome:
        raise NotImplementedError

    async def steer(self, text: str) -> None:
        raise NotImplementedError

    async def cancel(self) -> None:
        raise NotImplementedError

    async def configure(self, config: SessionConfig) -> None:
        """Mode via the binding: set_mode, a config option, or "runner" (nothing to tell the agent; the
        PermissionBroker reads the mode). Model via session/set_config_option(model_config_id)."""
        raise NotImplementedError

    async def close(self) -> None:
        raise NotImplementedError


def open_agent(kind: AgentKind, ctx: object) -> AgentSession:
    return AcpDriver(VENDORS[kind], ctx)
