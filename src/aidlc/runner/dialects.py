"""The live agents, one `Dialect` per AgentKind: everything that differs per vendor at the ACP hop.

The runner is the ACP v1 client. A vendor differs from another only by the data here: how to start its ACP agent,
its env, how our four modes map to its own, which config option holds the model, its steering method, and how
its errors classify. Only the stub entry is verified end to end. The others are sourced from
docs/design/arena-live/grounding/acp.md and marked `verified=False` until a contract test against the pinned
build pins them.
"""
from __future__ import annotations

import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from aidlc.contracts import LIVE_CAPS, AgentKind, Blocker, LiveCaps, Mode, RunnerInput, SubscriptionProfile, TurnStatus

from .adapters import CLAUDE_UNREACHABLE, gateway_status_is_infra, proxy_env, stub_slug
from .signals import SIGNALS


@dataclass(frozen=True)
class SessionContext:
    """Per attempt: what starting the live agent needs. Never the runner's own env, which holds the grant."""

    inp: RunnerInput
    workspace: Path
    home: Path
    grant: str
    gateway_url: str
    egress_proxy_url: str | None = None
    path: str = "/usr/local/bin:/usr/bin:/bin"
    lang: str = "C.UTF-8"
    gateway_wait_s: float = 120
    seat_env: Mapping[str, str] = field(default_factory=dict)  # the owner's ENV artifacts; empty in gateway mode

    @property
    def kind(self) -> AgentKind:
        return self.inp.agent.kind

    @property
    def subscription(self) -> SubscriptionProfile | None:
        return self.inp.agent.subscription

    @property
    def gateway(self) -> str:
        return self.gateway_url.rstrip("/")


Classify = Callable[[str, int | None, str, SessionContext], tuple[TurnStatus, str, Blocker | None]]
"""(the agent's error text, its HTTP status if it says one, the stderr tail, ctx) -> (status, reason, blocker)."""


def classify_claude_shaped(text: str, status: int | None, stderr_tail: str, ctx: SessionContext
                           ) -> tuple[TurnStatus, str, Blocker | None]:
    """A failed session/prompt, read the way the Claude CLI adapter reads a failed result."""
    if ctx.subscription is not None:
        blocker = SIGNALS[ctx.kind].classify(status, f"{text} {stderr_tail}".strip(), datetime.now(UTC))
        if blocker is not None:
            return "blocked", blocker.kind, blocker
    elif gateway_status_is_infra(status):
        return "infra", f"LLM API error {status}", None
    if status is None and CLAUDE_UNREACHABLE.search(text):
        return "infra", f"gateway unreachable: {text[:300]}", None
    return "agent_failed", (text or stderr_tail.strip()[-500:] or "the agent reported an error")[:500], None


def first_word(title: str) -> str | None:
    """The title prefix an "allow always" remembers: the tool's verb, e.g. "Write" of "Write src/a.py"."""
    word = title.split(maxsplit=1)[0] if title.strip() else ""
    return word or None


@dataclass(frozen=True)
class Dialect:
    kind: AgentKind
    argv: Callable[[SessionContext], list[str]]
    env: Callable[[SessionContext], dict[str, str]]  # its own vars; the driver adds PATH, HOME, LANG and seat_env
    native_mode: Mapping[Mode, str]  # our mode -> its mode id (or mode config value); absent = unsupported
    mode_via: Literal["set_mode", "config_option"] = "set_mode"
    mode_config_id: str | None = None  # when mode_via is config_option
    model_config_id: str | None = "model"  # ACP config option id for the model; None = no model switch
    steer_method: str | None = "_session/steering"
    hide_auth_methods: tuple[str, ...] = ()  # never offered to anyone: the runner does not run an auth flow
    rule_prefix: Callable[[str], str | None] = first_word
    classify: Classify = classify_claude_shaped
    verified: bool = False  # mappings checked against a real run of the pinned build

    @property
    def caps(self) -> LiveCaps:
        return LIVE_CAPS[self.kind]


def _stub_argv(ctx: SessionContext) -> list[str]:
    argv = [sys.executable, "-m", "aidlc.runner.stub_acp", "--slug", stub_slug(ctx.inp.task_id),
            "--sleep", str(ctx.inp.agent.stub_sleep_s), "--gateway-wait", str(ctx.gateway_wait_s),
            "--state-dir", str(ctx.home / ".stub-acp")]
    if (sub := ctx.subscription) is None:
        return argv
    return [*argv, "--subscription", sub.storage.value, "--credential", str(ctx.home / sub.artifacts[0].name)]


def _anthropic_gateway_env(ctx: SessionContext) -> dict[str, str]:
    if ctx.subscription is not None:
        return {}
    return {"ANTHROPIC_BASE_URL": ctx.gateway, "ANTHROPIC_AUTH_TOKEN": ctx.grant}


def _claude_env(ctx: SessionContext) -> dict[str, str]:
    # Gateway mode only: LIVE_CAPS keeps subscription Claude on the CLI path.
    return {**_anthropic_gateway_env(ctx), "IS_SANDBOX": "1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "CLAUDE_AGENT_ACP_PROTOCOL": "v1"}


def _codex_env(ctx: SessionContext) -> dict[str, str]:
    home = {"CODEX_HOME": str(ctx.home / ".codex")}
    if ctx.subscription is not None:
        return {**home, **proxy_env(ctx.egress_proxy_url)}
    # How codex-acp takes our gateway as its provider is unverified (U5): the CLI's -c flags have no ACP form yet.
    return {**home, "GW_TOKEN": ctx.grant}


def _copilot_env(ctx: SessionContext) -> dict[str, str]:
    home = {"COPILOT_AUTO_UPDATE": "false", "COPILOT_HOME": str(ctx.home / ".copilot")}
    if ctx.subscription is not None:
        return {**home, **proxy_env(ctx.egress_proxy_url)}
    return {**home, "COPILOT_OFFLINE": "true", "COPILOT_PROVIDER_BASE_URL": ctx.gateway.removesuffix("/v1"),
            "COPILOT_PROVIDER_TYPE": "anthropic", "COPILOT_PROVIDER_BEARER_TOKEN": ctx.grant,
            "COPILOT_MODEL": ctx.inp.agent.resolved_model}


def _kiro_env(ctx: SessionContext) -> dict[str, str]:
    # The company key fetch (KiroCli.prepare) has no live form yet (U5); a plan's key comes in seat_env.
    return {"KIRO_HOME": str(ctx.home / ".kiro"), **proxy_env(ctx.egress_proxy_url)}


_D = Dialect
DIALECTS: Mapping[AgentKind, Dialect] = MappingProxyType({
    d.kind: d
    for d in (
        _D(AgentKind.STUB, _stub_argv, _anthropic_gateway_env,
           native_mode={"auto": "auto", "ask": "ask", "edits": "edits", "plan": "plan"}, verified=True),
        # claude-agent-acp 0.95.x: modes are the SDK's PermissionMode ids. Steering is v1-only, hence the pin.
        _D(AgentKind.CLAUDE_CODE, lambda ctx: ["claude-agent-acp"], _claude_env,
           native_mode={"auto": "bypassPermissions", "ask": "default", "edits": "acceptEdits", "plan": "plan"},
           hide_auth_methods=("claude-ai-login",)),
        # codex-acp 2.2.x: approval modes as a config option; its plan is really collaboration_mode=plan.
        _D(AgentKind.CODEX, lambda ctx: ["codex-acp"], _codex_env,
           native_mode={"auto": "agent-full-access", "ask": "read-only", "edits": "workspace-write", "plan": "plan"},
           mode_via="config_option", mode_config_id="mode"),
        # Our shim over @github/copilot-sdk, not `copilot --acp` (#4537). It forwards every permission request, so
        # the runner's broker applies ask versus edits.
        _D(AgentKind.COPILOT, lambda ctx: ["node", "/opt/aidlc/copilot-acp/index.js"], _copilot_env,
           native_mode={"auto": "auto", "ask": "ask", "edits": "ask"}),
        # kiro-cli acp (V3): mode ids are guesses until a real run captures session/new's modes.
        _D(AgentKind.KIRO, lambda ctx: ["kiro-cli", "acp"], _kiro_env,
           native_mode={"auto": "trust-all", "ask": "default"}, steer_method="_session/steer"),
    )
})
