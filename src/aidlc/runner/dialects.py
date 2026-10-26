"""The live agents, one `Dialect` per AgentKind: everything that differs per vendor at the ACP hop.

The runner is the ACP v1 client. A vendor differs from another only by the data here: how to start its ACP agent,
its env, how our four modes map to its own, which config option holds the model, its steering method, and how
its errors classify. `verified` marks an entry observed against its pinned build in the agent image; Kiro is not,
since a Kiro turn needs a real key.
"""
from __future__ import annotations

import json
import re
import shutil
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from aidlc.contracts import (
    LIVE_CAPS,
    AgentKind,
    AgentToolCall,
    Blocker,
    LiveCaps,
    Mode,
    RunnerInput,
    SubscriptionProfile,
    TurnStatus,
)

from .adapters import (
    CLAUDE_UNREACHABLE,
    CODEX_INFRA,
    COPILOT_UNREACHABLE,
    AgentInfra,
    fetch_kiro_key,
    gateway_status_is_infra,
    proxy_env,
    stub_slug,
)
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

Prepare = Callable[[SessionContext], Awaitable[dict[str, str]]]
"""Runs before each spawn: what the agent needs on disk, and env that has to be fetched (a vendor key)."""


def classify_by(unreachable: re.Pattern[str] | None) -> Classify:
    """A failed session/prompt, read the way that vendor's CLI adapter reads a failed turn: on a plan the vendor's
    refusal is a blocker; in gateway mode the gateway's 401, 403 and 5xx, or no gateway at all, are infra."""

    def classify(text: str, status: int | None, stderr_tail: str, ctx: SessionContext
                 ) -> tuple[TurnStatus, str, Blocker | None]:
        if ctx.subscription is not None:
            blocker = SIGNALS[ctx.kind].classify(status, f"{text} {stderr_tail}".strip(), datetime.now(UTC))
            if blocker is not None:
                return "blocked", blocker.kind, blocker
        elif gateway_status_is_infra(status):
            return "infra", f"LLM API error {status}", None
        if status is None and unreachable is not None and unreachable.search(f"{text} {stderr_tail}"):
            return "infra", f"gateway unreachable: {text[:300]}", None
        return "agent_failed", (text or stderr_tail.strip()[-500:] or "the agent reported an error")[:500], None

    return classify


classify_claude_shaped = classify_by(CLAUDE_UNREACHABLE)


# Anything that chains, pipes, redirects, substitutes or expands: behind it a harmless first command can run a second.
SHELL_META = re.compile(r"[;&|`$<>\n\r]")
PATH_KINDS = frozenset({"read", "edit", "delete", "move"})
RuleKey = Callable[[AgentToolCall], str | None]
"""What an "allow always" for this tool call remembers, and what an allow rule is matched against: the tool's own
command or path, as the agent will run it. None = nothing safe to key, so no rule is offered or matched."""


def command_key(call: AgentToolCall) -> str | None:
    """An execute request's command, when it is one plain command."""
    command = call.input.get("command")
    if call.kind != "execute" or not isinstance(command, str) or SHELL_META.search(command):
        return None
    return " ".join(command.split()) or None


def tool_key(call: AgentToolCall) -> str | None:
    """command_key, the one path a file tool touches, or the URL a fetch reads."""
    if call.kind == "execute":
        return command_key(call)
    if call.kind == "fetch":
        found = {call.input.get("url")}
    elif call.kind in PATH_KINDS:
        found = {*call.locations, call.input.get("file_path"), call.input.get("path")}
    else:
        return None
    keys = {v for v in found if isinstance(v, str) and v.strip()}
    return keys.pop() if len(keys) == 1 and len(next(iter(keys)).split()) == 1 else None


def no_key(call: AgentToolCall) -> str | None:
    return None


@dataclass(frozen=True)
class Dialect:
    kind: AgentKind
    argv: Callable[[SessionContext], list[str]]
    env: Callable[[SessionContext], dict[str, str]]  # its own vars; the driver adds PATH, HOME, LANG and seat_env
    native_mode: Mapping[Mode, str]  # our mode -> its mode id (or mode config value); absent = unsupported
    mode_via: Literal["set_mode", "config_option"] = "set_mode"
    mode_config_id: str | None = None  # when mode_via is config_option
    mode_extras: Mapping[Mode, Mapping[str, str]] = field(default_factory=dict)  # config options set with the mode
    model_config_id: str | None = "model"  # ACP config option id for the model; None = no model switch
    steer_method: str | None = "_session/steering"
    hide_auth_methods: tuple[str, ...] = ()  # never offered to anyone: the runner does not run an auth flow
    rule_key: RuleKey = tool_key
    classify: Classify = classify_claude_shaped
    prepare: Prepare | None = None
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


def _cli(name: str, ctx: SessionContext) -> str:
    """The image's pinned CLI, which an adapter runs instead of the copy its own package would bring."""
    return shutil.which(name, path=ctx.path) or name


def _anthropic_gateway_env(ctx: SessionContext) -> dict[str, str]:
    if ctx.subscription is not None:
        return {}
    return {"ANTHROPIC_BASE_URL": ctx.gateway, "ANTHROPIC_AUTH_TOKEN": ctx.grant}


def _claude_env(ctx: SessionContext) -> dict[str, str]:
    # Gateway mode only: LIVE_CAPS keeps subscription Claude on the CLI path.
    return {**_anthropic_gateway_env(ctx), "IS_SANDBOX": "1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "CLAUDE_AGENT_ACP_PROTOCOL": "v1", "CLAUDE_CODE_EXECUTABLE": _cli("claude", ctx),
            "ANTHROPIC_MODEL": ctx.inp.agent.resolved_model}


def _codex_env(ctx: SessionContext) -> dict[str, str]:
    home = {"CODEX_HOME": str(ctx.home / ".codex"), "CODEX_PATH": _cli("codex", ctx), "NO_BROWSER": "1"}
    if ctx.subscription is not None:
        return {**home, **proxy_env(ctx.egress_proxy_url)}
    return {**home, "GW_TOKEN": ctx.grant}


def _codex_config(ctx: SessionContext) -> str:
    """$CODEX_HOME/config.toml, the batch adapter's -c flags as a file: codex-acp passes no flags to the app-server,
    and the app-server decides whether a login is needed from its own config, not from the session's."""
    if ctx.subscription is not None:  # the built-in ChatGPT provider, signed in from $CODEX_HOME/auth.json
        return 'cli_auth_credentials_store = "file"\n'
    return (f"model = {json.dumps(ctx.inp.agent.resolved_model)}\n"
            'model_provider = "aidlc"\n\n'
            "[model_providers.aidlc]\n"
            'name = "aidlc llm-gateway"\n'
            f"base_url = {json.dumps(ctx.gateway + '/v1')}\n"
            'env_key = "GW_TOKEN"\n'
            'wire_api = "responses"\n')


async def _codex_prepare(ctx: SessionContext) -> dict[str, str]:
    home = ctx.home / ".codex"
    home.mkdir(parents=True, exist_ok=True)
    (home / "config.toml").write_text(_codex_config(ctx))
    return {}


def _copilot_env(ctx: SessionContext) -> dict[str, str]:
    home = {"COPILOT_AUTO_UPDATE": "false", "COPILOT_HOME": str(ctx.home / ".copilot"),
            "COPILOT_CLI_PATH": _cli("copilot", ctx)}
    if ctx.subscription is not None:
        return {**home, **proxy_env(ctx.egress_proxy_url)}
    # The anthropic provider appends /v1/messages itself.
    return {**home, "COPILOT_OFFLINE": "true", "COPILOT_PROVIDER_BASE_URL": ctx.gateway.removesuffix("/v1"),
            "COPILOT_PROVIDER_TYPE": "anthropic", "COPILOT_PROVIDER_BEARER_TOKEN": ctx.grant,
            "COPILOT_MODEL": ctx.inp.agent.resolved_model}


def _kiro_env(ctx: SessionContext) -> dict[str, str]:
    return {"KIRO_HOME": str(ctx.home / ".kiro"), **proxy_env(ctx.egress_proxy_url)}


async def _kiro_prepare(ctx: SessionContext) -> dict[str, str]:
    (ctx.home / ".kiro").mkdir(parents=True, exist_ok=True)
    if ctx.subscription is not None:  # the owner's key comes in the seat env, never from the gateway
        if not ctx.seat_env.get("KIRO_API_KEY"):
            raise AgentInfra("kiro key unavailable: nothing checked out")
        return {}
    return {"KIRO_API_KEY": await fetch_kiro_key(ctx.gateway, ctx.grant, ctx.gateway_wait_s)}


_D = Dialect
_CODEX_PLAN: dict[Mode, dict[str, str]] = {m: {"collaboration_mode": "plan" if m == "plan" else "default"}
                                            for m in ("auto", "ask", "plan")}
# Every mapping below except the stub's was observed against the pinned build: tests/fixtures/acp/<kind>.json,
# captured by scripts/capture_acp.sh, and pinned by tests/test_dialects.py.
DIALECTS: Mapping[AgentKind, Dialect] = MappingProxyType({
    d.kind: d
    for d in (
        _D(AgentKind.STUB, _stub_argv, _anthropic_gateway_env,
           native_mode={"auto": "auto", "ask": "ask", "edits": "edits", "plan": "plan"}, verified=True),
        # claude-agent-acp 0.95.0: modes are the SDK's PermissionMode ids; models are its aliases (opus, sonnet).
        # --hide-claude-auth drops the claude.ai login method and refuses any session a subscription would pay.
        _D(AgentKind.CLAUDE_CODE, lambda ctx: ["claude-agent-acp", "--hide-claude-auth"], _claude_env,
           native_mode={"auto": "bypassPermissions", "ask": "default", "edits": "acceptEdits", "plan": "plan"},
           hide_auth_methods=("claude-ai-login",), verified=True),
        # codex-acp 2.2.2 over the image's codex: the mode is an approval and sandbox preset, and plan is the separate
        # collaboration_mode option. read-only runs read-only commands in Codex's own sandbox without asking.
        # No edits: its only edit preset, workspace-write, also runs every shell command in that sandbox without
        # asking, where every other vendor's edits asks before a command.
        # It titles every shell request "Run command", so a rule is keyed by rawInput.command; its file-change
        # requests were never captured, so they get no rule.
        _D(AgentKind.CODEX, lambda ctx: ["codex-acp"], _codex_env,
           native_mode={"auto": "agent-full-access", "ask": "read-only", "plan": "read-only"},
           mode_via="config_option", mode_config_id="mode", mode_extras=_CODEX_PLAN, classify=classify_by(CODEX_INFRA),
           prepare=_codex_prepare, rule_key=command_key, verified=True),
        # Our shim over @github/copilot-sdk, not `copilot --acp` (#4537). It forwards every permission request, so
        # the runner's broker applies ask versus edits.
        _D(AgentKind.COPILOT, lambda ctx: ["node", "/opt/aidlc/copilot-acp/index.js"], _copilot_env,
           native_mode={"auto": "auto", "ask": "ask", "edits": "ask"}, classify=classify_by(COPILOT_UNREACHABLE),
           verified=True),
        # kiro-cli 2.34.0 acp: its "modes" are agents (kiro_default, kiro_planner, kiro_guide), not permission modes,
        # so the broker applies ours. Steering and the model option are not advertised; a turn needs a real key, so
        # its permission requests were never captured and get no rule.
        _D(AgentKind.KIRO, lambda ctx: ["kiro-cli", "acp"], _kiro_env,
           native_mode={"auto": "kiro_default", "ask": "kiro_default"}, model_config_id=None, steer_method=None,
           classify=classify_by(None), prepare=_kiro_prepare, rule_key=no_key),
    )
})
