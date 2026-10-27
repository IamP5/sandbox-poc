from __future__ import annotations

import re
import shutil
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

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

from .signals import SIGNALS


class AgentInfra(Exception):
    """The agent cannot start for a reason outside it (nothing checked out for a seat that needs it)."""


def proxy_env(url: str | None) -> dict[str, str]:
    if not url:
        return {}
    return {"HTTPS_PROXY": url, "HTTP_PROXY": url, "https_proxy": url, "http_proxy": url,
            "NO_PROXY": "localhost,127.0.0.1"}


def stub_slug(task_id: str) -> str:
    return "aidlc_" + re.sub(r"[^a-z0-9]+", "_", task_id.lower()).strip("_")


@dataclass(frozen=True)
class SessionContext:
    inp: RunnerInput
    workspace: Path
    home: Path
    egress_proxy_url: str | None = None
    path: str = "/usr/local/bin:/usr/bin:/bin"
    lang: str = "C.UTF-8"
    tool_env: Mapping[str, str] = field(default_factory=dict)
    seat_env: Mapping[str, str] = field(default_factory=dict)

    @property
    def kind(self) -> AgentKind:
        return self.inp.agent.kind

    @property
    def subscription(self) -> SubscriptionProfile | None:
        return self.inp.agent.subscription


Classify = Callable[[str, int | None, str, SessionContext], tuple[TurnStatus, str, Blocker | None]]

Prepare = Callable[[SessionContext], Awaitable[dict[str, str]]]


CLAUDE_UNREACHABLE = re.compile(r"connection error|ECONNREFUSED|fetch failed|ENOTFOUND", re.IGNORECASE)
COPILOT_UNREACHABLE = re.compile(r"could not connect to (local )?model provider", re.IGNORECASE)
# Codex rewrites an upstream 500 as "high demand", so the HTTP status never reaches the agent.
CODEX_INFRA = re.compile(r"\b(401|403|5\d\d)\b|unauthorized|forbidden|high demand|error sending request|"
                         r"connection refused|stream disconnected", re.IGNORECASE)


def classify_by(unreachable: re.Pattern[str] | None) -> Classify:
    def classify(text: str, status: int | None, stderr_tail: str, ctx: SessionContext
                 ) -> tuple[TurnStatus, str, Blocker | None]:
        if ctx.subscription is not None:
            blocker = SIGNALS[ctx.kind].classify(status, f"{text} {stderr_tail}".strip(), datetime.now(UTC))
            if blocker is not None:
                return "blocked", blocker.kind, blocker
        if status is None and unreachable is not None and unreachable.search(f"{text} {stderr_tail}"):
            return "infra", f"vendor unreachable: {text[:300]}", None
        return "agent_failed", (text or stderr_tail.strip()[-500:] or "the agent reported an error")[:500], None

    return classify


classify_claude_shaped = classify_by(CLAUDE_UNREACHABLE)


SHELL_META = re.compile(r"[;&|`$<>\n\r]")
PATH_KINDS = frozenset({"read", "edit", "delete", "move"})
RuleKey = Callable[[AgentToolCall], str | None]


def command_key(call: AgentToolCall) -> str | None:
    command = call.input.get("command")
    if call.kind != "execute" or not isinstance(command, str) or SHELL_META.search(command):
        return None
    return " ".join(command.split()) or None


def tool_key(call: AgentToolCall) -> str | None:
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


ParentOf = Callable[[dict[str, Any] | None], str | None]


def claude_parent(meta: dict[str, Any] | None) -> str | None:
    """claude-agent-acp 0.95.0 stamps a subagent's tool calls with the Task/Agent call that started it."""
    parent = ((meta or {}).get("claudeCode") or {}).get("parentToolUseId")
    return parent if isinstance(parent, str) and parent else None


def no_parent(meta: dict[str, Any] | None) -> str | None:
    return None


@dataclass(frozen=True)
class Dialect:
    kind: AgentKind
    argv: Callable[[SessionContext], list[str]]
    env: Callable[[SessionContext], dict[str, str]]
    native_mode: Mapping[Mode, str]
    mode_via: Literal["set_mode", "config_option"] = "set_mode"
    mode_config_id: str | None = None
    mode_extras: Mapping[Mode, Mapping[str, str]] = field(default_factory=dict)
    model_config_id: str | None = "model"
    steer_method: str | None = "session/steering"  # an ACP extension method: on the wire, _session/steering
    rule_key: RuleKey = tool_key
    parent_of: ParentOf = no_parent
    classify: Classify = classify_claude_shaped
    prepare: Prepare | None = None
    verified: bool = False

    @property
    def caps(self) -> LiveCaps:
        return LIVE_CAPS[self.kind]


def _stub_argv(ctx: SessionContext) -> list[str]:
    argv = [sys.executable, "-m", "aidlc.runner.stub_acp", "--slug", stub_slug(ctx.inp.task_id),
            "--sleep", str(ctx.inp.agent.stub_sleep_s), "--state-dir", str(ctx.home / ".stub-acp")]
    if (sub := ctx.subscription) is None:
        return argv
    return [*argv, "--subscription", sub.storage.value, "--credential", str(ctx.home / sub.artifacts[0].name)]


def _cli(name: str, ctx: SessionContext) -> str:
    return shutil.which(name, path=ctx.path) or name


def _claude_env(ctx: SessionContext) -> dict[str, str]:
    # The owner's /login lives here, and nothing of ours (base URL, token) may outrank it. An unset model leaves the
    # plan's own default, which the plan always includes.
    model = {"ANTHROPIC_MODEL": ctx.inp.agent.model} if ctx.inp.agent.model else {}
    return {"IS_SANDBOX": "1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "CLAUDE_AGENT_ACP_PROTOCOL": "v1",
            "CLAUDE_CODE_EXECUTABLE": _cli("claude", ctx), "CLAUDE_CONFIG_DIR": str(ctx.home / ".claude"), **model,
            **proxy_env(ctx.egress_proxy_url)}


def _codex_env(ctx: SessionContext) -> dict[str, str]:
    return {"CODEX_HOME": str(ctx.home / ".codex"), "CODEX_PATH": _cli("codex", ctx), "NO_BROWSER": "1",
            **proxy_env(ctx.egress_proxy_url)}


async def _codex_prepare(ctx: SessionContext) -> dict[str, str]:
    """$CODEX_HOME/config.toml: codex-acp passes no flags to the app-server, and the app-server decides whether a
    login is needed from its own config, not from the session's. This one picks the built-in ChatGPT provider,
    signed in from $CODEX_HOME/auth.json."""
    home = ctx.home / ".codex"
    home.mkdir(parents=True, exist_ok=True)
    (home / "config.toml").write_text('cli_auth_credentials_store = "file"\n')
    return {}


def _copilot_env(ctx: SessionContext) -> dict[str, str]:
    return {"COPILOT_AUTO_UPDATE": "false", "COPILOT_HOME": str(ctx.home / ".copilot"),
            "COPILOT_CLI_PATH": _cli("copilot", ctx), **proxy_env(ctx.egress_proxy_url)}


def _kiro_env(ctx: SessionContext) -> dict[str, str]:
    return {"KIRO_HOME": str(ctx.home / ".kiro"), **proxy_env(ctx.egress_proxy_url)}


async def _kiro_prepare(ctx: SessionContext) -> dict[str, str]:
    (ctx.home / ".kiro").mkdir(parents=True, exist_ok=True)
    if not ctx.seat_env.get("KIRO_API_KEY"):
        raise AgentInfra("kiro key unavailable: nothing checked out")
    return {}


_D = Dialect
_CODEX_PLAN: dict[Mode, dict[str, str]] = {m: {"collaboration_mode": "plan" if m == "plan" else "default"}
                                            for m in ("auto", "ask", "plan")}
DIALECTS: Mapping[AgentKind, Dialect] = MappingProxyType({
    d.kind: d
    for d in (
        # The stub stamps a subagent's calls as claude-agent-acp does (`[stub:subagent]`).
        _D(AgentKind.STUB, _stub_argv, lambda ctx: {},
           native_mode={"auto": "auto", "ask": "ask", "edits": "edits", "plan": "plan"}, parent_of=claude_parent,
           verified=True),
        # claude-agent-acp 0.95.0: modes are the SDK's PermissionMode ids; models are its aliases (opus, sonnet). It
        # runs without --hide-claude-auth, so the SDK runs on the owner's own /login.
        _D(AgentKind.CLAUDE_CODE, lambda ctx: ["claude-agent-acp"], _claude_env,
           native_mode={"auto": "bypassPermissions", "ask": "default", "edits": "acceptEdits", "plan": "plan"},
           parent_of=claude_parent, verified=True),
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
