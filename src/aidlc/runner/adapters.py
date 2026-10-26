"""Agent adapters: argv, env, a JSONL parser and a classifier per CLI. The driver runs them.

An adapter instance lives for one turn, so its parse state is the turn's state. Nothing here starts a
process; `driver.drive` does that the same way for every agent.
"""
from __future__ import annotations

import asyncio
import json
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path

import httpx

from aidlc.contracts import (
    AGENTS,
    AgentKind,
    Blocker,
    EventType,
    RunnerInput,
    RunTurn,
    SubscriptionProfile,
    TurnBrief,
    TurnStatus,
)

from .signals import SIGNALS

Event = tuple[EventType, dict]

TASK_POINTER = "Context files, verify commands and rules for this task are in .aidlc/TASK.md."


@dataclass(frozen=True)
class TurnContext:
    inp: RunnerInput
    turn: RunTurn
    workspace: Path
    home: Path
    grant: str
    gateway_url: str
    resume_ref: str | None = None
    egress_proxy_url: str | None = None
    path: str = "/usr/local/bin:/usr/bin:/bin"
    lang: str = "C.UTF-8"
    gateway_wait_s: float = 120
    seat_env: Mapping[str, str] = field(default_factory=dict)  # the owner's ENV artifacts; empty in gateway mode

    @property
    def subscription(self) -> SubscriptionProfile | None:
        return self.inp.agent.subscription

    @property
    def model(self) -> str | None:
        """On a plan, an unset model passes no flag: the plan picks one it includes."""
        if self.subscription is not None:
            return self.inp.agent.model
        return self.inp.agent.resolved_model

    @property
    def gateway(self) -> str:
        return self.gateway_url.rstrip("/")

    @property
    def prompt(self) -> str:
        return prompt_text(self.turn.instruction, self.turn.history)


def prompt_text(instruction: str, history: tuple[TurnBrief, ...]) -> str:
    parts: list[str] = []
    if history:
        parts.append("Earlier turns of this task. Their changes are already in the working tree.")
        parts += [f"Turn {b.turn_no}. Instruction: {b.instruction}\nOutcome: {b.summary}" for b in history]
        parts.append("Current instruction:")
    parts += [instruction, TASK_POINTER]
    return "\n\n".join(parts)


@dataclass(frozen=True)
class TurnOutcome:
    status: TurnStatus
    reason: str = ""
    summary: str = ""
    session_ref: str | None = None
    num_turns: int | None = None
    cost_usd: float | None = None
    blocker: Blocker | None = None  # set exactly when status is "blocked"


class AgentInfra(Exception):
    """The turn cannot start for a reason outside the agent (missing key, unreachable gateway)."""


async def wait_for_gateway(gateway: str, wait_s: float) -> None:
    """Any HTTP answer counts as reachable; only connection errors for wait_s are infra."""
    loop = asyncio.get_running_loop()
    give_up, delay = loop.time() + wait_s, 0.25
    async with httpx.AsyncClient(timeout=10) as http:
        while True:
            try:
                await http.get(f"{gateway}/healthz")
                return
            except httpx.HTTPError:
                pass
            if loop.time() + delay > give_up:
                raise AgentInfra(f"gateway unreachable for {wait_s:.0f}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)


def _summarize(value: object) -> str:
    if isinstance(value, dict):
        for key in ("command", "file_path", "path", "pattern", "url", "query"):
            if isinstance(value.get(key), str):
                return value[key]
    return str(value)[:200]


def _tail(text: str, n: int = 500) -> str:
    return text.strip()[-n:]


def proxy_env(url: str | None) -> dict[str, str]:
    if not url:
        return {}
    return {"HTTPS_PROXY": url, "HTTP_PROXY": url, "https_proxy": url, "http_proxy": url,
            "NO_PROXY": "localhost,127.0.0.1"}


class CliAdapter:
    def __init__(self, ctx: TurnContext) -> None:
        self.ctx = ctx
        self.session_ref = ctx.resume_ref
        self.summary = ""

    async def prepare(self) -> None:
        """Runs before the CLI starts. Raise AgentInfra to report the turn infra without starting it.

        Claude and Codex retry an unreachable gateway past any sane soft deadline (measured >120 s),
        which would read as timed_out, so the gateway is checked here first. A plan never uses the gateway.
        """
        if self.ctx.subscription is None:
            await wait_for_gateway(self.ctx.gateway, self.ctx.gateway_wait_s)

    def argv(self) -> list[str]:
        raise NotImplementedError

    def own_env(self) -> dict[str, str]:
        raise NotImplementedError

    def env(self) -> dict[str, str]:
        """A minimal base plus the adapter's own vars and the owner's ENV artifacts. Never os.environ, so
        AIDLC_GRANT stays in the runner, and the owner's key reaches this child only."""
        return {"PATH": self.ctx.path, "HOME": str(self.ctx.home), "LANG": self.ctx.lang, **self.own_env(),
                **self.ctx.seat_env}

    def parse(self, line: str) -> list[Event]:
        try:
            obj = json.loads(line)
        except ValueError:
            return []
        return self.on_event(obj) if isinstance(obj, dict) else []

    def on_event(self, obj: dict) -> list[Event]:
        raise NotImplementedError

    def finish(self, exit_code: int, stderr_tail: str) -> TurnOutcome:
        raise NotImplementedError

    def failure(self, stderr_tail: str) -> tuple[int | None, str]:
        """The vendor's HTTP status, if the CLI reports one, and its words for a failed turn."""
        return None, stderr_tail

    def blocker(self, stderr_tail: str) -> Blocker | None:
        """On a plan, a failed turn the vendor refused for the owner's account, not for our infrastructure."""
        if self.ctx.subscription is None:
            return None
        status, text = self.failure(stderr_tail)
        return SIGNALS[self.ctx.inp.agent.kind].classify(status if isinstance(status, int) else None, text,
                                                          datetime.now(UTC))


# --------------------------------------------------------------------------- Claude Code (and the stub)

CLAUDE_CAPPED = frozenset({"error_max_turns", "error_max_budget_usd"})
CLAUDE_UNREACHABLE = re.compile(r"connection error|ECONNREFUSED|fetch failed|ENOTFOUND", re.IGNORECASE)


def gateway_status_is_infra(status: object) -> bool:
    return isinstance(status, int) and (status in (401, 403) or status >= 500)


class ClaudeCli(CliAdapter):
    def __init__(self, ctx: TurnContext) -> None:
        super().__init__(ctx)
        self.result: dict | None = None

    def flags(self) -> list[str]:
        spec = self.ctx.inp.agent
        model = ["--model", self.ctx.model] if self.ctx.model else []
        # A plan has no dollar budget to cap.
        budget = [] if self.ctx.subscription else ["--max-budget-usd", str(spec.max_budget_usd)]
        flags = ["--output-format", "stream-json", "--verbose", *model, "--max-turns", str(spec.max_turns), *budget]
        return flags + (["--resume", self.ctx.resume_ref] if self.ctx.resume_ref else [])

    def argv(self) -> list[str]:
        bare = [] if self.ctx.subscription else ["--bare"]  # --bare ignores a claude.ai login
        return ["claude", "-p", self.ctx.prompt, *bare, "--permission-mode", "bypassPermissions",
                "--permission-prompts", "none", *self.flags()]

    def own_env(self) -> dict[str, str]:
        if self.ctx.subscription is not None:
            # The owner's /login lives here, and nothing of ours (base URL, token) may outrank it.
            return {"CLAUDE_CONFIG_DIR": str(self.ctx.home / ".claude"), "IS_SANDBOX": "1",
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", **proxy_env(self.ctx.egress_proxy_url)}
        return {
            "ANTHROPIC_BASE_URL": self.ctx.gateway,
            "ANTHROPIC_AUTH_TOKEN": self.ctx.grant,
            "IS_SANDBOX": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        }

    def on_event(self, obj: dict) -> list[Event]:
        kind = obj.get("type")
        if kind == "system" and obj.get("subtype") == "init":
            self.session_ref = obj.get("session_id") or self.session_ref
        elif kind == "assistant":
            message = obj.get("message") or {}
            out: list[Event] = []
            for block in message.get("content") or []:
                if block.get("type") == "text" and block.get("text", "").strip():
                    out.append(("agent.message", {"text": block["text"], "model": message.get("model")}))
                elif block.get("type") == "tool_use":
                    out.append(("agent.tool_use", {"tool": block.get("name"), "id": block.get("id"),
                                                   "input_summary": _summarize(block.get("input"))}))
            return out
        elif kind == "result":
            self.result = obj
            self.session_ref = obj.get("session_id") or self.session_ref
            return [("agent.usage", {"num_turns": obj.get("num_turns"), "cost_usd": obj.get("total_cost_usd"),
                                     "usage": obj.get("usage") or {}, "subtype": obj.get("subtype")})]
        return []

    def finish(self, exit_code: int, stderr_tail: str) -> TurnOutcome:
        r = self.result
        if r is None:
            return TurnOutcome("agent_failed", f"exited {exit_code} without a result: {_tail(stderr_tail)}",
                               session_ref=self.session_ref)
        text = r.get("result") or ""
        common = {"summary": text, "session_ref": self.session_ref, "num_turns": r.get("num_turns"),
                  "cost_usd": r.get("total_cost_usd")}
        if r.get("subtype") in CLAUDE_CAPPED:
            return TurnOutcome("capped", r["subtype"], **common)
        if not r.get("is_error") and exit_code == 0:
            return TurnOutcome("succeeded", **common)
        status = r.get("api_error_status")
        if gateway_status_is_infra(status):
            return TurnOutcome("infra", f"LLM API error {status}", **common)
        if status is None and CLAUDE_UNREACHABLE.search(text):
            return TurnOutcome("infra", f"gateway unreachable: {text[:300]}", **common)
        detail = "; ".join(map(str, r.get("errors") or [])) or text[:500] or f"exit {exit_code}"
        return TurnOutcome("agent_failed", detail, **common)

    def failure(self, stderr_tail: str) -> tuple[int | None, str]:
        if self.result is None:
            return None, stderr_tail
        errors = "; ".join(map(str, self.result.get("errors") or []))
        return self.result.get("api_error_status"), f"{self.result.get('result') or ''} {errors}".strip()


STUB_MARKER = re.compile(r"\[stub:(fail|hang|infra|limit|401|rotate)\]")


def stub_slug(task_id: str) -> str:
    return "aidlc_" + re.sub(r"[^a-z0-9]+", "_", task_id.lower()).strip("_")


class StubCli(ClaudeCli):
    """A fake Claude CLI. The marker is read from the instruction here, so history never replays it."""

    def argv(self) -> list[str]:
        marker = STUB_MARKER.search(self.ctx.turn.instruction)
        argv = [sys.executable, "-m", "aidlc.runner.stub_cli", "-p", self.ctx.prompt, *self.flags(),
                "--stub-mode", marker.group(1) if marker else "ok",
                "--slug", stub_slug(self.ctx.inp.task_id), "--turn", str(self.ctx.turn.turn_no),
                "--sleep", str(self.ctx.inp.agent.stub_sleep_s), "--gateway-wait", str(self.ctx.gateway_wait_s)]
        if (sub := self.ctx.subscription) is None:
            return argv
        return [*argv, "--subscription", sub.storage.value, "--credential", str(self.ctx.home / sub.artifacts[0].name)]


# --------------------------------------------------------------------------- Copilot CLI (BYOK anthropic)


COPILOT_UNREACHABLE = re.compile(r"could not connect to (local )?model provider", re.IGNORECASE)


class CopilotCli(CliAdapter):
    def __init__(self, ctx: TurnContext) -> None:
        super().__init__(ctx)
        self.result: dict | None = None
        self.error: dict | None = None

    def argv(self) -> list[str]:
        resume = [f"--resume={self.ctx.resume_ref}"] if self.ctx.resume_ref else []
        model = ["--model", self.ctx.model] if self.ctx.model else []
        credits = self.ctx.inp.agent.max_ai_credits
        cap = ["--max-ai-credits", str(credits)] if credits is not None else []
        return ["copilot", "-p", self.ctx.prompt, "--allow-all", "--no-ask-user", "--output-format", "json",
                "--no-auto-update", "-C", str(self.ctx.workspace), *model, *cap, *resume]

    def own_env(self) -> dict[str, str]:
        if self.ctx.subscription is not None:  # COPILOT_GITHUB_TOKEN comes in the seat env
            return {"COPILOT_AUTO_UPDATE": "false", "COPILOT_HOME": str(self.ctx.home / ".copilot"),
                    **proxy_env(self.ctx.egress_proxy_url)}
        return {
            "COPILOT_OFFLINE": "true",
            "COPILOT_AUTO_UPDATE": "false",
            # The anthropic provider appends /v1/messages itself.
            "COPILOT_PROVIDER_BASE_URL": self.ctx.gateway.removesuffix("/v1"),
            "COPILOT_PROVIDER_TYPE": "anthropic",
            "COPILOT_PROVIDER_BEARER_TOKEN": self.ctx.grant,
            "COPILOT_MODEL": self.ctx.model,
            "COPILOT_HOME": str(self.ctx.home / ".copilot"),
        }

    def on_event(self, obj: dict) -> list[Event]:
        kind, data = obj.get("type"), obj.get("data") or {}
        if kind == "assistant.message" and str(data.get("content") or "").strip():
            self.summary = data["content"]
            return [("agent.message", {"text": data["content"], "model": data.get("model")})]
        if kind == "tool.execution_start":
            return [("agent.tool_use", {"tool": data.get("toolName"), "id": data.get("toolCallId"),
                                        "input_summary": _summarize(data.get("arguments"))})]
        if kind == "assistant.usage":
            return [("agent.usage", {k: data.get(k) for k in ("model", "inputTokens", "outputTokens", "cost")})]
        if kind == "session.error":
            self.error = data
        elif kind == "result":
            self.result = obj
            self.session_ref = obj.get("sessionId") or self.session_ref
            return [("agent.usage", {"usage": obj.get("usage") or {}})]
        return []

    def finish(self, exit_code: int, stderr_tail: str) -> TurnOutcome:
        common = {"summary": self.summary, "session_ref": self.session_ref}
        if self.result is not None and self.result.get("exitCode") == 0:
            return TurnOutcome("succeeded", **common)
        err = self.error or {}
        if COPILOT_UNREACHABLE.search(str(err.get("message", "")) + stderr_tail):
            return TurnOutcome("infra", "gateway unreachable", **common)
        if gateway_status_is_infra(err.get("statusCode")):
            return TurnOutcome("infra", f"LLM API error {err['statusCode']}: {err.get('message', '')}"[:500], **common)
        code = self.result.get("exitCode") if self.result else exit_code
        detail = err.get("message") or _tail(stderr_tail) or "no detail"
        return TurnOutcome("agent_failed", f"exit {code}: {detail}"[:500], **common)

    def failure(self, stderr_tail: str) -> tuple[int | None, str]:
        err = self.error or {}
        words = " ".join(str(err[k]) for k in ("errorType", "errorCode", "message") if err.get(k))
        return err.get("statusCode"), f"{words} {_tail(stderr_tail)}".strip()


# --------------------------------------------------------------------------- Codex CLI


# Codex rewrites an upstream 500 as "high demand", so the HTTP status never reaches the stream.
CODEX_INFRA = re.compile(r"\b(401|403|5\d\d)\b|unauthorized|forbidden|high demand|error sending request|"
                         r"connection refused|stream disconnected", re.IGNORECASE)


class CodexCli(CliAdapter):
    def __init__(self, ctx: TurnContext) -> None:
        super().__init__(ctx)
        self.completed = 0
        self.failed: str | None = None
        self.errors: list[str] = []

    async def prepare(self) -> None:
        (self.ctx.home / ".codex").mkdir(parents=True, exist_ok=True)
        await super().prepare()

    def argv(self) -> list[str]:
        model = ["-m", self.ctx.model] if self.ctx.model else []
        if self.ctx.subscription is not None:  # the built-in ChatGPT provider, signed in from $CODEX_HOME/auth.json
            auth = ["-c", 'cli_auth_credentials_store="file"']
        else:
            provider = f'{{name="gw",base_url="{self.ctx.gateway}/v1",env_key="GW_TOKEN",wire_api="responses"}}'
            auth = ["-c", "model_provider=gw", "-c", f"model_providers.gw={provider}"]
        flags = ["--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check", *model, *auth]
        # `exec resume` takes no -C, so both forms rely on the process cwd being the repo.
        if self.ctx.resume_ref:
            return ["codex", "exec", "resume", *flags, "--", self.ctx.resume_ref, self.ctx.prompt]
        return ["codex", "exec", *flags, "--", self.ctx.prompt]

    def own_env(self) -> dict[str, str]:
        if self.ctx.subscription is not None:
            return {"CODEX_HOME": str(self.ctx.home / ".codex"), **proxy_env(self.ctx.egress_proxy_url)}
        return {"GW_TOKEN": self.ctx.grant, "CODEX_HOME": str(self.ctx.home / ".codex")}

    def on_event(self, obj: dict) -> list[Event]:
        kind = obj.get("type")
        if kind == "thread.started":
            self.session_ref = obj.get("thread_id") or self.session_ref
        elif kind == "item.completed":
            return self._item(obj.get("item") or {})
        elif kind == "turn.completed":
            self.completed += 1
            return [("agent.usage", {"usage": obj.get("usage") or {}})]
        elif kind == "turn.failed":
            self.failed = str((obj.get("error") or {}).get("message") or "turn failed")
        elif kind == "error":
            self.errors.append(str(obj.get("message") or ""))
        return []

    def _item(self, item: dict) -> list[Event]:
        kind = item.get("type")
        if kind == "agent_message" and str(item.get("text") or "").strip():
            self.summary = item["text"]
            return [("agent.message", {"text": item["text"]})]
        if kind == "command_execution":
            return [("agent.tool_use", {"tool": "shell", "id": item.get("id"), "input_summary": item.get("command"),
                                        "exit_code": item.get("exit_code")})]
        if kind == "file_change":
            paths = ", ".join(str(c.get("path")) for c in item.get("changes") or [])
            return [("agent.tool_use", {"tool": "file_change", "id": item.get("id"), "input_summary": paths})]
        if kind == "mcp_tool_call":
            return [("agent.tool_use", {"tool": f"{item.get('server')}.{item.get('tool')}", "id": item.get("id"),
                                        "input_summary": _summarize(item.get("arguments"))})]
        if kind == "web_search":
            return [("agent.tool_use", {"tool": "web_search", "id": item.get("id"), "input_summary": item.get("query")})]
        if kind == "error":
            self.errors.append(str(item.get("message") or ""))
        return []

    def finish(self, exit_code: int, stderr_tail: str) -> TurnOutcome:
        common = {"summary": self.summary, "session_ref": self.session_ref, "num_turns": self.completed or None}
        if exit_code == 0 and self.completed and self.failed is None:
            return TurnOutcome("succeeded", **common)
        detail = self.failed or (self.errors[-1] if self.errors else "") or _tail(stderr_tail) or f"exit {exit_code}"
        status: TurnStatus = "infra" if CODEX_INFRA.search(detail) else "agent_failed"
        return TurnOutcome(status, detail[:500], **common)

    def failure(self, stderr_tail: str) -> tuple[int | None, str]:
        return None, " ".join([self.failed or "", *self.errors, _tail(stderr_tail)]).strip()


# --------------------------------------------------------------------------- Kiro CLI (vendor key)

KIRO_TEXT_KEYS = ("text", "content", "message")
KIRO_SESSION_KEYS = ("session_id", "sessionId", "conversation_id", "conversationId")


async def fetch_kiro_key(gateway: str, grant: str, wait_s: float) -> str:
    """The company's Kiro key, which the gateway hands only to an opted-in Kiro attempt's grant."""
    url = f"{gateway}/v1/vendor-credentials/kiro"
    headers = {"Authorization": f"Bearer {grant}"}
    loop = asyncio.get_running_loop()
    give_up, delay = loop.time() + min(wait_s, 60), 0.5
    async with httpx.AsyncClient(timeout=15) as http:
        while True:
            try:
                resp = await http.get(url, headers=headers)
                if resp.status_code < 500:
                    break
            except httpx.HTTPError:
                pass
            if loop.time() + delay > give_up:
                raise AgentInfra("kiro key unavailable: gateway unreachable")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)
    key = resp.json().get("api_key") if resp.status_code == 200 else None
    if not isinstance(key, str) or not key:
        raise AgentInfra(f"kiro key unavailable (HTTP {resp.status_code})")
    return key


class KiroCli(CliAdapter):
    """Experimental: the stream-json schema is undocumented, so the parser only picks up text and an id."""

    def __init__(self, ctx: TurnContext) -> None:
        super().__init__(ctx)
        self.api_key: str | None = None

    async def prepare(self) -> None:
        (self.ctx.home / ".kiro").mkdir(parents=True, exist_ok=True)
        if self.ctx.subscription is not None:  # the owner's key comes in the seat env, never from the gateway
            if not self.ctx.seat_env.get("KIRO_API_KEY"):
                raise AgentInfra("kiro key unavailable: nothing checked out")
            return
        self.api_key = await fetch_kiro_key(self.ctx.gateway, self.ctx.grant, self.ctx.gateway_wait_s)

    def argv(self) -> list[str]:
        resume = ["--resume-id", self.ctx.resume_ref] if self.ctx.resume_ref else []
        model = [] if self.ctx.model in (None, "auto") else ["--model", self.ctx.model]  # "auto" = Kiro picks
        return ["kiro-cli", "chat", "--no-interactive", "--v3", "--trust-all-tools", "--output-format", "stream-json",
                *model, *resume, self.ctx.prompt]

    def own_env(self) -> dict[str, str]:
        if self.ctx.subscription is None:
            assert self.api_key, "prepare() sets the key"
        key = {} if self.ctx.subscription is not None else {"KIRO_API_KEY": self.api_key}
        return {**key, "KIRO_HOME": str(self.ctx.home / ".kiro"), **proxy_env(self.ctx.egress_proxy_url)}

    def on_event(self, obj: dict) -> list[Event]:
        for key in KIRO_SESSION_KEYS:
            if isinstance(obj.get(key), str):
                self.session_ref = obj[key]
        text = next((obj[k] for k in KIRO_TEXT_KEYS if isinstance(obj.get(k), str) and obj[k].strip()), None)
        if text is None:
            return []
        self.summary = text
        return [("agent.message", {"text": text, "kiro_type": obj.get("type")})]

    def finish(self, exit_code: int, stderr_tail: str) -> TurnOutcome:
        common = {"summary": self.summary, "session_ref": self.session_ref}
        if exit_code == 0:
            return TurnOutcome("succeeded", **common)
        return TurnOutcome("agent_failed", f"exit {exit_code}: {_tail(stderr_tail)}"[:500], **common)


def adapter_class(kind: AgentKind) -> type[CliAdapter]:
    module, _, name = AGENTS[kind].adapter.partition(":")
    return getattr(import_module(module), name)
