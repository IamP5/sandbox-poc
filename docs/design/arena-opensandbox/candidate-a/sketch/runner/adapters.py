"""Agent adapters (candidate A). Every agent is a CLI. An adapter is three pure functions; one generic driver
runs any of them. Adding a sixth agent = an AgentProfile entry in contracts.AGENTS + one module with a
class like these. Unit tests: argv/env golden tests per adapter, and parse() over captured JSONL fixtures
(tests/fixtures/<agent>/*.jsonl), with no process and no network.

The Claude Agent SDK dependency goes away: the CLI is what all four vendors document for headless runs,
and `--resume` works the same way per turn for all of them.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from aidlc.contracts import EventType, RunnerInput, RunTurn, TurnStatus


@dataclass(frozen=True)
class TurnContext:
    inp: RunnerInput
    turn: RunTurn
    prompt: str
    workspace: Path
    home: Path  # per-agent config dirs live under it (CODEX_HOME, COPILOT_HOME, KIRO_HOME)
    grant: str
    gateway_url: str
    resume: str | None  # native session ref from the previous turn in this attempt
    vendor_key: str | None = None  # Kiro only: fetched from llm-gateway with the grant, held in memory


@dataclass(frozen=True)
class Emitted:
    type: EventType
    data: dict


@dataclass(frozen=True)
class Finished:
    """The CLI's own end-of-turn record, if it printed one."""

    ok: bool
    capped: bool = False
    summary: str = ""
    reason: str = ""
    session_ref: str | None = None
    num_turns: int | None = None
    cost_usd: float | None = None
    infra: bool = False  # API/auth error reported by the CLI: the gateway or upstream is broken


Signal = Emitted | Finished


class CliAgent(Protocol):
    def argv(self, ctx: TurnContext) -> list[str]: ...
    def env(self, ctx: TurnContext) -> dict[str, str]: ...
    def parse(self, line: str) -> list[Signal]: ...  # one stdout line -> zero or more signals; never raises


def turn_status(exit_code: int, last: Finished | None, timed_out: bool, interrupted: bool) -> tuple[TurnStatus, str]:
    """Pure, shared by every adapter:
      interrupted -> interrupted;  timed_out -> timed_out
      last is None -> infra if exit_code != 0 else agent_failed ("no result record")
      last.infra -> infra;  last.capped -> capped
      exit_code == 0 and last.ok -> succeeded ; else agent_failed (last.reason)
    Claude reports API failures as subtype 'success' with is_error true and exit 1: parse() maps that to
    Finished(ok=False, infra=True), so the subtype is never trusted."""
    raise NotImplementedError


async def drive_cli(agent: CliAgent, ctx: TurnContext, emit) -> tuple[TurnStatus, Finished | None]:
    """spawn argv (cwd=workspace, stdin=/dev/null, new session, env = minimal base + agent.env(ctx)),
    feed stdout lines to parse, emit Emitted, keep the last Finished; enforce ctx.turn.timeout_s; on cancel
    SIGINT the group, wait 10 s, SIGKILL. Return turn_status(...)."""
    raise NotImplementedError


# --------------------------------------------------------------------------- the five adapters (signatures)


class ClaudeCli:
    """claude -p PROMPT --bare --output-format stream-json --verbose --permission-mode bypassPermissions
       --permission-prompts none --max-turns N --max-budget-usd B --model M [--resume REF]
    env: ANTHROPIC_BASE_URL=gateway, ANTHROPIC_AUTH_TOKEN=grant, CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1,
         DISABLE_TELEMETRY=1, HOME. (uid 10001, so IS_SANDBOX is not needed.)
    parse: system/init -> session_ref; assistant text/tool_use -> agent.message/agent.tool_use;
           result -> Finished(ok = not is_error, capped = subtype in error_max_*, infra = api_error_status set)"""

    def argv(self, ctx: TurnContext) -> list[str]: raise NotImplementedError
    def env(self, ctx: TurnContext) -> dict[str, str]: raise NotImplementedError
    def parse(self, line: str) -> list[Signal]: raise NotImplementedError


class StubCli(ClaudeCli):
    """argv: python -m aidlc.runner.stub_cli PROMPT [--resume REF]. Prints Claude stream-json, calls the gateway
    once with the grant, writes the deterministic files, honours [stub:ok|fail|infra|infra-once|hang|sleep=N]
    in the turn instruction. Inherits ClaudeCli.parse, so kind e2e runs the real driver and the real parser."""

    def argv(self, ctx: TurnContext) -> list[str]: raise NotImplementedError


class CopilotCli:
    """copilot -p PROMPT --allow-all --no-ask-user --output-format json --no-auto-update -C WORKSPACE
       --model M [--resume REF]
    env: COPILOT_OFFLINE=true, COPILOT_PROVIDER_TYPE=anthropic, COPILOT_PROVIDER_BASE_URL=gateway (no /v1),
         COPILOT_PROVIDER_BEARER_TOKEN=grant, COPILOT_MODEL=M, COPILOT_HOME=home/.copilot. No GitHub token.
    parse: assistant.message, tool.execution_start, assistant.usage, session.error(infra on 5xx/401),
           result{exitCode, sessionId} -> Finished"""

    def argv(self, ctx: TurnContext) -> list[str]: raise NotImplementedError
    def env(self, ctx: TurnContext) -> dict[str, str]: raise NotImplementedError
    def parse(self, line: str) -> list[Signal]: raise NotImplementedError


class CodexCli:
    """codex exec --json --dangerously-bypass-approvals-and-sandbox --skip-git-repo-check -C WORKSPACE -m M
       -c model_provider=gw -c 'model_providers.gw={name="gw",base_url="<gateway>/v1",env_key="GW_TOKEN",
       wire_api="responses"}' PROMPT          (turn > 1 with REF: codex exec resume REF PROMPT ...)
    stdin MUST be /dev/null (codex waits on an open pipe; the driver always closes it).
    env: GW_TOKEN=grant, CODEX_HOME=home/.codex
    parse: thread.started -> session_ref; item.completed agent_message/command_execution/file_change -> events;
           turn.completed -> Finished(ok); turn.failed / error -> Finished(ok=False)"""

    def argv(self, ctx: TurnContext) -> list[str]: raise NotImplementedError
    def env(self, ctx: TurnContext) -> dict[str, str]: raise NotImplementedError
    def parse(self, line: str) -> list[Signal]: raise NotImplementedError


class KiroCli:
    """kiro-cli chat --no-interactive --v3 --trust-all-tools --output-format stream-json --model M
       [--resume-id REF] PROMPT
    env: KIRO_API_KEY=ctx.vendor_key, KIRO_HOME=home/.kiro, HTTPS_PROXY/HTTP_PROXY=egress-proxy, NO_PROXY=cluster
    The vendor key is fetched per attempt from llm-gateway GET /v1/vendor-credentials/kiro with the grant.
    parse: schema undocumented. Until fixtures are captured from a real run, parse() maps only the exit code
    (0 ok, 1 failure, 3 MCP, 4 agent missing) and emits each JSON line as agent.message {raw}."""

    def argv(self, ctx: TurnContext) -> list[str]: raise NotImplementedError
    def env(self, ctx: TurnContext) -> dict[str, str]: raise NotImplementedError
    def parse(self, line: str) -> list[Signal]: raise NotImplementedError
