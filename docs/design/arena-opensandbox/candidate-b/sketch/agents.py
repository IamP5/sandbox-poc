"""The agent registry: the one list of agents, shared by the API (validation, availability) and the runner (execution).

An agent is a subprocess. `build` turns one turn's context into argv + env, `parse_line` turns each stdout
line into events, `finish` turns the exit code and the last result line into the turn's verdict. All three are
pure, so each agent's argv and event parsing is unit-tested from fixtures with no cluster and no LLM.

Adding a sixth agent: write one AgentProfile below, add it to AGENTS, add a fixtures file under
tests/fixtures/agents/<kind>/. Nothing else lists agents: AgentSpec.kind validates against AGENTS, the runner image's
install check iterates AGENTS, and the API's availability check reads `credential`.

Where credentials live, by `credential`:
  NONE / GATEWAY_*  the sandbox holds only the per-session grant. llm-gateway swaps it for the provider key.
  OWN_KEY           a real vendor key reaches the sandbox. Only the reconciler holds it, it travels in the env of the
                    one `StartRunner` exec call (never in a CR, Secret, image or file), and only for tenants whose
                    `own_key_agents` lists the agent. See DESIGN "Kiro".
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Literal

EventType = Literal[
    "runner.started", "turn.started", "turn.finished", "repo.cloned", "agent.message", "agent.tool_use",
    "agent.usage", "verify.finished", "runner.error", "runner.finished",
]


class Credential(StrEnum):
    NONE = "none"  # stub: still calls the gateway for a canned reply, so grant plumbing is exercised
    GATEWAY_ANTHROPIC = "gateway_anthropic"  # llm-gateway POST /v1/messages
    GATEWAY_OPENAI_RESPONSES = "gateway_openai_responses"  # llm-gateway POST /v1/responses (new route)
    OWN_KEY = "own_key"


class Resume(StrEnum):
    NONE = "none"  # fresh sandbox or no resume support: the prompt carries a history preamble instead
    SESSION_ID = "session_id"  # the CLI prints a session id; the next turn passes it back


@dataclass(frozen=True)
class HistoryItem:
    turn_no: int
    instruction: str
    summary: str


@dataclass(frozen=True)
class TurnContext:
    """Everything an adapter may use. Built by the runner from the turn offer and its env. No I/O handles."""

    prompt: str  # already composed: turn 1 points at .aidlc/TASK.md; later turns are the instruction (+ history)
    workspace: Path
    home: Path
    model: str
    max_turns: int
    max_budget_usd: float
    gateway_url: str
    grant: str
    own_key: str | None  # only when credential is OWN_KEY
    egress_proxy: str | None  # only for OWN_KEY agents: HTTPS_PROXY target
    resume_id: str | None
    history: tuple[HistoryItem, ...] = ()
    stub: Mapping[str, str | int] = field(default_factory=dict)  # stub_mode, stub_sleep_s


@dataclass(frozen=True)
class Invocation:
    argv: tuple[str, ...]
    env: Mapping[str, str]  # merged over a scrubbed base env (PATH, HOME, LANG). Never the runner's own env.
    stdin: bytes | None = None  # None = /dev/null. Codex waits on an open stdin.


@dataclass(frozen=True)
class AgentResult:
    status: Literal["succeeded", "agent_failed", "capped"]
    summary: str = ""
    reason: str = ""
    num_turns: int | None = None
    cost_usd: float | None = None


@dataclass(frozen=True)
class Parsed:
    """What one stdout line means. Empty Parsed = ignore the line."""

    events: tuple[tuple[EventType, dict], ...] = ()
    session_id: str | None = None
    result: AgentResult | None = None


@dataclass(frozen=True)
class AgentProfile:
    kind: str
    credential: Credential
    resume: Resume
    install_check: tuple[str, ...]  # argv that must exit 0 in the runner image
    build: Callable[[TurnContext], Invocation]
    parse_line: Callable[[str], Parsed]
    finish: Callable[[int, AgentResult | None], AgentResult]  # (exit_code, last result line) -> verdict
    experimental: bool = False  # event schema not captured from a real run; parser is tolerant


def _base_env(c: TurnContext) -> dict[str, str]:
    return {"HOME": str(c.home), "GATEWAY_URL": c.gateway_url}


# --------------------------------------------------------------------------- stub


def _stub_build(c: TurnContext) -> Invocation:
    return Invocation(
        argv=("python", "-m", "aidlc.agents.stub_cli", "--workspace", str(c.workspace), "--prompt", c.prompt),
        env={**_base_env(c), "ANTHROPIC_API_KEY": c.grant, "STUB_MODE": str(c.stub.get("stub_mode", "ok")),
             "STUB_SLEEP_S": str(c.stub.get("stub_sleep_s", 2)), "STUB_MODEL": c.model},
    )


def _jsonl_events(line: str) -> Parsed:
    """The stub speaks the same shape the runner emits: {"event": type, "data": {...}} and one {"result": {...}}."""
    raise NotImplementedError("json.loads; 'event' -> Parsed(events=((type, data),)); 'result' -> AgentResult")


def _stub_finish(code: int, last: AgentResult | None) -> AgentResult:
    raise NotImplementedError("last if code == 0 and last else AgentResult('agent_failed', reason=f'exit {code}')")


# --------------------------------------------------------------------------- claude_code


def _claude_build(c: TurnContext) -> Invocation:
    argv = [
        "claude", "-p", c.prompt, "--bare", "--output-format", "stream-json", "--verbose",
        "--permission-mode", "bypassPermissions", "--permission-prompts", "none",
        "--max-turns", str(c.max_turns), "--max-budget-usd", str(c.max_budget_usd), "--model", c.model,
    ]
    if c.resume_id:
        argv += ["--resume", c.resume_id]
    env = {**_base_env(c), "ANTHROPIC_BASE_URL": c.gateway_url, "ANTHROPIC_AUTH_TOKEN": c.grant,
           "IS_SANDBOX": "1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"}
    return Invocation(tuple(argv), env)


def _claude_parse(line: str) -> Parsed:
    """stream-json lines (research 08 §1):
    system/init            -> session_id
    assistant content[]    -> text: agent.message; tool_use: agent.tool_use{tool, input_summary}; usage: agent.usage
    result                 -> AgentResult: subtype error_max_turns|error_max_budget_usd -> 'capped';
                              is_error true (even with subtype 'success') -> 'agent_failed'; else 'succeeded'
    Lines that are not JSON are ignored."""
    raise NotImplementedError


def _claude_finish(code: int, last: AgentResult | None) -> AgentResult:
    raise NotImplementedError("success needs code == 0 AND a result line with is_error false (research 08 caveat)")


# --------------------------------------------------------------------------- copilot (BYOK through the gateway)


def _copilot_build(c: TurnContext) -> Invocation:
    argv = ["copilot", "-p", c.prompt, "--allow-all", "--no-ask-user", "--output-format", "json", "--no-auto-update",
            "-C", str(c.workspace), "--model", c.model]
    if c.resume_id:
        argv += ["--resume", c.resume_id]
    env = {**_base_env(c), "COPILOT_OFFLINE": "true", "COPILOT_HOME": str(c.home / ".copilot"),
           "COPILOT_PROVIDER_TYPE": "anthropic", "COPILOT_PROVIDER_BASE_URL": c.gateway_url,  # no /v1: it appends /v1/messages
           "COPILOT_PROVIDER_BEARER_TOKEN": c.grant, "COPILOT_MODEL": c.model}
    return Invocation(tuple(argv), env)


def _copilot_parse(line: str) -> Parsed:
    """assistant.message -> agent.message; tool.execution_start -> agent.tool_use; assistant.usage -> agent.usage;
    session.error -> runner.error; final {"type":"result","sessionId","exitCode"} -> session_id + AgentResult."""
    raise NotImplementedError


def _copilot_finish(code: int, last: AgentResult | None) -> AgentResult:
    raise NotImplementedError("result.exitCode == 0; no turn cap exists, the runner's wall clock is the cap")


# --------------------------------------------------------------------------- codex (OpenAI Responses through the gateway)


def _codex_build(c: TurnContext) -> Invocation:
    provider = f'model_providers.gw={{name="gw",base_url="{c.gateway_url}/v1",env_key="GW_TOKEN",wire_api="responses"}}'
    common = ["--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check", "-C", str(c.workspace),
              "-m", c.model, "-c", "model_provider=gw", "-c", provider]
    # TO VERIFY by the install check (`codex exec resume --help`): flag position relative to `resume <id>`.
    argv = ["codex", "exec", "resume", c.resume_id, *common, c.prompt] if c.resume_id else ["codex", "exec", *common, c.prompt]
    return Invocation(tuple(argv), {**_base_env(c), "GW_TOKEN": c.grant, "CODEX_HOME": str(c.home / ".codex")}, stdin=None)


def _codex_parse(line: str) -> Parsed:
    """thread.started{thread_id} -> session_id; item.completed agent_message -> agent.message;
    command_execution|file_change|mcp_tool_call -> agent.tool_use; turn.completed{usage} -> agent.usage;
    turn.failed|error -> runner.error + AgentResult('agent_failed'). Codex hides gateway error text (research 08)."""
    raise NotImplementedError


def _codex_finish(code: int, last: AgentResult | None) -> AgentResult:
    raise NotImplementedError("exit 0 and a turn.completed with no turn.failed. Never 'capped': Codex has no cap flag")


# --------------------------------------------------------------------------- kiro (own key; the contained exception)


def _kiro_build(c: TurnContext) -> Invocation:
    assert c.own_key and c.egress_proxy, "kiro needs the tenant's key and the egress proxy; the API refuses otherwise"
    argv = ["kiro-cli", "chat", "--no-interactive", "--v3", "--trust-all-tools", "--output-format", "stream-json",
            "--model", c.model]
    if c.resume_id:
        argv += ["--resume-id", c.resume_id]
    argv.append(c.prompt)
    env = {**_base_env(c), "KIRO_API_KEY": c.own_key, "KIRO_HOME": str(c.home / ".kiro"),
           "HTTPS_PROXY": c.egress_proxy, "NO_PROXY": "localhost,127.0.0.1"}
    return Invocation(tuple(argv), env)


def _kiro_parse(line: str) -> Parsed:
    """Schema undocumented (research 08). Tolerant: a JSON object with a string 'text'|'content' is agent.message,
    one with a tool-ish 'name' is agent.tool_use, anything else becomes agent.message{raw}. Never raises."""
    raise NotImplementedError


def _kiro_finish(code: int, last: AgentResult | None) -> AgentResult:
    raise NotImplementedError("0 = succeeded, 1 = agent_failed (auth/args), 3|4 = agent_failed; no capped state")


# --------------------------------------------------------------------------- the registry

STUB = AgentProfile("stub", Credential.NONE, Resume.NONE, ("python", "-m", "aidlc.agents.stub_cli", "--help"),
                    _stub_build, _jsonl_events, _stub_finish)
CLAUDE_CODE = AgentProfile("claude_code", Credential.GATEWAY_ANTHROPIC, Resume.SESSION_ID, ("claude", "--version"),
                           _claude_build, _claude_parse, _claude_finish)
COPILOT = AgentProfile("copilot", Credential.GATEWAY_ANTHROPIC, Resume.SESSION_ID, ("copilot", "--version"),
                       _copilot_build, _copilot_parse, _copilot_finish)
CODEX = AgentProfile("codex", Credential.GATEWAY_OPENAI_RESPONSES, Resume.SESSION_ID, ("codex", "--version"),
                     _codex_build, _codex_parse, _codex_finish)
KIRO = AgentProfile("kiro", Credential.OWN_KEY, Resume.SESSION_ID, ("kiro-cli", "--version"),
                    _kiro_build, _kiro_parse, _kiro_finish, experimental=True)

AGENTS: Mapping[str, AgentProfile] = {p.kind: p for p in (STUB, CLAUDE_CODE, COPILOT, CODEX, KIRO)}


def unavailable_reason(kind: str, *, gateway_routes: frozenset[str], own_key_agents: frozenset[str],
                       own_key_present: frozenset[str]) -> str | None:
    """None when a task may use `kind` now. The API calls this once per task at run creation (422 agent_unavailable).

    GATEWAY_ANTHROPIC needs '/v1/messages' in gateway_routes and a provider key behind it; GATEWAY_OPENAI_RESPONSES
    needs '/v1/responses'; OWN_KEY needs kind in own_key_agents (tenant opt-in) AND in own_key_present (a Secret
    exists for the tenant) AND the egress proxy route. The stub is always available."""
    raise NotImplementedError


def compose_prompt(turn_no: int, instruction: str, resume_id: str | None, history: tuple[HistoryItem, ...]) -> str:
    """Turn 1: 'Do the task described in .aidlc/TASK.md.' Later turns: the instruction. With no resume_id and
    history, prepend a bounded preamble of earlier turns (instruction + summary) so a fresh sandbox has context."""
    raise NotImplementedError
