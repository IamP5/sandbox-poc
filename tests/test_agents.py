import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from aidlc.contracts import AGENTS, LIVE_CAPS, AgentKind, AgentSpec, AuthMode, LiveCaps, RepoRef, RunnerInput, RunTurn, TurnBrief
from aidlc.runner import adapters
from aidlc.runner.adapters import (
    AgentInfra,
    ClaudeCli,
    CodexCli,
    CopilotCli,
    KiroCli,
    StubCli,
    TurnContext,
    adapter_class,
)
from aidlc.runner.driver import drive
from aidlc.runner.signals import SIGNALS

GRANT = "grant-body.grant-sig"
GW = "http://llm-gateway.aidlc-system:8080"


def ctx(kind: AgentKind = AgentKind.CLAUDE_CODE, *, resume: str | None = None, instruction: str = "Add a ping endpoint",
        history: tuple[TurnBrief, ...] = (), workspace: Path = Path("/workspace/repo"),
        home: Path = Path("/workspace/home"), path: str = "/usr/bin:/bin", gateway_url: str = GW + "/",
        seat_env: dict[str, str] | None = None, proxy: str = "http://egress-proxy.aidlc-system:3128",
        **spec) -> TurnContext:
    inp = RunnerInput(task_id="01JBX3-Orders", attempt_no=1, repo=RepoRef(name="demo"), start_sha=None,
                      agent=AgentSpec(kind=kind, **spec))
    return TurnContext(inp=inp, turn=RunTurn(turn_no=2, instruction=instruction, timeout_s=60, history=history),
                       workspace=workspace, home=home, grant=GRANT, gateway_url=gateway_url, resume_ref=resume,
                       gateway_wait_s=0.5, egress_proxy_url=proxy, path=path, lang="C.UTF-8",
                       seat_env=seat_env or {})


def plan(kind: AgentKind = AgentKind.CLAUDE_CODE, **kw) -> TurnContext:
    """The same turn on the owner's own subscription."""
    return ctx(kind, auth="subscription", **kw)


def feed(adapter, *lines: dict | str) -> list[tuple[str, dict]]:
    out = []
    for line in lines:
        out += adapter.parse(line if isinstance(line, str) else json.dumps(line))
    return out


def test_registry_matches_agent_kinds_and_every_adapter_imports():
    assert set(AGENTS) == set(AgentKind)
    for kind in AgentKind:
        cls = adapter_class(kind)
        assert issubclass(cls, adapters.CliAdapter), kind


def test_live_caps_cover_every_agent_kind():
    assert set(LIVE_CAPS) == set(AgentKind)
    assert all({"auto", "ask"} <= caps.modes for caps in LIVE_CAPS.values()), "batch runs auto, interactive starts in ask"
    with pytest.raises(ValueError):
        LiveCaps(modes=frozenset({"ask"}), steer=False, model_switch=False, questions=False, diffs=False, usage=False,
                 reload=False, deny_reason="none")


def test_every_agent_runs_live_on_a_subscription_as_in_gateway_mode():
    for kind in AgentKind:
        assert AgentSpec(kind=kind, auth=AuthMode.SUBSCRIPTION).live_caps == AgentSpec(kind=kind).live_caps, kind


# --------------------------------------------------------------------------- argv and env goldens


def test_claude_argv_and_env():
    a = ClaudeCli(ctx(max_turns=12, max_budget_usd=3.0))
    assert a.argv() == [
        "claude", "-p", a.ctx.prompt, "--bare", "--permission-mode", "bypassPermissions", "--permission-prompts", "none",
        "--output-format", "stream-json", "--verbose", "--model", "claude-sonnet-5-5",
        "--max-turns", "12", "--max-budget-usd", "3.0",
    ]
    assert a.env() == {
        "PATH": "/usr/bin:/bin", "HOME": "/workspace/home", "LANG": "C.UTF-8",
        "ANTHROPIC_BASE_URL": GW, "ANTHROPIC_AUTH_TOKEN": GRANT, "IS_SANDBOX": "1",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    }
    assert ClaudeCli(ctx(resume="5f77")).argv()[-2:] == ["--resume", "5f77"]


def test_stub_argv_reads_marker_from_instruction_only():
    history = (TurnBrief(turn_no=1, instruction="[stub:fail] earlier", summary="failed"),)
    a = StubCli(ctx(AgentKind.STUB, instruction="go", history=history, stub_sleep_s=3))
    argv = a.argv()
    assert argv[:3] == [sys.executable, "-m", "aidlc.runner.stub_cli"]
    assert argv[argv.index("--stub-mode") + 1] == "ok"
    assert argv[argv.index("--slug") + 1] == "aidlc_01jbx3_orders"
    assert argv[argv.index("--turn") + 1] == "2"
    assert argv[argv.index("--sleep") + 1] == "3"
    hang = StubCli(ctx(AgentKind.STUB, instruction="please [stub:hang]")).argv()
    assert hang[hang.index("--stub-mode") + 1] == "hang"
    assert a.env() == ClaudeCli(ctx()).env()


def test_copilot_argv_and_env():
    a = CopilotCli(ctx(AgentKind.COPILOT))
    assert a.argv() == ["copilot", "-p", a.ctx.prompt, "--allow-all", "--no-ask-user", "--output-format", "json",
                        "--no-auto-update", "-C", "/workspace/repo", "--model", "claude-sonnet-5-5"]
    assert a.env() == {
        "PATH": "/usr/bin:/bin", "HOME": "/workspace/home", "LANG": "C.UTF-8",
        "COPILOT_OFFLINE": "true", "COPILOT_AUTO_UPDATE": "false", "COPILOT_PROVIDER_BASE_URL": GW,
        "COPILOT_PROVIDER_TYPE": "anthropic", "COPILOT_PROVIDER_BEARER_TOKEN": GRANT,
        "COPILOT_MODEL": "claude-sonnet-5-5", "COPILOT_HOME": "/workspace/home/.copilot",
    }
    assert CopilotCli(ctx(AgentKind.COPILOT, resume="69c8")).argv()[-1] == "--resume=69c8"


def test_codex_argv_env_and_resume_form():
    a = CodexCli(ctx(AgentKind.CODEX))
    flags = ["--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check", "-m", "gpt-5.5-codex",
             "-c", "model_provider=gw",
             "-c", f'model_providers.gw={{name="gw",base_url="{GW}/v1",env_key="GW_TOKEN",wire_api="responses"}}']
    assert a.argv() == ["codex", "exec", *flags, "--", a.ctx.prompt]
    resumed = CodexCli(ctx(AgentKind.CODEX, resume="01a1"))
    assert resumed.argv() == ["codex", "exec", "resume", *flags, "--", "01a1", resumed.ctx.prompt]
    assert a.env() == {"PATH": "/usr/bin:/bin", "HOME": "/workspace/home", "LANG": "C.UTF-8",
                       "GW_TOKEN": GRANT, "CODEX_HOME": "/workspace/home/.codex"}


def test_kiro_argv_and_env_after_key_fetch():
    a = KiroCli(ctx(AgentKind.KIRO, resume="k1"))
    a.api_key = "ksk_vendor"
    assert a.argv() == ["kiro-cli", "chat", "--no-interactive", "--v3", "--trust-all-tools", "--output-format",
                        "stream-json", "--resume-id", "k1", a.ctx.prompt]  # model "auto" = let Kiro pick
    proxy = "http://egress-proxy.aidlc-system:3128"
    assert a.env() == {
        "PATH": "/usr/bin:/bin", "HOME": "/workspace/home", "LANG": "C.UTF-8",
        "KIRO_API_KEY": "ksk_vendor", "KIRO_HOME": "/workspace/home/.kiro",
        "HTTPS_PROXY": proxy, "HTTP_PROXY": proxy, "https_proxy": proxy, "http_proxy": proxy,
        "NO_PROXY": "localhost,127.0.0.1",
    }


GRANT_VAR = {AgentKind.STUB: "ANTHROPIC_AUTH_TOKEN", AgentKind.CLAUDE_CODE: "ANTHROPIC_AUTH_TOKEN",
             AgentKind.COPILOT: "COPILOT_PROVIDER_BEARER_TOKEN", AgentKind.CODEX: "GW_TOKEN", AgentKind.KIRO: None}


@pytest.mark.parametrize("kind", list(AgentKind))
def test_grant_reaches_the_agent_only_as_its_gateway_key(kind, monkeypatch):
    monkeypatch.setenv("AIDLC_GRANT", GRANT)
    a = adapter_class(kind)(ctx(kind))
    if kind is AgentKind.KIRO:
        a.api_key = "ksk_vendor"
    env = a.env()
    assert "AIDLC_GRANT" not in env
    assert [k for k, v in env.items() if GRANT in v] == ([GRANT_VAR[kind]] if GRANT_VAR[kind] else [])
    assert GRANT not in " ".join(a.argv())


def test_prompt_prefixes_history_briefs():
    history = (TurnBrief(turn_no=1, instruction="Add orders", summary="added orders.py"),)
    prompt = ctx(history=history, instruction="Now add tests").prompt
    assert prompt.index("Turn 1. Instruction: Add orders\nOutcome: added orders.py") < prompt.index("Now add tests")
    assert ctx(instruction="Now add tests").prompt.startswith("Now add tests")


# --------------------------------------------------------------------------- parsers and classification

CLAUDE_INIT = {"type": "system", "subtype": "init", "cwd": "/tmp/r", "session_id": "5f77", "tools": ["Bash", "Edit"],
               "model": "claude-sonnet-5-5", "permissionMode": "bypassPermissions"}
CLAUDE_TEXT = {"type": "assistant", "message": {"id": "msg_stub_1", "type": "message", "role": "assistant",
               "model": "claude-sonnet-5-5", "content": [
                   {"type": "text", "text": "Stub reply from aidlc llm-gateway (no provider key configured)."},
                   {"type": "tool_use", "id": "toolu_1", "name": "Edit", "input": {"file_path": "src/a.py"}}]}}


def claude_result(**over) -> dict:
    return {"type": "result", "subtype": "success", "stop_reason": "end_turn", "session_id": "5f77",
            "total_cost_usd": 0.00014, "usage": {"input_tokens": 3}, "is_error": False, "num_turns": 1,
            "result": "Stub reply", **over}


def test_claude_parser_maps_real_lines():
    a = ClaudeCli(ctx())
    events = feed(a, "not json", CLAUDE_INIT, CLAUDE_TEXT, claude_result())
    assert [t for t, _ in events] == ["agent.message", "agent.tool_use", "agent.usage"]
    assert events[1][1] == {"tool": "Edit", "id": "toolu_1", "input_summary": "src/a.py"}
    assert events[2][1]["cost_usd"] == 0.00014
    out = a.finish(0, "")
    assert (out.status, out.session_ref, out.summary, out.num_turns, out.cost_usd) == (
        "succeeded", "5f77", "Stub reply", 1, 0.00014)


@pytest.mark.parametrize(("result", "code", "status"), [
    (claude_result(is_error=True, api_error_status=500), 1, "infra"),  # measured: subtype stays "success"
    (claude_result(is_error=True, api_error_status=401), 1, "infra"),
    (claude_result(is_error=True, api_error_status=None, result="API Error: Connection error."), 1, "infra"),
    (claude_result(is_error=True, api_error_status=400, result="bad request"), 1, "agent_failed"),
    (claude_result(subtype="error_max_turns", is_error=True), 1, "capped"),
    (claude_result(subtype="error_max_budget_usd", is_error=True), 1, "capped"),
    (claude_result(), 1, "agent_failed"),
])
def test_claude_classification(result, code, status):
    a = ClaudeCli(ctx())
    feed(a, CLAUDE_INIT, result)
    assert a.finish(code, "").status == status


def test_claude_without_result_keeps_init_session():
    a = ClaudeCli(ctx())
    feed(a, CLAUDE_INIT)
    out = a.finish(1, "boom\n")
    assert (out.status, out.session_ref) == ("agent_failed", "5f77")
    assert "boom" in out.reason


def test_copilot_parser_and_classification():
    a = CopilotCli(ctx(AgentKind.COPILOT))
    events = feed(
        a,
        {"type": "assistant.message", "data": {"content": "Done.", "messageId": "m1", "model": "claude-sonnet-5-5"}},
        {"type": "tool.execution_start", "data": {"toolCallId": "t1", "toolName": "bash", "arguments": {"command": "ls"}}},
        {"type": "assistant.usage", "data": {"inputTokens": 5, "outputTokens": 2, "cost": 0, "model": "m"}},
        {"type": "assistant.turn_end", "data": {"turnId": "0"}},
        {"type": "result", "timestamp": "2026-10-25T00:00:00Z", "sessionId": "69c8", "exitCode": 0,
         "usage": {"premiumRequests": 0}},
    )
    assert [t for t, _ in events] == ["agent.message", "agent.tool_use", "agent.usage", "agent.usage"]
    assert events[1][1]["input_summary"] == "ls"
    out = a.finish(0, "")
    assert (out.status, out.session_ref, out.summary) == ("succeeded", "69c8", "Done.")

    failed = CopilotCli(ctx(AgentKind.COPILOT))
    feed(failed, {"type": "session.error", "data": {"errorType": "api", "message": "500", "statusCode": 500}},
         {"type": "result", "sessionId": "69c8", "exitCode": 1})
    assert failed.finish(1, "").status == "infra"
    unreachable = CopilotCli(ctx(AgentKind.COPILOT))  # measured with copilot 1.0.79 against a closed port
    feed(unreachable, {"type": "result", "sessionId": "0076", "exitCode": 1})
    assert unreachable.finish(1, "Could not connect to local model provider at http://127.0.0.1:9.").status == "infra"
    bad = CopilotCli(ctx(AgentKind.COPILOT))
    feed(bad, {"type": "result", "sessionId": "69c8", "exitCode": 1})
    assert bad.finish(1, "").status == "agent_failed"


def test_codex_parser_and_classification():
    a = CodexCli(ctx(AgentKind.CODEX))
    events = feed(
        a,
        {"type": "thread.started", "thread_id": "01a1"},
        {"type": "turn.started"},
        {"type": "item.completed", "item": {"id": "item_0", "type": "command_execution", "command": "ls",
                                            "aggregated_output": "", "exit_code": 0, "status": "completed"}},
        {"type": "item.completed", "item": {"id": "item_1", "type": "file_change",
                                            "changes": [{"path": "a.py", "kind": "add"}], "status": "completed"}},
        {"type": "item.completed", "item": {"id": "item_2", "type": "agent_message", "text": "Stub reply"}},
        {"type": "turn.completed", "usage": {"input_tokens": 10, "output_tokens": 3}},
    )
    assert [t for t, _ in events] == ["agent.tool_use", "agent.tool_use", "agent.message", "agent.usage"]
    out = a.finish(0, "")
    assert (out.status, out.session_ref, out.summary) == ("succeeded", "01a1", "Stub reply")

    overloaded = CodexCli(ctx(AgentKind.CODEX))
    feed(overloaded, {"type": "thread.started", "thread_id": "01a1"},
         {"type": "error", "message": "We're currently experiencing high demand"},
         {"type": "turn.failed", "error": {"message": "We're currently experiencing high demand"}})
    assert overloaded.finish(1, "").status == "infra"
    failed = CodexCli(ctx(AgentKind.CODEX))
    feed(failed, {"type": "turn.completed", "usage": {}}, {"type": "turn.failed", "error": {"message": "tool loop"}})
    assert failed.finish(1, "").status == "agent_failed"
    assert CodexCli(ctx(AgentKind.CODEX)).finish(0, "").status == "agent_failed"  # no turn.completed


def test_kiro_parser_is_tolerant():
    a = KiroCli(ctx(AgentKind.KIRO))
    events = feed(a, {"type": "assistant", "text": "hi", "session_id": "k9"}, {"type": "tool", "x": 1}, "[1,2]",
                  {"content": "  "})
    assert events == [("agent.message", {"text": "hi", "kiro_type": "assistant"})]
    assert a.finish(0, "").session_ref == "k9"
    assert a.finish(1, "auth failed").status == "agent_failed"


def mock_gateway(status: int, body: dict | None = None):
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/vendor-credentials/kiro"
        assert request.headers["authorization"] == f"Bearer {GRANT}"
        return httpx.Response(status, json=body or {})
    return httpx.MockTransport(handler)


@pytest.mark.parametrize(("status", "body", "key"), [
    (200, {"api_key": "ksk_x"}, "ksk_x"), (403, {}, None), (404, {}, None), (200, {}, None)])
async def test_kiro_key_fetch(status, body, key, monkeypatch, tmp_path):
    transport = mock_gateway(status, body)
    real = httpx.AsyncClient
    monkeypatch.setattr(adapters.httpx, "AsyncClient", lambda **kw: real(transport=transport, **kw))
    a = KiroCli(ctx(AgentKind.KIRO, home=tmp_path))
    if key is None:
        with pytest.raises(AgentInfra, match="kiro key unavailable"):
            await a.prepare()
    else:
        await a.prepare()
        assert a.env()["KIRO_API_KEY"] == key


async def test_drive_reports_infra_without_starting_kiro(monkeypatch, tmp_path):
    transport = mock_gateway(404)
    real = httpx.AsyncClient
    monkeypatch.setattr(adapters.httpx, "AsyncClient", lambda **kw: real(transport=transport, **kw))
    fake = tmp_path / "kiro-cli"
    fake.write_text(f"#!/bin/sh\ntouch {tmp_path}/ran\n")
    fake.chmod(0o755)
    a = KiroCli(ctx(AgentKind.KIRO, home=tmp_path, workspace=tmp_path, path=str(tmp_path)))
    out = await drive(a, lambda *_: None, 5, asyncio.Event())
    assert (out.status, out.reason) == ("infra", "kiro key unavailable (HTTP 404)")
    assert not (tmp_path / "ran").exists(), "a browser login never starts"


async def test_drive_reports_missing_cli_as_infra(tmp_path):
    out = await drive(ClaudeCli(ctx(workspace=tmp_path, path=str(tmp_path))), lambda *_: None, 5, asyncio.Event())
    assert (out.status, out.reason) == ("infra", "agent CLI not found: claude")


async def test_drive_reports_unreachable_gateway_as_infra_before_starting(tmp_path):
    a = StubCli(ctx(AgentKind.STUB, workspace=tmp_path, home=tmp_path, gateway_url="http://127.0.0.1:9"))
    out = await drive(a, lambda *_: None, 30, asyncio.Event())
    assert (out.status, out.reason) == ("infra", "gateway unreachable for 0s")
    assert not (tmp_path / "src").exists(), "the stub never ran"


class Scripted(ClaudeCli):
    """Replays fixed stdout lines through a real child, exercising the driver end to end."""

    script = ""

    async def prepare(self):
        pass

    def argv(self):
        return [sys.executable, "-c", self.script]


async def test_drive_streams_events_tagged_by_parser(tmp_path):
    lines = [CLAUDE_INIT, CLAUDE_TEXT, claude_result()]
    a = Scripted(ctx(workspace=tmp_path, home=tmp_path))
    a.script = "import json,sys\n" + "".join(f"print({json.dumps(json.dumps(x))})\n" for x in lines)
    seen = []
    out = await drive(a, lambda t, d: seen.append(t), 10, asyncio.Event())
    assert seen == ["agent.message", "agent.tool_use", "agent.usage"]
    assert out.status == "succeeded"


async def test_drive_soft_deadline_sigints_group_then_reports_timed_out(tmp_path):
    a = Scripted(ctx(workspace=tmp_path, home=tmp_path))
    a.script = f"import json,time\nprint(json.dumps({CLAUDE_INIT!r}), flush=True)\ntime.sleep(60)"
    out = await drive(a, lambda *_: None, 1, asyncio.Event())
    assert (out.status, out.session_ref) == ("timed_out", "5f77")


async def test_drive_sigkills_a_child_that_ignores_sigint(tmp_path, monkeypatch):
    from aidlc.runner import driver

    monkeypatch.setattr(driver, "KILL_GRACE_S", 0.3)
    a = Scripted(ctx(workspace=tmp_path, home=tmp_path))
    a.script = "import signal,time\nsignal.signal(signal.SIGINT, signal.SIG_IGN)\ntime.sleep(60)"
    stop = asyncio.Event()
    asyncio.get_running_loop().call_later(0.3, stop.set)
    out = await asyncio.wait_for(drive(a, lambda *_: None, 30, stop), 10)
    assert out.status == "interrupted"


# --------------------------------------------------------------------------- subscription argv, env and blockers

PROXY = "http://egress-proxy.aidlc-system:3128"
PROXY_ENV = {"HTTPS_PROXY": PROXY, "HTTP_PROXY": PROXY, "https_proxy": PROXY, "http_proxy": PROXY,
             "NO_PROXY": "localhost,127.0.0.1"}
BASE_ENV = {"PATH": "/usr/bin:/bin", "HOME": "/workspace/home", "LANG": "C.UTF-8"}


def test_claude_on_a_plan_drops_bare_budget_and_our_gateway():
    a = ClaudeCli(plan(max_turns=12))
    assert a.argv() == ["claude", "-p", a.ctx.prompt, "--permission-mode", "bypassPermissions",
                        "--permission-prompts", "none", "--output-format", "stream-json", "--verbose",
                        "--max-turns", "12"]
    assert a.env() == {**BASE_ENV, "CLAUDE_CONFIG_DIR": "/workspace/home/.claude", "IS_SANDBOX": "1",
                       "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", **PROXY_ENV}
    assert ClaudeCli(plan(model="claude-opus-5-5")).argv()[-4:] == ["--model", "claude-opus-5-5", "--max-turns", "40"]


@pytest.mark.parametrize("kind", [k for k in AgentKind if k is not AgentKind.KIRO])
def test_no_agent_on_a_plan_gets_the_grant_or_the_gateway(kind, monkeypatch):
    monkeypatch.setenv("AIDLC_GRANT", GRANT)
    a = adapter_class(kind)(plan(kind))
    blob = " ".join(a.argv()) + " " + json.dumps(a.env())
    assert GRANT not in blob and "llm-gateway" not in blob
    assert not {"ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "GW_TOKEN", "COPILOT_PROVIDER_BEARER_TOKEN"} & set(a.env())


def test_codex_on_a_plan_uses_its_own_login_file():
    a = CodexCli(plan(AgentKind.CODEX))
    assert a.argv() == ["codex", "exec", "--json", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check",
                        "-c", 'cli_auth_credentials_store="file"', "--", a.ctx.prompt]
    assert a.env() == {**BASE_ENV, "CODEX_HOME": "/workspace/home/.codex", **PROXY_ENV}


def test_copilot_on_a_plan_takes_the_owners_token_and_its_credit_cap():
    a = CopilotCli(plan(AgentKind.COPILOT, max_ai_credits=45, seat_env={"COPILOT_GITHUB_TOKEN": "github_pat_FAKE"}))
    assert a.argv() == ["copilot", "-p", a.ctx.prompt, "--allow-all", "--no-ask-user", "--output-format", "json",
                        "--no-auto-update", "-C", "/workspace/repo", "--max-ai-credits", "45"]
    assert a.env() == {**BASE_ENV, "COPILOT_AUTO_UPDATE": "false", "COPILOT_HOME": "/workspace/home/.copilot",
                       **PROXY_ENV, "COPILOT_GITHUB_TOKEN": "github_pat_FAKE"}


async def test_kiro_on_a_plan_takes_the_owners_key_without_asking_the_gateway(monkeypatch, tmp_path):
    def refuse(request: httpx.Request) -> httpx.Response:
        raise AssertionError("a plan never fetches a key from the gateway")
    real = httpx.AsyncClient
    monkeypatch.setattr(adapters.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(refuse), **kw))
    a = KiroCli(plan(AgentKind.KIRO, home=tmp_path, seat_env={"KIRO_API_KEY": "ksk_FAKE_owner"}))
    await a.prepare()
    assert a.env()["KIRO_API_KEY"] == "ksk_FAKE_owner"
    assert "ksk_FAKE_owner" not in os.environ.values()
    with pytest.raises(AgentInfra, match="nothing checked out"):
        await KiroCli(plan(AgentKind.KIRO, home=tmp_path)).prepare()


def test_stub_on_a_plan_names_its_credential_file_and_never_the_gateway():
    sealed = StubCli(plan(AgentKind.STUB)).argv()
    assert sealed[-4:] == ["--subscription", "sealed", "--credential", "/workspace/home/.stub/auth.json"]
    in_session = StubCli(plan(AgentKind.STUB, stub_in_session=True)).argv()
    assert in_session[-4:] == ["--subscription", "none", "--credential", "/workspace/home/.stub/credentials.json"]
    assert "--max-budget-usd" not in sealed


NOW = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(("kind", "status", "text", "want"), [
    (AgentKind.CLAUDE_CODE, 429, "You've hit your session limit · resets 4:33am (America/Sao_Paulo)",
     ("limit_reached", "session", datetime(2026, 10, 26, 7, 33, tzinfo=UTC))),
    (AgentKind.CLAUDE_CODE, 429, "You've hit your weekly limit", ("limit_reached", "weekly", None)),
    (AgentKind.CLAUDE_CODE, 401, "Failed to authenticate. API Error: 401 OAuth token has expired",
     ("credential_expired", None, None)),
    (AgentKind.CLAUDE_CODE, None, "Login expired · Please run /login", ("credential_expired", None, None)),
    (AgentKind.CLAUDE_CODE, None, "Authentication required", ("credential_expired", None, None)),  # claude-agent-acp 0.95.0
    (AgentKind.CLAUDE_CODE, 500, "API Error: 500", None),
    (AgentKind.CODEX, None, "You've hit your usage limit. Upgrade to Pro or try again later.",
     ("limit_reached", "unknown", None)),
    (AgentKind.CODEX, None, "unexpected status 401 Unauthorized", ("credential_expired", None, None)),
    (AgentKind.COPILOT, 402, "quota", ("limit_reached", "credits", None)),
    (AgentKind.COPILOT, 429, "rate_limit rate_limited You've hit your rate limit", ("limit_reached", "unknown", None)),
    (AgentKind.COPILOT, None, "token found but could not be validated", None),
    (AgentKind.KIRO, None, "ThrottlingException: MONTHLY_REQUEST_COUNT", ("limit_reached", "unknown", None)),
    (AgentKind.KIRO, None, "GetProfile failed: AccessDenied", ("not_entitled", None, None)),
])
def test_signals_classify_vendor_refusals(kind, status, text, want):
    b = SIGNALS[kind].classify(status, text, NOW)
    assert (b.kind, b.window, b.resets_at) == want if want else b is None


def test_claude_reset_rolls_to_tomorrow_and_reads_an_iso_time():
    b = SIGNALS[AgentKind.CLAUDE_CODE].classify(429, "hit your session limit · resets 11am", NOW)
    assert b.resets_at == datetime(2026, 10, 26, 11, 0, tzinfo=UTC)
    stub = SIGNALS[AgentKind.STUB].classify(429, "hit your session limit · resets 2026-10-25T12:00:05+00:00", NOW)
    assert stub.resets_at == datetime(2026, 10, 25, 12, 0, 5, tzinfo=UTC)


async def test_drive_reports_a_vendor_refusal_as_blocked_only_on_a_plan(tmp_path):
    limit = claude_result(is_error=True, api_error_status=429, result="You've hit your session limit · resets 4am")

    async def turn(context):
        a = Scripted(context)
        a.script = f"import json\nprint(json.dumps({CLAUDE_INIT!r}))\nprint(json.dumps({limit!r}))\nraise SystemExit(1)"
        return await drive(a, lambda *_: None, 10, asyncio.Event())

    blocked = await turn(plan(workspace=tmp_path, home=tmp_path))
    assert (blocked.status, blocked.reason, blocked.blocker.kind, blocked.blocker.window) == (
        "blocked", "limit_reached", "limit_reached", "session")
    assert blocked.blocker.resets_at is not None
    company = await turn(ctx(workspace=tmp_path, home=tmp_path))
    assert (company.status, company.blocker) == ("agent_failed", None)


def _stub_run(tmp_path: Path, mode: str, profile: str, credential: Path) -> dict:
    out = subprocess.run([sys.executable, "-m", "aidlc.runner.stub_cli", "-p", "go", "--stub-mode", mode, "--slug", "s",
                          "--turn", "1", "--subscription", profile, "--credential", str(credential)],
                         cwd=tmp_path, capture_output=True, text=True, check=False)
    return [json.loads(line) for line in out.stdout.splitlines()][-1]


def test_the_stub_vendor_clears_a_limit_after_it_resets_and_a_401_after_a_new_sign_in(tmp_path):
    from aidlc.runner import stub_cli

    home = tmp_path / "home"
    cred = home / ".stub" / "credentials.json"
    stub_cli.write_private(cred, json.dumps({"token": "sk-ant-oat-FAKE-1"}))
    first = _stub_run(tmp_path, "401", "none", cred)
    assert first["api_error_status"] == 401
    assert _stub_run(tmp_path, "401", "none", cred)["api_error_status"] == 401, "the same refused sign-in"
    stub_cli.write_private(cred, json.dumps({"token": "sk-ant-oat-FAKE-2"}))
    assert _stub_run(tmp_path, "401", "none", cred)["is_error"] is False, "a new sign-in clears it"
    assert "sk-ant-oat-FAKE" not in (cred.parent / "vendor.json").read_text()

    limited = _stub_run(tmp_path, "limit", "none", cred)
    resets = limited["result"].rsplit(" ", 1)[1]
    assert limited["api_error_status"] == 429
    again = _stub_run(tmp_path, "limit", "none", cred)
    if again["is_error"]:
        assert again["result"].endswith(resets), "the same window until it resets"
    deadline = datetime.fromisoformat(resets).timestamp() + 1
    while time.time() < deadline:
        time.sleep(0.2)
    assert _stub_run(tmp_path, "limit", "none", cred)["is_error"] is False, "the turn runs once the limit reset"
