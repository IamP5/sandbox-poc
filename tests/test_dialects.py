"""Each vendor Dialect and LIVE_CAPS row against what its pinned ACP agent answered in the agent image.

The fixtures are real answers, captured by scripts/capture_acp.sh: the adapter launched as its Dialect launches it,
against the canned llm-gateway, one turn that runs the agent's own shell tool behind a permission request, a steer
sent while that request waits, then a model switch and one more turn.
"""
import asyncio
import json
import os
import time
from dataclasses import replace
from pathlib import Path

import pytest

from aidlc.contracts import LIVE_CAPS, AgentKind, LiveSettings, RunnerInput
from aidlc.grant import AttemptGrant, new_keypair, sign
from aidlc.runner.acp import AcpDriver, Rpc, RpcError
from aidlc.runner.adapters import AgentInfra
from aidlc.runner.dialects import DIALECTS, SessionContext

FIXTURES = Path(__file__).parent / "fixtures" / "acp"
VENDORS = [AgentKind.CLAUDE_CODE, AgentKind.CODEX, AgentKind.COPILOT, AgentKind.KIRO]
PRIV, _ = new_keypair()


def fixture(kind: AgentKind) -> dict:
    return json.loads((FIXTURES / f"{kind.value}.json").read_text())


def result(record: dict, key: str) -> dict | None:
    """The call's result, or None when it failed or never ran."""
    answer = record.get(key)
    return answer.get("result") if isinstance(answer, dict) else None


def updates(record: dict, start: int = 0) -> list[dict]:
    return [m["params"]["update"] for m in record["messages"][start:] if m.get("method") == "session/update"]


def ctx_for(kind: AgentKind, tmp_path: Path, gateway: str = "http://gw:8080", **agent) -> SessionContext:
    inp = RunnerInput(task_id="t1", attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": kind, **agent})
    return SessionContext(inp=inp, workspace=tmp_path / "ws", home=tmp_path / "home", grant="GRANT", gateway_url=gateway,
                          path="/usr/local/bin:/usr/bin:/bin")


@pytest.mark.parametrize("kind", VENDORS)
def test_the_fixture_was_captured_from_the_dialect_as_it_launches_today(kind, tmp_path):
    record = fixture(kind)
    assert record["argv"] == DIALECTS[kind].argv(ctx_for(kind, tmp_path))
    assert result(record, "initialize")["protocolVersion"] == 1


@pytest.mark.parametrize("kind", VENDORS)
def test_every_native_mode_is_one_the_agent_offers(kind):
    record, d = fixture(kind), DIALECTS[kind]
    session = result(record, "session_new")
    options = {o["id"]: {v["value"] for v in o.get("options", [])} for o in session.get("configOptions") or []}
    offered = ({m["id"] for m in session["modes"]["availableModes"]} if d.mode_via == "set_mode"
               else options[d.mode_config_id])
    assert set(d.native_mode.values()) <= offered
    assert set(d.native_mode) == LIVE_CAPS[kind].modes
    for extras in d.mode_extras.values():
        for option_id, value in extras.items():
            assert value in options[option_id]
    assert result(record, "set_mode") is not None, record["set_mode"]


@pytest.mark.parametrize("kind", VENDORS)
def test_caps_match_what_the_agent_advertised_and_did(kind):
    record, d, caps = fixture(kind), DIALECTS[kind], LIVE_CAPS[kind]
    init = result(record, "initialize")
    assert caps.reload == bool(init["agentCapabilities"].get("loadSession"))
    assert caps.steer == bool((init.get("_meta") or {}).get("steering", {}).get("supported")) == (d.steer_method is not None)
    if caps.steer:
        assert result(record, "steer") is not None, record["steer"]
    assert caps.model_switch == (result(record, "set_model") is not None) == (d.model_config_id is not None)
    if caps.usage:
        assert any(u["sessionUpdate"] == "usage_update" for u in updates(record))
    assert not {m["id"] for m in init["authMethods"]} & set(d.hide_auth_methods)


@pytest.mark.parametrize("kind", [k for k in VENDORS if DIALECTS[k].verified])
def test_a_verified_agent_streamed_text_and_asked_before_its_shell_ran(kind):
    record = fixture(kind)
    assert result(record, "prompt")["stopReason"] == "end_turn"
    asks = [m for m in record["messages"] if m.get("method") == "session/request_permission"]
    assert asks and {"allow_once", "reject_once"} <= {o["kind"] for o in asks[0]["params"]["options"]}
    assert asks[0]["params"]["toolCall"]["kind"] == "execute"
    texts = [u["content"]["text"] for u in updates(record) if u["sessionUpdate"] == "agent_message_chunk"]
    assert any("Stub reply from aidlc llm-gateway" in t for t in texts)
    assert result(record, "prompt_after_model") is not None


def test_only_kiro_is_unverified_and_its_turn_failed_on_the_fake_key():
    assert [k for k, d in DIALECTS.items() if not d.verified] == [AgentKind.KIRO]
    error = fixture(AgentKind.KIRO)["prompt"]["error"]
    assert "bearer token included in the request is invalid" in error["data"]


def test_a_model_switch_changes_the_model_of_the_next_turn():
    claude = fixture(AgentKind.CLAUDE_CODE)
    after = updates(claude, claude["model_prompt_from"])
    assert {u["_meta"]["_claude/model"] for u in after if u["sessionUpdate"] == "usage_update"} == {"claude-opus-5-5"}
    codex = result(fixture(AgentKind.CODEX), "prompt_after_model")
    assert codex["_meta"]["quota"]["model_usage"][0]["model"] == "gpt-5.5"
    copilot = fixture(AgentKind.COPILOT)
    after = updates(copilot, copilot["model_prompt_from"])
    assert {u["_meta"]["copilot"]["model"] for u in after if u["sessionUpdate"] == "usage_update"} == {"claude-opus-5-5"}


# --------------------------------------------------------------------------- launch: argv, env, files


def test_claude_runs_the_pinned_cli_through_the_gateway_without_the_claude_ai_login(tmp_path):
    ctx = ctx_for(AgentKind.CLAUDE_CODE, tmp_path)
    d = DIALECTS[AgentKind.CLAUDE_CODE]
    env = d.env(ctx)
    assert d.argv(ctx) == ["claude-agent-acp", "--hide-claude-auth"]
    assert env["ANTHROPIC_BASE_URL"] == "http://gw:8080" and env["ANTHROPIC_AUTH_TOKEN"] == "GRANT"
    assert env["CLAUDE_AGENT_ACP_PROTOCOL"] == "v1" and env["IS_SANDBOX"] == "1"
    assert env["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"] == "1"
    assert env["CLAUDE_CODE_EXECUTABLE"].endswith("claude")


def test_subscription_claude_never_reaches_the_live_path():
    from aidlc.contracts import AgentSpec
    spec = AgentSpec(kind=AgentKind.CLAUDE_CODE, auth="subscription")
    assert spec.live_caps is None and not LIVE_CAPS[AgentKind.CLAUDE_CODE].subscription


async def test_codex_gets_the_gateway_as_its_provider_in_its_own_config(tmp_path):
    ctx = ctx_for(AgentKind.CODEX, tmp_path)
    d = DIALECTS[AgentKind.CODEX]
    assert await d.prepare(ctx) == {}
    config = (tmp_path / "home" / ".codex" / "config.toml").read_text()
    assert 'model_provider = "aidlc"' in config and 'base_url = "http://gw:8080/v1"' in config
    assert 'env_key = "GW_TOKEN"' in config and 'wire_api = "responses"' in config
    env = d.env(ctx)
    assert env["GW_TOKEN"] == "GRANT" and env["CODEX_HOME"] == str(tmp_path / "home" / ".codex")
    assert env["CODEX_PATH"].endswith("codex") and env["NO_BROWSER"] == "1"


async def test_codex_on_a_plan_signs_in_from_its_auth_file_and_has_no_gateway(tmp_path):
    ctx = ctx_for(AgentKind.CODEX, tmp_path, auth="subscription")
    d = DIALECTS[AgentKind.CODEX]
    await d.prepare(ctx)
    assert (tmp_path / "home" / ".codex" / "config.toml").read_text() == 'cli_auth_credentials_store = "file"\n'
    assert "GW_TOKEN" not in d.env(ctx)


def test_copilot_runs_the_shim_with_byok_to_the_gateway(tmp_path):
    ctx = ctx_for(AgentKind.COPILOT, tmp_path, gateway="http://gw:8080/v1")
    d = DIALECTS[AgentKind.COPILOT]
    env = d.env(ctx)
    assert d.argv(ctx) == ["node", "/opt/aidlc/copilot-acp/index.js"]
    assert env["COPILOT_PROVIDER_BASE_URL"] == "http://gw:8080" and env["COPILOT_PROVIDER_TYPE"] == "anthropic"
    assert env["COPILOT_PROVIDER_BEARER_TOKEN"] == "GRANT" and env["COPILOT_OFFLINE"] == "true"
    assert env["COPILOT_CLI_PATH"].endswith("copilot")


async def test_kiro_fetches_the_company_key_with_the_grant(tmp_path, monkeypatch):
    seen = {}

    async def fetch(gateway: str, grant: str, wait_s: float) -> str:
        seen.update(gateway=gateway, grant=grant)
        return "ksk_company"

    monkeypatch.setattr("aidlc.runner.dialects.fetch_kiro_key", fetch)
    ctx = ctx_for(AgentKind.KIRO, tmp_path)
    assert await DIALECTS[AgentKind.KIRO].prepare(ctx) == {"KIRO_API_KEY": "ksk_company"}
    assert seen == {"gateway": "http://gw:8080", "grant": "GRANT"}
    assert (tmp_path / "home" / ".kiro").is_dir()


async def test_kiro_on_a_plan_needs_the_owners_key_and_never_asks_the_gateway(tmp_path):
    ctx = ctx_for(AgentKind.KIRO, tmp_path, auth="subscription")
    with pytest.raises(AgentInfra, match="nothing checked out"):
        await DIALECTS[AgentKind.KIRO].prepare(ctx)
    assert await DIALECTS[AgentKind.KIRO].prepare(replace(ctx, seat_env={"KIRO_API_KEY": "ksk_owner"})) == {}


# --------------------------------------------------------------------------- failures


@pytest.mark.parametrize("kind, text, status, want", [
    (AgentKind.CLAUDE_CODE, "API Error: 500", 500, "infra"),
    (AgentKind.CLAUDE_CODE, "Connection error.", None, "infra"),
    (AgentKind.CLAUDE_CODE, "the model refused", None, "agent_failed"),
    (AgentKind.CODEX, "We're currently experiencing high demand", None, "infra"),
    (AgentKind.CODEX, "stream disconnected before completion", None, "infra"),
    (AgentKind.CODEX, "the patch did not apply", None, "agent_failed"),
    (AgentKind.COPILOT, "Could not connect to model provider", None, "infra"),
    (AgentKind.COPILOT, "provider error", 401, "infra"),
    (AgentKind.COPILOT, "tool failed", None, "agent_failed"),
    (AgentKind.KIRO, "Internal error: Encountered an error in the response stream", None, "agent_failed"),
])
def test_a_failed_prompt_classifies_as_that_vendors_cli_adapter_does(kind, text, status, want, tmp_path):
    assert DIALECTS[kind].classify(text, status, "", ctx_for(kind, tmp_path))[0] == want


async def test_an_error_whose_data_is_text_keeps_that_text_in_its_message():
    proc = await asyncio.create_subprocess_exec("cat", stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)

    async def no_request(method: str, params: dict) -> None:
        return None

    rpc = Rpc(proc, no_request, lambda m, p: None, lambda: "")
    try:
        future = await rpc.request("x", {})
        rpc._dispatch({"jsonrpc": "2.0", "id": 1, "error": {"code": -32603, "message": "Internal error",
                                                             "data": "The bearer token is invalid."}})
        with pytest.raises(RpcError, match="Internal error: The bearer token is invalid."):
            await future
    finally:
        rpc.close()
        proc.kill()
        await proc.wait()


# --------------------------------------------------------------------------- mode extras, against the stub agent


async def test_a_mode_sets_its_extra_config_options_with_it(tmp_path):
    grant = sign(AttemptGrant(task_id="t1", attempt_no=1, sandbox_id="s", tenant="a", agent=AgentKind.STUB,
                              max_budget_usd=1, exp=int(time.time()) + 600), PRIV)
    inp = RunnerInput(task_id="t1", attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": "stub"})
    (tmp_path / "ws").mkdir()
    ctx = SessionContext(inp=inp, workspace=tmp_path / "ws", home=tmp_path / "home", grant=grant,
                         gateway_url="http://127.0.0.1:9", path=os.environ["PATH"], gateway_wait_s=0)
    dialect = replace(DIALECTS[AgentKind.STUB], mode_extras={"plan": {"model": "claude-opus-5-5"}})
    driver = AcpDriver(dialect, ctx, lambda u: None, lambda r: None)
    await driver._spawn()
    try:
        await driver._new_session()
        assert (await driver.configure(LiveSettings(mode="plan"))).applied
        assert driver._config["model"]["currentValue"] == "claude-opus-5-5"
    finally:
        await driver.close()
