import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from aidlc.contracts import (
    AGENTS,
    LIVE_CAPS,
    AgentKind,
    AgentSpec,
    AuthMode,
    LiveCaps,
    TurnBrief,
)
from aidlc.runner import stub_cli
from aidlc.runner.daemon import prompt_text
from aidlc.runner.signals import SIGNALS


def test_registry_matches_agent_kinds():
    assert set(AGENTS) == set(AgentKind)


def test_live_caps_cover_every_agent_kind():
    assert set(LIVE_CAPS) == set(AgentKind)
    assert all({"auto", "ask"} <= caps.modes for caps in LIVE_CAPS.values()), "batch runs auto, interactive starts in ask"
    with pytest.raises(ValueError):
        LiveCaps(modes=frozenset({"ask"}), steer=False, model_switch=False, questions=False, diffs=False, usage=False,
                 reload=False, deny_reason="none")


def test_a_real_agent_runs_only_on_its_owners_plan_and_the_stub_needs_none():
    assert AgentSpec().auth is AuthMode.NONE
    assert AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION).subscription is not None
    for kind in set(AgentKind) - {AgentKind.STUB}:
        assert AgentSpec(kind=kind).auth is AuthMode.SUBSCRIPTION, kind
        assert AgentSpec.model_validate_json(json.dumps({"kind": kind.value})).auth is AuthMode.SUBSCRIPTION, kind
        with pytest.raises(ValueError, match="own plan"):
            AgentSpec(kind=kind, auth=AuthMode.NONE)


def test_prompt_prefixes_history_briefs():
    history = (TurnBrief(turn_no=1, instruction="Add orders", summary="added orders.py"),)
    prompt = prompt_text("Now add tests", history)
    assert prompt.index("Turn 1. Instruction: Add orders\nOutcome: added orders.py") < prompt.index("Now add tests")
    assert prompt_text("Now add tests", ()).startswith("Now add tests")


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


def _stub_run(mode: str, profile: str, credential: Path) -> dict:
    """What the stub's vendor answers a turn: its refusal, or a success."""
    args = argparse.Namespace(credential=str(credential), subscription=profile, slug="s", turn=1, stub_mode=mode)
    return stub_cli.vendor_refusal(args, "sid") or {"is_error": False}


def test_the_stub_vendor_clears_a_limit_after_it_resets_and_a_401_after_a_new_sign_in(tmp_path):
    home = tmp_path / "home"
    cred = home / ".stub" / "credentials.json"
    stub_cli.write_private(cred, json.dumps({"token": "sk-ant-oat-FAKE-1"}))
    first = _stub_run("401", "none", cred)
    assert first["api_error_status"] == 401
    assert _stub_run("401", "none", cred)["api_error_status"] == 401, "the same refused sign-in"
    stub_cli.write_private(cred, json.dumps({"token": "sk-ant-oat-FAKE-2"}))
    assert _stub_run("401", "none", cred)["is_error"] is False, "a new sign-in clears it"
    assert "sk-ant-oat-FAKE" not in (cred.parent / "vendor.json").read_text()

    limited = _stub_run("limit", "none", cred)
    resets = limited["result"].rsplit(" ", 1)[1]
    assert limited["api_error_status"] == 429
    again = _stub_run("limit", "none", cred)
    if again["is_error"]:
        assert again["result"].endswith(resets), "the same window until it resets"
    deadline = datetime.fromisoformat(resets).timestamp() + 1
    while time.time() < deadline:
        time.sleep(0.2)
    assert _stub_run("limit", "none", cred)["is_error"] is False, "the turn runs once the limit reset"
