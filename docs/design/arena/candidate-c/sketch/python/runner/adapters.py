"""Agent adapters. Stub is the PoC default; Claude is enabled by the LLM gateway holding a Secret."""
from __future__ import annotations

from pathlib import Path

from aidlc_dispatch.contracts import StubBehavior, TaskInput

from .runner import AgentOutcome, Emit


class StubAdapter:
    """Deterministic, offline, no key. Same input => same files => same commit sha (see runner epoch rule).

    mode=ok   : write stub/<task_id>.md containing sha256(instruction) and one generated file per context path
    mode=fail : emit agent.error, return failed (runner exits 64 => Job FailJob, no infra retry)
    mode=hang : sleep forever (cancel/timeout checks); honours sleep_seconds first when mode=ok for slow runs
    """

    def __init__(self, behavior: StubBehavior | None) -> None:
        self.behavior = behavior or StubBehavior()

    def run(self, workdir: Path, inp: TaskInput, emit: Emit) -> AgentOutcome:
        raise NotImplementedError


class ClaudeAdapter:
    """Claude Agent SDK `query()` with: setting_sources=[] (ignore repo .claude/), permission_mode='dontAsk',
    allowed/disallowed tools (git push, curl, WebFetch denied), max_turns/max_budget_usd from Limits,
    env={ANTHROPIC_BASE_URL: llm_base_url, ANTHROPIC_API_KEY: <task token>}. The gateway swaps the token for the
    real key, so the pod never holds one. ResultMessage.subtype error_max_* => status 'capped'."""

    def run(self, workdir: Path, inp: TaskInput, emit: Emit) -> AgentOutcome:
        raise NotImplementedError
