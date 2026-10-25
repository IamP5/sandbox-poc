"""agent-runner: the sandbox entrypoint. PID 1 is tini; this is its child.

  read /etc/aidlc/task.json (RunnerInput) and /etc/aidlc/grant
  -> clone repo through GATEWAY_URL/git (depth 50, base_ref) into /workspace/repo
  -> checkout -B aidlc/<task_id> (fresh from base every attempt: attempts are independent)
  -> agent adapter runs until done | caps | soft deadline | SIGTERM
  -> verify commands (if any)
  -> commit; push --force-with-lease to refs/heads/aidlc/<task_id> through the gateway
  -> PUT report to INGEST_URL; write OutcomeDigest to $AIDLC_DIGEST_PATH; exit with ExitCode

The model process never holds a push-capable credential: the agent adapter runs with
`Bash(git push *)` disallowed, and the runner (not the agent) pushes after the agent exits.
The grant can push, so prod hardening moves the push to a separate container or the
gateway itself (open question in DESIGN.md).

Events: an EventSink buffers RunnerEvents (seq gapless from 0), flushes every 1 s or 200
events, retries with backoff, never blocks the agent; on exit, flush with a 10 s cap.

SIGTERM (cancel / hard deadline / eviction): stop the agent, do NOT push, write digest
status=interrupted exit 143, best-effort flush, exit within terminationGracePeriodSeconds.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Awaitable, Callable, Protocol

from contract.runner_contract import AgentKind, ExitCode, OutcomeDigest, RunnerEvent, RunnerInput

DIGEST_PATH = Path(os.environ.get("AIDLC_DIGEST_PATH", "/dev/termination-log"))

Emit = Callable[[str, dict], Awaitable[None]]


class AgentResult(Protocol):
    status: str               # succeeded | agent_failed | capped
    summary: str
    num_turns: int | None
    cost_usd_estimate: float | None


class AgentAdapter(Protocol):
    async def run(self, workdir: Path, task: RunnerInput, emit: Emit) -> AgentResult: ...


class StubAgent:
    """Deterministic, no network beyond git. Behaviour from directives in the instruction:
      [stub:sleep=N]   sleep N seconds, emitting a heartbeat event every 5 s
      [stub:fail]      exit AGENT_FAILED        [stub:capped]  exit CAPPED
      [stub:infra]     exit INFRA (tests auto-retry)
      [stub:oom]       allocate until OOMKilled
      [stub:ignore-term] ignore SIGTERM (tests grace-period kill)
    Default: write STUB_CHANGES.md containing sha256(instruction) + context file list, commit."""
    async def run(self, workdir: Path, task: RunnerInput, emit: Emit) -> AgentResult:
        raise NotImplementedError


class ClaudeCodeAgent:
    """claude_agent_sdk.query(prompt=TASK.md, options=ClaudeAgentOptions(
         cwd=workdir, setting_sources=[], permission_mode="dontAsk",
         allowed_tools=task.agent.allowed_tools, disallowed_tools=["Bash(git push *)", "WebFetch"],
         max_turns=task.agent.max_turns, max_budget_usd=task.agent.max_budget_usd,
         model=task.agent.model, env={"ANTHROPIC_BASE_URL": f"{GATEWAY_URL}/llm",
                                      "ANTHROPIC_API_KEY": <grant>}))
       Maps SDK messages -> RunnerEvents; ResultMessage subtype error_max_turns /
       error_max_budget_usd -> capped."""
    async def run(self, workdir: Path, task: RunnerInput, emit: Emit) -> AgentResult:
        raise NotImplementedError


ADAPTERS: dict[AgentKind, type] = {AgentKind.STUB: StubAgent, AgentKind.CLAUDE_CODE: ClaudeCodeAgent}


def write_digest(d: OutcomeDigest) -> None:
    """Assert len(json) <= 4096, truncating `reason` if needed. Write once, fsync."""
    raise NotImplementedError


def main() -> int:
    """Returns the ExitCode. Any uncaught exception -> digest(status=infra, reason=repr(e)[:512]), exit 4."""
    raise NotImplementedError
