"""Runner daemon (candidate A): one per attempt, started once by the reconciler through execd.

  python -m aidlc.runner daemon      env: AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL, HOME, WORKSPACE[, HTTPS_PROXY]

Life:
  1. flock /workspace/.aidlc/runner.lock (non-blocking). Held -> exit DUPLICATE (a re-sent StartRunner).
  2. GET input. Start the inbox poller (heartbeat) at once with ready=0, so a slow clone is not "stale".
  3. Clone repo at input.start_sha or repo.base_ref; write .aidlc/TASK context; ready=1.
  4. Loop on directives:
       RunTurn   -> run the agent's turn (adapter), make the cumulative patch, verify if succeeded, PUT turn report.
                    While it runs, the poller keeps polling; an Interrupt for this turn cancels it.
       Interrupt -> cancel the running turn: SIGINT the CLI process group, 10 s, SIGKILL; report 'interrupted'
                    with the partial patch.
       Close     -> snapshot (cumulative patch, which includes any human terminal edits), PUT FinalReport
                    (digest closed), exit OK.
       Wait      -> poll again.
  5. SIGTERM (sandbox deleted) -> best effort FinalReport (digest interrupted) within 5 s, exit 143.
  Ingest unreachable past the retry budget, or a turn reported 'infra' -> FinalReport (digest infra), exit INFRA.

Unchanged from the Job runner: git helpers, make_patch, verify, EventSink, Ingest retry, GIT_EXCLUDES.
Removed: /etc/aidlc Secret input, termination log, the single-shot attempt().
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from aidlc.contracts import FinalReport, RunnerInput, RunTurn, TurnReport


@dataclass
class SessionState:
    """In-memory and mirrored to $HOME/.aidlc/state.json, which survives a daemon restart in the same sandbox
    (execd restarts are not expected, but the file makes a re-start idempotent)."""

    base_sha: str | None = None
    last_reported_turn: int = 0  # the inbox cursor
    agent_session_ref: str | None = None  # native resume id from the previous turn


class TurnRunner:
    """Runs one RunTurn with the registered adapter. Stateless apart from SessionState."""

    async def run(self, inp: RunnerInput, turn: RunTurn, state: SessionState) -> TurnReport:
        """
        adapter = import_adapter(AGENTS[inp.agent.kind].adapter)
        ctx = TurnContext(inp, turn, workspace, home, grant, gateway_url, resume=state.agent_session_ref,
                          prompt=compose_prompt(turn), deadline=turn.timeout_s)
        outcome = await drive_cli(adapter, ctx, emit)        # see adapters.py; honours cancel (Interrupt)
        patch = make_patch(base_sha)                         # cumulative, before verify
        if outcome.status == succeeded and inp.verify_commands: verification = verify(); failed -> agent_failed
        state.agent_session_ref = outcome.session_ref or state.agent_session_ref
        return TurnReport(turn_no, status, patch, summary, verification_passed, agent_session_ref, usage...)
        """
        raise NotImplementedError


def compose_prompt(turn: RunTurn) -> str:
    """Turn 1 / resumable: points at .aidlc/TASK.md plus the instruction. Cold start of attempt n>1: also the
    briefs of earlier turns ("Turn 2 (alice): ... -> summary"), because the native session died with the sandbox."""
    raise NotImplementedError


async def daemon(workspace: Path, home: Path) -> int:
    raise NotImplementedError


async def final_report(state: SessionState, status: str, reason: str) -> FinalReport:
    raise NotImplementedError
