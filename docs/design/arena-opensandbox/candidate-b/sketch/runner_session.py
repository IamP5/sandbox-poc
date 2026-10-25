"""`python -m aidlc.runner session`: the long-lived runner. Replaces runner/main.py's single-attempt `attempt()`.

It is a loop around the same pieces as today (clone, task files, agent subprocess, patch, verify, report). New is
only that a turn is a unit it repeats, and that it PULLS: its one credential is the grant, its one conversation is
with ingest. No exit code, no termination message: a turn finished when its report was accepted; the session
ended when ingest said `drain` and the runner said `bye`.

State that must survive between turns lives on the sandbox disk (workspace and $HOME are emptyDir), and is
disposable by design: a new sandbox gen rebuilds the workspace from the last published commit and starts the agent
without a session id, with the history preamble. Hand edits since the last checkpoint are the only thing lost.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import httpx

from aidlc.agents import AgentProfile, AgentResult, HistoryItem, Parsed, TurnContext
from aidlc.contracts import Directive, Drain, Idle, Interrupt, RunTurn, SessionInput, TurnReport

SYNC_EVERY_S = 5  # heartbeat and interrupt delivery while a turn runs


class SessionRunner:
    def __init__(self, env: dict[str, str], http: httpx.AsyncClient) -> None:
        """env: AIDLC_TASK_ID, AIDLC_GEN, AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL, optional AIDLC_OWN_KEY.
        The grant and own key are read once, then removed from os.environ so the agent's scrubbed env and any child
        shell cannot inherit them by accident."""
        raise NotImplementedError

    async def run(self) -> int:
        """
        flock /workspace/.aidlc/runner.lock or exit 0                   # StartRunner is idempotent
        input = GET .../input                                           # spec, context files, last_published_sha
        ensure_workspace(input)                                         # clone base_ref, or fetch+checkout last_published_sha
        emit runner.started
        while True:
            d = POST .../sync {running_turn: None, wait_s: 25}          # long poll; wakes on NOTIFY turn_ready
            match d:
                RunTurn:   await self.run_turn(d)
                Drain:     await self.drain(); return 0
                Idle:      continue
        Any exception that is not a turn failure: emit runner.error, return 1 (the control plane sees a stale runner)."""
        raise NotImplementedError

    async def run_turn(self, turn: RunTurn) -> None:
        """
        emit turn.started
        profile = AGENTS[input.agent.kind]
        ctx = TurnContext(prompt=compose_prompt(turn.turn_no, turn.instruction, resume_id, turn.history if no resume_id),
                          resume_id=local_state.agent_session_id (None on a fresh sandbox), own_key=..., ...)
        inv = profile.build(ctx)
        proc = spawn(inv.argv, env=scrubbed_base_env | inv.env, stdin=inv.stdin or DEVNULL, cwd=workspace, new session)
        async for line in proc.stdout:                       # profile.parse_line: events -> sink, session_id -> local state
        concurrently every SYNC_EVERY_S: d = POST .../sync {running_turn: n}
            Interrupt -> kill process group, status 'interrupted', reason 'user' or 'overdue'
        soft deadline (turn.timeout_s) -> kill process group, status 'interrupted', reason 'timeout'
        result = profile.finish(proc.returncode, last_result)
        patch = git add -A; git diff --binary --cached <base_sha> -- . ':(exclude).aidlc'   # CUMULATIVE, snapshot before verify
        if result.status == 'succeeded': verification = run verify_commands; failure -> 'agent_failed'
        PUT .../turns/{n}/report TurnReport(...)             # retried until accepted; 409 means a newer gen owns the turn: exit
        emit turn.finished
        An infra problem (clone failed, gateway unreachable for gateway_wait_s) is NOT a turn result: the runner emits
        runner.error and exits 1 without a report. Presence goes stale, decide classifies RUNNER_LOST, and the next
        sandbox gen re-runs the unreported turn. 'Retry infra failures only' holds with no special case."""
        raise NotImplementedError

    async def drain(self) -> None:
        """
        patch = snapshot as in run_turn
        if patch differs from the last reported patch (sha256): POST .../checkpoint   # hand edits, once per gen
        POST .../bye
        then return; run() exits 0 and the control plane stops the sandbox."""
        raise NotImplementedError
