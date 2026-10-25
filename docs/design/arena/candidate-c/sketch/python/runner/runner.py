"""agent-runner: PID 1 of the sandbox container. Trusted wrapper around an untrusted agent subprocess.

Contract: read /input/task.json -> (clone, context, agent, verify, push) -> write ResultEnvelope to
/dev/termination-log -> exit with EXIT_*. Every step is safe to re-run in a fresh pod (infra retry):
  - branch = task-derived and exclusively ours => `git push --force-with-lease` is the only push form
  - stub commits use created_epoch for author/committer dates => identical tree => identical head_sha
  - the result is a function of the final repo state, not of how many pods it took
Anything the agent subprocess must not see (task token) is removed from its env and never written to disk;
the push happens here, after the agent exits (the model process never holds write credentials).
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Protocol

from aidlc_dispatch.contracts import (EXIT_CAPPED, EXIT_OK, EXIT_TASK_FAILED, ResultEnvelope, TaskInput)

INPUT = Path("/input/task.json")
WORKSPACE = Path("/workspace")
TERMINATION_LOG = Path("/dev/termination-log")

Emit = Callable[[str, dict], None]  # writes one NDJSON event line to stdout: {"v":1,"seq":n,"type":...,"data":...}


@dataclass(frozen=True)
class AgentOutcome:
    status: str                # "succeeded" | "failed" | "capped"
    summary: str
    turns: int | None = None
    cost_usd: float | None = None
    error: str | None = None


class AgentAdapter(Protocol):
    """Vendor seam inside the sandbox (Claude Agent SDK today; Codex `exec` later). Normalises to Emit()."""

    def run(self, workdir: Path, inp: TaskInput, emit: Emit) -> AgentOutcome: ...


def make_adapter(inp: TaskInput) -> AgentAdapter:
    raise NotImplementedError  # TODO: STUB -> StubAdapter(inp.stub); CLAUDE -> ClaudeAdapter (see adapters.py)


def main() -> int:
    """Returns the process exit code. Never raises: any exception becomes a failed ResultEnvelope."""
    raise NotImplementedError
    # TODO pseudocode:
    #   inp = TaskInput.model_validate_json(INPUT.read_text())
    #   emit("runner.started", {})
    #   try:
    #       git_clone(inp.git_remote, inp.repo.base_branch, WORKSPACE, token=inp.token)        # token via GIT_ASKPASS file in tmpfs
    #       base_sha = git_rev_parse("HEAD")
    #       write_context(WORKSPACE / ".aidlc-context", inp.context)                             # git-ignored, read-only to agent
    #       write_task_md(WORKSPACE / "TASK.md", inp)
    #       outcome = make_adapter(inp).run(WORKSPACE, inp, emit)                                # env scrubbed: no token
    #       verify = run_verify(inp.verify) if outcome.status == "succeeded" else None
    #       if outcome.status == "succeeded" and verify and not verify.passed: outcome = failed("verification failed")
    #       head_sha = git_commit_all(msg=f"aidlc: {inp.task_id}", epoch=inp.created_epoch)      # no-op commit if tree unchanged
    #       git_push(inp.work_branch, force_with_lease=True)                                     # only ref the token allows
    #   except Exception as e:
    #       result = ResultEnvelope(status="failed", error=repr(e))
    #   TERMINATION_LOG.write_text(result.to_termination_message())
    #   return {"succeeded": EXIT_OK, "capped": EXIT_CAPPED}.get(result.status, EXIT_TASK_FAILED)
    # NOTE: SIGTERM (cancel/timeout destroy) => exit 143 without a result; the reconciler never reads it because
    #       it has already decided cancel/timeout. Do NOT push on SIGTERM.
