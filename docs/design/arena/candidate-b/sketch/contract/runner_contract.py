"""The portable contract between the control plane and the sandbox.

This module is the ONLY thing the runner image and the control plane share.
It is also the seam that makes a managed provider (E2B, AgentCore, ...) a drop-in:
any backend that can start the runner image with these three inputs gets the
same behaviour.

Inputs to the sandbox (all delivered as files under /etc/aidlc/, from one
per-attempt Secret on k8s, or as env/files on another provider):
  - task.json   : RunnerInput
  - grant       : opaque signed AttemptGrant (the ONLY credential in the sandbox)
  - endpoints   : GATEWAY_URL, INGEST_URL (env)

Outputs from the sandbox:
  1. git branch `aidlc/<task_id>` pushed through the gateway      (the work product)
  2. OutcomeDigest written to /dev/termination-log, <= 4 KiB      (terminal classification)
  3. RunnerEvent batches + RunnerReport POSTed to INGEST_URL       (live progress + payload)

Invariant: (1)+(2) are enough to classify an attempt. (3) enriches it. Losing
the report never loses the outcome; losing the digest degrades to the Job's
own exit status.
"""
from __future__ import annotations

from enum import IntEnum, StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ExitCode(IntEnum):
    """Runner exit codes. The k8s backend maps these via the digest, not via podFailurePolicy."""
    OK = 0
    AGENT_FAILED = 2      # agent finished but declared failure / verify failed. Not auto-retried.
    CAPPED = 3            # max_turns or max_budget_usd hit. Not auto-retried.
    INFRA = 4             # clone failed, gateway unreachable, ... Auto-retried as a new attempt.
    SIGTERM = 143         # cancel or deadline. Classified by the reconciler, not the runner.


class AgentKind(StrEnum):
    STUB = "stub"                # deterministic, no LLM, no key. PoC default.
    CLAUDE_CODE = "claude_code"  # Claude Agent SDK; LLM via gateway. Requires the gateway key Secret.


class RepoRef(BaseModel):
    model_config = ConfigDict(frozen=True)
    url: str                      # logical repo id the gateway maps to an upstream, e.g. "demo"
    base_ref: str = "main"


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    model: str | None = None
    max_turns: int = Field(80, ge=1, le=500)
    max_budget_usd: float = Field(15.0, gt=0, le=200)
    allowed_tools: tuple[str, ...] = ("Read", "Edit", "Write", "Glob", "Grep", "Bash(npm *)", "Bash(git diff *)")


class RunnerInput(BaseModel):
    """task.json. Rendered by the reconciler from the immutable TaskSpec + attempt number."""
    model_config = ConfigDict(frozen=True)
    v: Literal[1] = 1
    task_id: str
    attempt_no: int
    repo: RepoRef
    work_branch: str              # always f"aidlc/{task_id}"; derived, never caller-supplied
    instruction: str
    context_files: tuple[str, ...] = ()
    agent: AgentSpec
    soft_deadline_s: int          # runner stops the agent here, pushes, reports. Hard kill is the Job deadline.
    verify_commands: tuple[str, ...] = ()


class OutcomeDigest(BaseModel):
    """Written to /dev/termination-log. Must serialize under 4096 bytes."""
    model_config = ConfigDict(frozen=True)
    v: Literal[1] = 1
    exit_code: ExitCode
    status: Literal["succeeded", "agent_failed", "capped", "infra", "interrupted"]
    head_sha: str | None = None   # set iff a branch was pushed
    reason: str = Field("", max_length=512)


class RunnerEvent(BaseModel):
    """One NDJSON envelope. (task_id, attempt_no, seq) is the idempotency key at ingest."""
    v: Literal[1] = 1
    seq: int = Field(ge=0)        # runner-assigned, gapless per attempt
    ts: str
    type: Literal[
        "runner.started", "repo.cloned", "agent.init", "agent.message", "agent.tool_use",
        "agent.tool_result", "agent.usage", "verify.started", "verify.finished",
        "git.pushed", "runner.finished", "runner.error",
    ]
    data: dict


class RunnerReport(BaseModel):
    """Final payload. PUT (idempotent) once per attempt."""
    digest: OutcomeDigest
    summary: str = Field("", max_length=20_000)
    patch: str | None = Field(None, max_length=1_000_000)   # `git diff base...HEAD`; >1 MB -> None, branch is still there
    files_changed: int = 0
    cost_usd_estimate: float | None = None
    num_turns: int | None = None
    aidlc_artifacts: dict[str, str] = {}                     # name -> content (code-summary.md, traceability.json, ...)
