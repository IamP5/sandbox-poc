"""The contract between the control plane and the sandbox runner.

This is the only module the runner image shares with the control plane. Any backend
(k8s Job today, a managed provider later) that starts the runner image with these
inputs gets the same behaviour.

Inputs, mounted from one per-attempt Secret at /etc/aidlc/:
  task.json  RunnerInput
  grant      signed AttemptGrant, the only credential in the sandbox
Env: GATEWAY_URL (LLM), INGEST_URL (events + report), GIT_URL (read-only clone).

Outputs:
  1. RunnerEvent batches and one RunnerReport (with the patch) sent to ingest.
  2. OutcomeDigest in /dev/termination-log, at most 4 KiB.
The sandbox never pushes. The control plane publishes the branch from the reported patch.
"""
from __future__ import annotations

from enum import IntEnum, StrEnum
from typing import ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ExitCode(IntEnum):
    OK = 0
    AGENT_FAILED = 2  # agent finished but failed, or verification failed. Never auto-retried.
    CAPPED = 3  # turn or budget cap hit. Never auto-retried.
    INFRA = 4  # clone failed, gateway or ingest unreachable. Retried as a new attempt.
    SIGTERM = 143  # cancel or deadline. Classified by the reconciler from its own reason.


class AgentKind(StrEnum):
    STUB = "stub"  # deterministic, no key needed
    CLAUDE_CODE = "claude_code"  # Claude Agent SDK through the gateway; needs the gateway key Secret


class StubMode(StrEnum):
    OK = "ok"
    FAIL = "fail"  # agent reports failure
    INFRA = "infra"  # runner exits INFRA (exercises retry)
    HANG = "hang"  # never finishes (exercises cancel and timeout)


class RepoRef(BaseModel):
    model_config = ConfigDict(frozen=True)
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,62}$")  # repo on the git server, e.g. "demo"
    base_ref: str = "main"


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    model: str = "claude-sonnet-5-5"
    max_turns: int = Field(40, ge=1, le=500)
    max_budget_usd: float = Field(5.0, gt=0, le=200)
    stub_mode: StubMode = StubMode.OK
    stub_sleep_s: int = Field(2, ge=0, le=3600)


class ContextFile(BaseModel):
    """An AIDLC artifact (requirements, unit design) the agent reads. Mounted read-only."""

    model_config = ConfigDict(frozen=True)
    path: str = Field(pattern=r"^[\w./-]{1,200}$")
    content: str = Field(max_length=200_000)

    @field_validator("path")
    @classmethod
    def _relative_inside(cls, path: str) -> str:
        if path.startswith("/") or ".." in path.split("/"):
            raise ValueError("context path must be relative and stay inside the context dir")
        return path


class RunnerInput(BaseModel):
    """task.json, rendered by the reconciler from the stored TaskSpec and attempt number."""

    model_config = ConfigDict(frozen=True)
    v: Literal[1] = 1
    task_id: str
    attempt_no: int
    repo: RepoRef
    instruction: str
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec
    soft_deadline_s: int  # runner stops the agent here and reports partial work


DigestStatus = Literal["succeeded", "agent_failed", "capped", "infra", "interrupted"]


class OutcomeDigest(BaseModel):
    """Written to /dev/termination-log. Classifies the attempt without any network path."""

    model_config = ConfigDict(frozen=True)
    MAX_BYTES: ClassVar[int] = 3800  # headroom under the kubelet's 4096-byte limit

    v: Literal[1] = 1
    exit_code: ExitCode
    status: DigestStatus
    patch_sha256: str | None = None  # set iff a non-empty patch was reported
    reason: str = ""

    def to_termination_message(self) -> str:
        """Serialize, shrinking `reason` until it fits. Never raises on size."""
        digest = self
        while len(text := digest.model_dump_json().encode()) > self.MAX_BYTES:
            digest = digest.model_copy(update={"reason": digest.reason[: len(digest.reason) // 2]})
        return text.decode()


EventType = Literal[
    "runner.started",
    "repo.cloned",
    "agent.message",
    "agent.tool_use",
    "agent.usage",
    "verify.finished",
    "runner.finished",
    "runner.error",
]


class RunnerEvent(BaseModel):
    """One progress event. (task_id, attempt_no, seq) is the idempotency key at ingest."""

    v: Literal[1] = 1
    seq: int = Field(ge=0)
    ts: str
    type: EventType
    data: dict = Field(default_factory=dict)


class RunnerReport(BaseModel):
    """Final payload, PUT once per attempt (idempotent upsert)."""

    digest: OutcomeDigest
    base_sha: str | None = None
    patch: str | None = Field(None, max_length=2_000_000)  # `git diff --binary base_sha` of the work tree
    summary: str = Field("", max_length=20_000)
    files_changed: int = 0
    verification_passed: bool | None = None
    num_turns: int | None = None
    cost_usd: float | None = None


GRANT_HEADER = "Authorization"  # value: "Bearer <grant>"
