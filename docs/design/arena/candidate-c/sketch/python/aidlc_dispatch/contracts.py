"""Shared contracts. Pydantic only, no k8s or FastAPI imports, so the runner image can use it.

Single source of truth for: the task lifecycle enum, what a caller may ask for, what the
runner receives, and what the runner returns. The API view, the CR status and the runner
output all reuse these types; nothing is mirrored by hand.
"""
from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

# --------------------------------------------------------------------------- lifecycle


class Phase(StrEnum):
    """One enum for the CR status, the HTTP API and SSE. Matches the GitHub agent-tasks vocabulary."""

    QUEUED = "queued"        # CR exists, no sandbox yet
    SCHEDULED = "scheduled"  # sandbox object exists, agent not running yet (pull/schedule)
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in TERMINAL


TERMINAL = frozenset({Phase.SUCCEEDED, Phase.FAILED, Phase.TIMED_OUT, Phase.CANCELLED})

# Legal edges. Terminal states have no outgoing edges: immutability is encoded here once,
# and `advance()` is the only function allowed to build a status patch.
EDGES: dict[Phase, frozenset[Phase]] = {
    Phase.QUEUED: frozenset({Phase.SCHEDULED, Phase.RUNNING, *TERMINAL}),
    Phase.SCHEDULED: frozenset({Phase.RUNNING, *TERMINAL}),
    Phase.RUNNING: frozenset(TERMINAL),
    **{p: frozenset() for p in TERMINAL},
}


class Reason(StrEnum):
    COMPLETED = "Completed"
    AGENT_FAILED = "AgentFailed"          # runner reported failed (verify failed, agent error)
    CAPPED = "Capped"                     # max_turns / max_budget hit
    CANCEL_REQUESTED = "CancelRequested"
    TIMEOUT = "Timeout"                   # reconciler wall-clock limit
    STARTUP_TIMEOUT = "StartupTimeout"    # never reached Running (image pull, unschedulable)
    DEADLINE_BACKSTOP = "DeadlineBackstop"  # k8s activeDeadlineSeconds fired (reconciler was down)
    SANDBOX_LOST = "SandboxLost"          # sandbox vanished without cancel/timeout
    NO_RESULT = "NoResult"                # exited but produced no parseable ResultEnvelope
    INFRA_RETRIES_EXHAUSTED = "InfraRetriesExhausted"


# --------------------------------------------------------------------------- caller input

Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]([a-z0-9-]{0,28}[a-z0-9])?$")]
RelPath = Annotated[str, StringConstraints(pattern=r"^(?!/)(?!.*\.\.)[\w./-]{1,200}$")]


class AgentKind(StrEnum):
    CLAUDE = "claude"  # Claude Agent SDK; needs the LLM gateway to hold a key
    STUB = "stub"      # deterministic, no network, no key


class StubBehavior(BaseModel):
    """PoC test hook. Only profiles with STUB in `allowed_agents` accept it."""

    mode: Literal["ok", "fail", "hang"] = "ok"
    sleep_seconds: int = Field(0, ge=0, le=3600)


class RepoRef(BaseModel):
    url: str
    base_branch: str = "main"
    # work_branch is deliberately absent: it is derived (aidlc/<run_id>/<client_ref>), never supplied.


class ContextFile(BaseModel):
    path: RelPath
    content: str = Field(max_length=256_000)


class Limits(BaseModel):
    timeout_seconds: int = Field(3600, ge=30, le=28_800)  # wall clock from Running; clamped by profile + backend
    max_turns: int = Field(80, ge=1, le=500)
    max_budget_usd: float = Field(15.0, gt=0, le=200)


class TaskRequest(BaseModel):
    """One unit of work, as the AIDLC app writes it."""

    client_ref: Slug  # caller's stable name inside the run, e.g. the AIDLC Unit: "orders". Identity key.
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=20_000)
    context: list[ContextFile] = Field(default_factory=list, max_length=200)
    verify: list[str] = Field(default_factory=list, max_length=10)
    agent: AgentKind = AgentKind.CLAUDE
    stub: StubBehavior | None = None
    limits: Limits | None = None  # falls back to RunRequest.defaults, then profile defaults
    profile: str | None = None


class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tasks: list[TaskRequest] = Field(min_length=1, max_length=50)
    defaults: TaskRequest | None = None  # PoC: only limits/profile/agent are merged; see dispatch.build_run
    labels: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _unique_refs(self) -> "RunRequest":
        refs = [t.client_ref for t in self.tasks]
        if len(refs) != len(set(refs)):
            raise ValueError("client_ref must be unique within a run")
        return self


# --------------------------------------------------------------------------- stored spec / status


class TaskSpec(BaseModel):
    """CR .spec.task. Immutable after create (CEL rule in the CRD). Fully resolved: no defaults left."""

    model_config = ConfigDict(frozen=True)
    task_id: str            # f"{run_id}-{client_ref}"
    run_id: str
    tenant: str
    client_ref: str
    request_hash: str       # sha256 of the canonical RunRequest, same on every task of the run
    run_size: int
    profile: str
    repo: RepoRef
    work_branch: str        # derived
    instruction: str
    context: list[ContextFile]
    verify: list[str]
    agent: AgentKind
    stub: StubBehavior | None
    limits: Limits


class ResultEnvelope(BaseModel):
    """What the runner writes to /dev/termination-log. Hard invariant: serialized size <= 4096 bytes."""

    status: Literal["succeeded", "failed", "capped"]
    branch: str | None = None
    base_sha: str | None = None
    head_sha: str | None = None
    files_changed: int = 0
    verification_passed: bool | None = None
    summary: str = ""
    error: str | None = None
    turns: int | None = None
    cost_usd: float | None = None
    artifact_uris: dict[str, str] = Field(default_factory=dict)  # prod: presigned-PUT targets

    MAX_BYTES: ClassVar[int] = 3800  # headroom under the 4096-byte kubelet limit

    def to_termination_message(self) -> str:
        """Serialize, shrinking `summary` (then `error`) until it fits. Never raises on size."""
        raise NotImplementedError  # TODO: dump; while len(utf8) > MAX_BYTES: halve summary, then error


class TaskStatus(BaseModel):
    """CR .status. Written only by the reconciler, via `advance()`."""

    phase: Phase = Phase.QUEUED
    reason: Reason | None = None
    message: str | None = None
    seq: int = 0                        # +1 on every change; SSE/webhook dedup key
    sandbox_ref: str | None = None      # backend-opaque (k8s: Job name); set when first created
    scheduled_at: datetime | None = None
    started_at: datetime | None = None  # first time the agent process was Running; timeout clock starts here
    finished_at: datetime | None = None
    attempts: int = 0                   # pod incarnations seen (infra retries), informational
    result: ResultEnvelope | None = None


class StatusPatch(BaseModel):
    """Only constructible through advance(); the reconciler never builds raw status dicts."""

    model_config = ConfigDict(frozen=True)
    phase: Phase
    reason: Reason | None = None
    message: str | None = None
    sandbox_ref: str | None = None
    scheduled_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    attempts: int | None = None
    result: ResultEnvelope | None = None


def advance(prev: TaskStatus, patch: StatusPatch) -> TaskStatus:
    """Apply a patch. Raises IllegalTransition for terminal -> anything or a non-edge. Bumps seq."""
    raise NotImplementedError  # TODO: if patch.phase != prev.phase: assert patch.phase in EDGES[prev.phase]
    #                                  elif prev.phase.terminal: return prev (idempotent re-apply)
    #                                  merge non-None fields, seq += 1 only if something changed


class IllegalTransition(Exception): ...


# --------------------------------------------------------------------------- runner I/O


class TaskInput(BaseModel):
    """/input/task.json, rendered by the reconciler from TaskSpec. The runner trusts nothing else."""

    task_id: str
    repo: RepoRef
    work_branch: str
    instruction: str
    context: list[ContextFile]
    verify: list[str]
    agent: AgentKind
    stub: StubBehavior | None
    limits: Limits
    git_remote: str       # in-cluster git proxy URL for this repo
    llm_base_url: str | None  # gateway; None for stub
    token: str            # HMAC task token (git push to work_branch only; LLM calls); see tokens.py
    created_epoch: int    # fixed commit timestamp => stub runs are byte-for-byte reproducible


# Runner exit codes. podFailurePolicy maps 64/65 to FailJob (do not retry), everything else retries.
EXIT_OK = 0
EXIT_TASK_FAILED = 64
EXIT_CAPPED = 65
