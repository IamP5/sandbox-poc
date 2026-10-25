"""Domain types for the dispatch platform.

Three audiences, three groups of types, one module so the wire contract has one home:

1. Public API models: what the AIDLC app sends and receives (`CreateRunRequest`, `RunView`, ...).
2. Runner contract: what a sandbox pod sends and receives on the internal port
   (`ClaimGrant`, `RunnerEvent`, `RunnerResult`). Identical for every SandboxBackend.
3. Ledger snapshots: the task state machine as a discriminated union (`Queued | Active | Terminal`).
   These never leave the API process.

Nothing here knows about Redis, KEDA, or Kubernetes. `WorkloadRef` is an opaque handle the
backend hands out and the ledger stores; only the backend interprets it.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, NewType

from pydantic import AnyUrl, BaseModel, ConfigDict, Field, SecretStr, model_validator

RunId = NewType("RunId", str)  # "run_<ulid>"
TaskId = NewType("TaskId", str)  # "tsk_<ulid>"
TenantId = NewType("TenantId", str)  # from the OIDC token's tenant claim
ProfileName = NewType("ProfileName", str)  # key in profiles.yaml -> one stream + one ScaledJob
EventId = NewType("EventId", int)  # global bigserial; the SSE `id:`; resumable via Last-Event-ID


class Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


# ---------------------------------------------------------------------------------------------
# Profiles (loaded from profiles.yaml; the same file renders the ScaledJobs, see deploy/)
# ---------------------------------------------------------------------------------------------


class AgentKind(StrEnum):
    STUB = "stub"  # deterministic, no LLM; the PoC default
    CLAUDE = "claude"  # Claude Agent SDK via llm-gateway; only when the gateway holds a key


class Profile(Frozen):
    """One sandbox lane. Everything that must be fixed in a pod spec lives here, because a
    KEDA-created Job is built from a static template before any task is known."""

    name: ProfileName
    image: str
    max_timeout_s: int  # upper bound for task limits.timeout_s
    claim_slack_s: int  # Job activeDeadlineSeconds = max_timeout_s + claim_slack_s (backstop)
    max_concurrency: int  # ScaledJob maxReplicaCount
    queue_ttl_s: int
    agent_kinds: frozenset[AgentKind]
    runtime_class: str | None  # None on the kind PoC; "gvisor" required in prod (VAP enforced)
    host_users: bool  # False needs kernel >= 6.3; Docker Desktop's 5.15 cannot
    resources: dict[str, dict[str, str]]  # rendered verbatim into the agent container


# ---------------------------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------------------------


class RepoRef(Frozen):
    url: str  # git URL reachable from the sandbox network (PoC: in-cluster git-daemon)
    base_ref: str = "main"


class StubBehavior(StrEnum):
    """Deterministic fault injection for the PoC. Ignored unless agent.kind == stub."""

    SUCCEED = "succeed"  # writes a file, commits, exits 0
    FAIL = "fail"  # agent reports failure (tests red)
    SLOW = "slow"  # sleeps `stub_sleep_s`, then succeeds (cancel / timeout tests)
    CRASH = "crash"  # runner exits 137 mid-run without a result (crash / retry tests)
    HANG = "hang"  # stops heartbeating, never exits (lease-staleness tests)


class AgentSpec(Frozen):
    kind: AgentKind = AgentKind.STUB
    model: str | None = None  # claude only; pinned default comes from gateway config
    stub: StubBehavior = StubBehavior.SUCCEED
    stub_sleep_s: int = Field(default=0, ge=0, le=3600)


class Limits(Frozen):
    timeout_s: int = Field(default=900, ge=30)  # wall clock from claim, not from enqueue
    max_turns: int = Field(default=80, ge=1)
    max_budget_usd: float = Field(default=10.0, gt=0)


class TaskInput(Frozen):
    key: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")  # unique within the run; branch suffix
    repo: RepoRef
    instruction: str = Field(min_length=1, max_length=20_000)
    profile: ProfileName = ProfileName("standard")
    agent: AgentSpec = AgentSpec()
    limits: Limits = Limits()
    context_files: tuple[str, ...] = ()  # repo-relative AIDLC artifacts the agent reads first
    # At most one non-terminal task per (tenant, concurrency_key) across all runs.
    # The AIDLC app passes the Unit id so two runs never code the same Unit at once.
    concurrency_key: str | None = None


class CreateRunRequest(Frozen):
    tasks: tuple[TaskInput, ...] = Field(min_length=1, max_length=50)
    labels: dict[str, str] = {}

    @model_validator(mode="after")
    def _unique_keys(self) -> CreateRunRequest:
        # TODO: reject duplicate task.key within the run (422)
        raise NotImplementedError


class TaskState(StrEnum):
    QUEUED = "queued"  # persisted, ticket live, no sandbox has claimed it
    STARTING = "starting"  # a pod claimed it (init container done), runner not yet reporting
    RUNNING = "running"  # runner posted runner.started
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"


TERMINAL_STATES: frozenset[TaskState] = frozenset(
    {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.TIMED_OUT, TaskState.CANCELLED}
)


class RunState(StrEnum):
    """Derived from task states on read. Never stored (single source of truth = tasks)."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"


class FailureCause(StrEnum):
    AGENT_ERROR = "agent_error"  # agent ran and reported failure; not retried
    AGENT_CAPPED = "agent_capped"  # max_turns / max_budget_usd hit; not retried
    INFRA_LOST = "infra_lost"  # pod died / lease went stale and attempts are exhausted
    DEADLINE = "deadline"  # limits.timeout_s exceeded
    QUEUE_TTL = "queue_ttl"  # never got capacity within profile.queue_ttl_s
    USER_CANCELLED = "user_cancelled"


class ArtifactRef(Frozen):
    kind: Literal["patch", "transcript"]
    sha256: str
    size_bytes: int
    url: str  # API path: /v1/tasks/{id}/artifacts/{kind}


class Usage(Frozen):
    num_turns: int = 0
    cost_usd_estimate: float = 0.0
    duration_s: float = 0.0


class Outcome(Frozen):
    cause: FailureCause | None  # None iff succeeded
    summary: str | None
    patch: ArtifactRef | None  # may be present on failed / timed_out (partial work)
    usage: Usage | None


class TaskView(Frozen):
    task_id: TaskId
    key: str
    state: TaskState
    attempt: int  # current or last attempt number; 0 while never claimed
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    outcome: Outcome | None  # set iff state is terminal


class RunView(Frozen):
    run_id: RunId
    state: RunState
    labels: dict[str, str]
    tasks: tuple[TaskView, ...]
    created_at: datetime
    events_url: str  # /v1/runs/{id}/events (SSE)


class EventKind(StrEnum):
    STATE = "task.state"  # written by the ledger on every transition
    PROGRESS = "task.progress"  # normalized runner events (tool use, verify, usage)
    LOG = "task.log"  # bounded log lines forwarded by the runner


class EventView(Frozen):
    id: EventId
    task_id: TaskId
    attempt: int
    kind: EventKind
    ts: datetime
    data: dict[str, object]


# ---------------------------------------------------------------------------------------------
# Runner contract (internal port 8081; identical for every backend)
# ---------------------------------------------------------------------------------------------


class ClaimRequest(Frozen):
    # None for KEDA pods (they take whatever ticket is next on their profile's stream).
    # Set by push-style backends (E2B, AgentCore) that start one sandbox for one known task.
    task_hint: TaskId | None = None


class ClaimGrant(Frozen):
    kind: Literal["grant"] = "grant"
    task_id: TaskId
    attempt: int
    lease: SecretStr  # bearer for every later runner call and for llm-gateway; dies with the attempt
    deadline_at: datetime  # claimed_at + limits.timeout_s; runner stops the agent 20s earlier
    spec: TaskInput
    gateway_url: AnyUrl | None  # set iff spec.agent.kind == claude


class NoWork(Frozen):
    """Over-provisioned pod (KEDA raced a claim, or the ticket was dead). Runner exits 0."""

    kind: Literal["no_work"] = "no_work"


ClaimResponse = Annotated[ClaimGrant | NoWork, Field(discriminator="kind")]


class RunnerEventType(StrEnum):
    RUNNER_STARTED = "runner.started"  # drives STARTING -> RUNNING
    HEARTBEAT = "runner.heartbeat"  # every 15s; any event also counts as liveness
    REPO_CLONED = "repo.cloned"
    AGENT_MESSAGE = "agent.message"
    AGENT_TOOL_USE = "agent.tool_use"
    AGENT_USAGE = "agent.usage"
    VERIFY_FINISHED = "verify.finished"
    LOG = "log"


class RunnerEvent(Frozen):
    seq: int = Field(ge=1)  # per-attempt monotonic; (task, attempt, seq) is the dedup key
    ts: datetime
    type: RunnerEventType
    data: dict[str, object] = {}


class RunnerEventBatch(Frozen):
    events: tuple[RunnerEvent, ...] = Field(min_length=1, max_length=200)


class EventAck(Frozen):
    accepted_through_seq: int


class RunnerResult(Frozen):
    status: Literal["succeeded", "failed", "capped", "timed_out"]
    summary: str = Field(max_length=20_000)
    patch_sha256: str | None  # must match an artifact already PUT for this attempt
    usage: Usage
    detail: dict[str, object] = {}  # verify results, permission denials, agent terminal_reason


# ---------------------------------------------------------------------------------------------
# Ledger snapshots: the task state machine as types. Only ledger.py builds these.
# ---------------------------------------------------------------------------------------------


class WorkloadRef(Frozen):
    """Opaque to the ledger. KEDA backend: name = Job name, uid = pod uid (the claimant identity)."""

    backend: str  # "keda-job" | "e2b" | ...
    name: str
    uid: str


class Attempt(Frozen):
    no: int = Field(ge=1)
    workload: WorkloadRef
    claimed_at: datetime
    deadline_at: datetime
    last_seen_at: datetime  # bumped by every runner call; drives lease staleness


class Queued(Frozen):
    state: Literal[TaskState.QUEUED] = TaskState.QUEUED
    task_id: TaskId
    profile: ProfileName
    next_attempt: int = Field(ge=1)  # the attempt number the next claim will create
    queued_at: datetime


class Active(Frozen):
    state: Literal[TaskState.STARTING, TaskState.RUNNING]
    task_id: TaskId
    profile: ProfileName
    attempt: Attempt
    timeout_s: int


class Terminal(Frozen):
    state: Literal[TaskState.SUCCEEDED, TaskState.FAILED, TaskState.TIMED_OUT, TaskState.CANCELLED]
    task_id: TaskId
    outcome: Outcome
    last_attempt: Attempt | None  # None if it never left the queue


TaskSnapshot = Annotated[Queued | Active | Terminal, Field(discriminator="state")]
