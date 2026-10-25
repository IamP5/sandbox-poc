"""The contract between the control plane and the session runner. The only module both sides import besides
`agents` (pure registry). The runner is PULL-based: it holds one credential (the session grant) and asks ingest
what to do. Nothing is ever pushed into a sandbox after the single `StartRunner` exec, so every backend that can
start `python -m aidlc.runner session` with the env below is a valid sandbox.

Start env (set on the one exec call or Job pod; the grant is never written to disk or to a Kubernetes object that
outlives the sandbox):
  AIDLC_TASK_ID, AIDLC_GEN, AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL, HOME=/workspace/home, WORKSPACE=/workspace/repo
  AIDLC_OWN_KEY, AIDLC_EGRESS_PROXY    only for OWN_KEY agents
Everything else (spec, context files, history) the runner fetches from ingest with the grant.
"""
from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from aidlc.agents import AGENTS, EventType

DigestStatus = Literal["succeeded", "agent_failed", "capped", "interrupted"]  # no "infra": see SessionRunner.run_turn
Mode = Literal["oneshot", "interactive"]


class RepoRef(BaseModel):
    model_config = ConfigDict(frozen=True)
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,62}$")
    base_ref: str = "main"


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: str = "stub"
    model: str = "claude-sonnet-5-5"
    max_turns: int = Field(40, ge=1, le=500)  # per agent turn
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # per sandbox grant, shared by its turns
    stub_mode: Literal["ok", "fail", "infra", "hang"] = "ok"
    stub_sleep_s: int = Field(2, ge=0, le=3600)

    @field_validator("kind")
    @classmethod
    def _known(cls, kind: str) -> str:  # the registry is the only list of agents
        if kind not in AGENTS:
            raise ValueError(f"unknown agent {kind!r}; known: {sorted(AGENTS)}")
        return kind


class SessionSpec(BaseModel):
    """How the task behaves as a session. `oneshot` is today's batch task: one turn, then close."""

    model_config = ConfigDict(frozen=True)
    mode: Mode = "oneshot"
    idle_timeout_s: int = Field(900, ge=60, le=8 * 3600)  # interactive: close after this long with no turn, input or lease
    turn_timeout_s: int = Field(1800, ge=30, le=4 * 3600)
    max_turns: int = Field(50, ge=1, le=500)  # follow-up cap per task


class ContextFile(BaseModel):
    model_config = ConfigDict(frozen=True)
    path: str = Field(pattern=r"^[\w./-]{1,200}$")
    content: str = Field(max_length=200_000)


class SessionInput(BaseModel):
    """GET /internal/v1/sessions/{task}/{gen}/input. Rendered by ingest from the immutable task spec."""

    model_config = ConfigDict(frozen=True)
    v: Literal[1] = 1
    task_id: str
    gen: int
    repo: RepoRef
    agent: AgentSpec
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    last_published_sha: str | None  # gen > 1: clone this commit instead of base_ref, so retries keep earlier turns


# ------------------------------------------------------------------ the sync loop (one endpoint, three jobs)


class SyncRequest(BaseModel):
    """POST /internal/v1/sessions/{task}/{gen}/sync. Heartbeat, long-poll for work, and interrupt delivery."""

    running_turn: int | None = None  # set while an agent subprocess runs; ingest answers immediately then
    wait_s: int = Field(25, ge=0, le=30)  # long-poll budget when idle


class HistoryEntry(BaseModel):
    turn_no: int
    instruction: str
    summary: str


class RunTurn(BaseModel):
    op: Literal["turn"] = "turn"
    turn_no: int
    instruction: str
    timeout_s: int  # soft deadline for this turn: min(turn_timeout_s, time left in the lease - drain grace)
    history: tuple[HistoryEntry, ...] = ()  # used only when the runner has no agent session to resume


class Drain(BaseModel):
    op: Literal["drain"] = "drain"  # no turn is running and the session is closing: checkpoint, bye, exit 0


class Interrupt(BaseModel):
    op: Literal["interrupt"] = "interrupt"  # stop the running turn (user request or overdue)
    turn_no: int


class Idle(BaseModel):
    op: Literal["idle"] = "idle"  # long poll expired, or a turn is running and nothing changed


Directive = Annotated[RunTurn | Drain | Interrupt | Idle, Field(discriminator="op")]


# ------------------------------------------------------------------ reports


class TurnDigest(BaseModel):
    model_config = ConfigDict(frozen=True)
    status: DigestStatus
    reason: str = ""
    patch_sha256: str | None = None


class TurnReport(BaseModel):
    """PUT /internal/v1/sessions/{task}/{gen}/turns/{n}/report. Idempotent: same body again is 204, different is 409."""

    digest: TurnDigest
    base_sha: str  # commit the work tree was cloned at; the publisher's tree base
    patch: str | None = Field(None, max_length=2_000_000)  # CUMULATIVE `git diff --binary base_sha`, not per turn
    summary: str = Field("", max_length=20_000)
    files_changed: int = 0
    verification_passed: bool | None = None
    agent_session_id: str | None = None
    num_turns: int | None = None
    cost_usd: float | None = None


class CheckpointRequest(BaseModel):
    """POST .../checkpoint at drain when the tree differs from the last reported patch (hand edits). Ingest inserts a
    `checkpoint` turn with this report atomically; at most one per gen."""

    report: TurnReport


class RunnerEvent(BaseModel):
    v: Literal[1] = 1
    seq: int = Field(ge=0)  # per (task, gen); UNIQUE at ingest, so batch retries are free
    ts: str
    type: EventType
    turn_no: int | None = None
    data: dict = Field(default_factory=dict)
