"""The contract between the control plane and the sandbox runner, and the agent registry both read.

The runner is a per-attempt daemon. The reconciler starts it once through execd with the grant in that
command's env. From then on it pulls directives from ingest (long poll, which is also its heartbeat),
streams events, and PUTs one TurnReport per turn and one FinalReport before it exits. Nothing calls
into the sandbox per turn, and nothing is mounted into it: pool sandboxes take no per-request volumes.

Runner env: AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL (read-only clone).
The sandbox never pushes. The control plane publishes each checkpoint as a commit on aidlc/<task_id>.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

GRANT_ENV = "AIDLC_GRANT"
GRANT_HEADER = "Authorization"  # value: "Bearer <grant>"


class ExitCode(IntEnum):
    """Runner daemon exit codes. Agent success or failure is per turn (TurnStatus), not an exit code."""

    OK = 0  # closed by directive, FinalReport stored
    INFRA = 4  # clone failed, ingest unreachable, a turn hit infra. Retried as a new attempt
    DUPLICATE = 5  # another runner holds the attempt lock in this sandbox; never classified
    SIGTERM = 143  # sandbox deleted under us


# --------------------------------------------------------------------------- agent registry


class AgentKind(StrEnum):
    STUB = "stub"  # fake CLI that prints Claude stream-json; deterministic, keyless
    CLAUDE_CODE = "claude_code"
    COPILOT = "copilot"
    CODEX = "codex"
    KIRO = "kiro"


class Wire(StrEnum):
    """What the agent speaks to llm-gateway. The gateway routes by path, so this also picks the upstream key."""

    ANTHROPIC_MESSAGES = "anthropic_messages"  # POST /v1/messages
    OPENAI_RESPONSES = "openai_responses"  # POST /v1/responses
    NONE = "none"  # the agent never calls the gateway for LLM traffic (Kiro)


WIRE_PATHS: Mapping[Wire, tuple[str, ...]] = MappingProxyType({
    Wire.ANTHROPIC_MESSAGES: ("/v1/messages", "/v1/messages/count_tokens"),
    Wire.OPENAI_RESPONSES: ("/v1/responses",),
    Wire.NONE: (),
})


class Credential(StrEnum):
    GATEWAY_GRANT = "gateway_grant"  # the per-attempt grant is the agent's API key; the gateway swaps it
    VENDOR_KEY = "vendor_key"  # the agent needs the vendor's own key in the sandbox (Kiro); tenant opt-in


class EgressProfile(StrEnum):
    """Picks the pool, whose pod label selects the NetworkPolicy. Pool mode takes no per-request policy."""

    GATEWAY_ONLY = "sandbox"  # DNS, git-server, llm-gateway, ingest
    VENDOR_PROXY = "sandbox-vendor"  # DNS, git-server, ingest, egress-proxy (allowlist = egress_hosts)


POOLS: Mapping[EgressProfile, str] = MappingProxyType({
    EgressProfile.GATEWAY_ONLY: "aidlc-runner",
    EgressProfile.VENDOR_PROXY: "aidlc-runner-vendor",
})


@dataclass(frozen=True)
class AgentProfile:
    """Everything about one agent that is not code. A new agent is one entry here plus one adapter module.

    `adapter` is a dotted path only the runner imports. Tests pin set(AGENTS) == set(AgentKind) and
    import every adapter, so the list cannot drift.
    """

    kind: AgentKind
    adapter: str
    wire: Wire
    credential: Credential
    egress: EgressProfile
    default_model: str
    install_check: tuple[str, ...]  # argv the image build runs; exit 0 means installed
    egress_hosts: tuple[str, ...] = ()  # rendered into the egress-proxy allowlist; VENDOR_PROXY only
    native_caps: bool = False  # the CLI enforces max_turns and max_budget_usd itself
    experimental: bool = False  # event schema never captured from a real run

    @property
    def pool(self) -> str:
        return POOLS[self.egress]


_A = AgentProfile
AGENTS: Mapping[AgentKind, AgentProfile] = MappingProxyType({
    p.kind: p
    for p in (
        _A(AgentKind.STUB, "aidlc.runner.adapters:StubCli", Wire.ANTHROPIC_MESSAGES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY, "claude-sonnet-5-5", ("python", "-m", "aidlc.runner.stub_cli", "--version"),
           native_caps=True),
        _A(AgentKind.CLAUDE_CODE, "aidlc.runner.adapters:ClaudeCli", Wire.ANTHROPIC_MESSAGES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY, "claude-sonnet-5-5", ("claude", "--version"), native_caps=True),
        _A(AgentKind.COPILOT, "aidlc.runner.adapters:CopilotCli", Wire.ANTHROPIC_MESSAGES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY, "claude-sonnet-5-5", ("copilot", "--version")),
        _A(AgentKind.CODEX, "aidlc.runner.adapters:CodexCli", Wire.OPENAI_RESPONSES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY, "gpt-5.5-codex", ("codex", "--version")),
        _A(AgentKind.KIRO, "aidlc.runner.adapters:KiroCli", Wire.NONE, Credential.VENDOR_KEY,
           EgressProfile.VENDOR_PROXY, "auto", ("kiro-cli", "--version"),
           egress_hosts=(".kiro.dev", ".amazonaws.com"), experimental=True),
    )
})


class GatewayHealth(BaseModel):
    """GET llm-gateway /healthz: which upstream keys and vendor keys it holds."""

    ok: bool
    upstreams: dict[Wire, bool] = {}
    vendor_keys: dict[AgentKind, bool] = {}


def agent_available(kind: AgentKind, health: GatewayHealth, tenant_allows_vendor_keys: bool) -> bool:
    """The API's 422 gate. The stub needs nothing: the gateway answers it with canned responses."""
    profile = AGENTS[kind]
    if kind is AgentKind.STUB:
        return True
    if profile.credential is Credential.VENDOR_KEY:
        return tenant_allows_vendor_keys and health.vendor_keys.get(kind, False)
    return health.upstreams.get(profile.wire, False)


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    model: str | None = None  # None = the profile's default_model
    max_turns: int = Field(40, ge=1, le=500)  # per turn; enforced by the CLI only where native_caps
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # per task; carried in the grant
    stub_sleep_s: int = Field(2, ge=0, le=3600)

    @property
    def resolved_model(self) -> str:
        return self.model or AGENTS[self.kind].default_model


# --------------------------------------------------------------------------- task inputs


class RepoRef(BaseModel):
    model_config = ConfigDict(frozen=True)
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9._-]{0,62}$")  # repo on the git server, e.g. "demo"
    base_ref: str = "main"


class ContextFile(BaseModel):
    """An AIDLC artifact (requirements, unit design) the agent reads, written under .aidlc/context/."""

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
    """GET /internal/v1/attempts/{task}/{n}/input. Fixed for the attempt."""

    model_config = ConfigDict(frozen=True)
    v: Literal[2] = 2
    task_id: str
    attempt_no: int
    repo: RepoRef
    start_sha: str | None  # clone this commit (the published head) when resuming after a retry
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec


# --------------------------------------------------------------------------- directives (ingest -> runner)


class TurnBrief(BaseModel):
    """A finished earlier turn, so a cold runner (attempt n+1) can rebuild the agent's context."""

    turn_no: int
    instruction: str
    summary: str


class RunTurn(BaseModel):
    kind: Literal["run"] = "run"
    turn_no: int
    instruction: str
    timeout_s: int  # the runner's soft deadline for this turn
    history: tuple[TurnBrief, ...] = ()  # non-empty only on an attempt's first turn after a retry


class Interrupt(BaseModel):
    kind: Literal["interrupt"] = "interrupt"
    turn_no: int  # stop this turn now and report it interrupted with the partial patch


class Close(BaseModel):
    kind: Literal["close"] = "close"
    reason: str  # user | idle | deadline | batch_done


class Wait(BaseModel):
    kind: Literal["wait"] = "wait"


Directive = Annotated[RunTurn | Interrupt | Close | Wait, Field(discriminator="kind")]


# --------------------------------------------------------------------------- outputs (runner -> ingest)

TurnStatus = Literal["succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra"]


class Checkpoint(BaseModel):
    """The work tree as a cumulative patch against the commit the attempt cloned."""

    base_sha: str | None = None
    patch: str | None = Field(None, max_length=2_000_000)  # git diff --binary base_sha
    files_changed: int = 0


class TurnReport(Checkpoint):
    """PUT .../turns/{turn_no}/report, once per turn, before the runner polls again."""

    turn_no: int
    status: TurnStatus
    reason: str = ""
    summary: str = Field("", max_length=20_000)
    verification_passed: bool | None = None
    agent_session_ref: str | None = None  # claude session_id, codex thread_id, copilot sessionId
    num_turns: int | None = None
    cost_usd: float | None = None


DigestStatus = Literal["closed", "infra", "interrupted"]


class OutcomeDigest(BaseModel):
    model_config = ConfigDict(frozen=True)
    MAX_REASON: ClassVar[int] = 2000
    v: Literal[2] = 2
    exit_code: ExitCode
    status: DigestStatus
    reason: str = Field("", max_length=2000)


class FinalReport(Checkpoint):
    """PUT .../report, once per attempt, right before the runner exits. Taken at Close time, so it
    carries edits a person made in the terminal after the last turn."""

    digest: OutcomeDigest


EventType = Literal[
    "runner.started",
    "repo.cloned",
    "turn.started",
    "agent.message",
    "agent.tool_use",
    "agent.usage",
    "verify.finished",
    "turn.finished",
    "runner.finished",
    "runner.error",
]


class RunnerEvent(BaseModel):
    """(task_id, attempt_no, seq) is the idempotency key at ingest; seq is gapless per runner daemon."""

    v: Literal[2] = 2
    seq: int = Field(ge=0)
    ts: str
    type: EventType
    turn_no: int | None = None
    data: dict = Field(default_factory=dict)
