"""The contract between the control plane and the sandbox runner (candidate A). Still the only shared module.

What changed from the Job PoC:
  * The runner is a per-attempt daemon, not a run-to-completion process. The reconciler starts it once
    through execd; from then on the runner PULLS directives from ingest (long poll) and pushes events and
    reports. Nothing calls into the sandbox per turn.
  * No per-attempt Secret mount (pool mode rejects per-request volumes). The grant arrives in the execd
    command env; the input is fetched from ingest with the grant.
  * No termination message. A graceful exit always PUTs a FinalReport (with the digest); a crash is
    classified from the execd exit code that the reconciler probes.
  * The agent registry lives here, so the control plane and the runner read one list.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field

# ContextFile, RepoRef, StubMode, MAX patch sizes: unchanged from src/aidlc/contracts.py (elided).
from aidlc.contracts import ContextFile, RepoRef  # noqa: F401  (sketch: reuse as is)


class ExitCode(IntEnum):
    """Runner daemon exit codes. Agent failure is per turn now, so it is not an exit code any more."""

    OK = 0  # closed by directive, FinalReport stored
    INFRA = 4  # clone failed, ingest unreachable, turn infra. Retried as a new attempt
    DUPLICATE = 5  # another runner already holds the attempt lock in this sandbox. Never classified
    SIGTERM = 143  # sandbox deleted under us


# --------------------------------------------------------------------------- agent registry


class AgentKind(StrEnum):
    STUB = "stub"
    CLAUDE_CODE = "claude_code"
    COPILOT = "copilot"
    CODEX = "codex"
    KIRO = "kiro"


class Wire(StrEnum):
    """What the agent speaks to llm-gateway. The gateway routes by path, so this also picks the upstream key."""

    ANTHROPIC_MESSAGES = "anthropic_messages"  # POST /v1/messages
    OPENAI_RESPONSES = "openai_responses"  # POST /v1/responses
    NONE = "none"  # the agent never reaches the gateway for LLM calls (Kiro)


class Credential(StrEnum):
    GATEWAY_GRANT = "gateway_grant"  # the per-attempt grant is the agent's API key; gateway swaps it
    VENDOR_KEY = "vendor_key"  # the agent needs the vendor's own key in the sandbox (Kiro). Tenant opt-in


class EgressProfile(StrEnum):
    """Maps to the pool, whose pod label selects the NetworkPolicy. Pool mode cannot take per-request policy."""

    GATEWAY_ONLY = "sandbox"  # DNS, git-server, llm-gateway, ingest
    VENDOR_PROXY = "sandbox-vendor"  # plus egress-proxy:3128, which allows only AgentProfile.egress_hosts


@dataclass(frozen=True)
class AgentProfile:
    """Everything about one agent that is not code. Adding an agent = one entry here + one adapter module.

    `adapter` is a dotted path the runner imports; the control plane never imports it. A unit test imports
    every path and checks set(AGENTS) == set(AgentKind), so the list cannot drift from the enum.
    """

    kind: AgentKind
    adapter: str  # "aidlc.runner.adapters.codex:CodexCli"
    wire: Wire
    credential: Credential
    egress: EgressProfile
    egress_hosts: tuple[str, ...] = ()  # rendered into the egress-proxy allowlist by up.sh; VENDOR_PROXY only
    native_caps: bool = False  # the CLI enforces max_turns / max_budget_usd itself

    @property
    def pool(self) -> str:
        return {EgressProfile.GATEWAY_ONLY: "aidlc-runner", EgressProfile.VENDOR_PROXY: "aidlc-runner-vendor"}[self.egress]


_A = AgentProfile
AGENTS: Mapping[AgentKind, AgentProfile] = MappingProxyType({
    p.kind: p
    for p in (
        # The stub is a fake CLI that prints Claude stream-json, so the kind e2e exercises the real driver and parser.
        _A(AgentKind.STUB, "aidlc.runner.adapters.stub:StubCli", Wire.ANTHROPIC_MESSAGES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY, native_caps=True),
        _A(AgentKind.CLAUDE_CODE, "aidlc.runner.adapters.claude:ClaudeCli", Wire.ANTHROPIC_MESSAGES,
           Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY, native_caps=True),
        _A(AgentKind.COPILOT, "aidlc.runner.adapters.copilot:CopilotCli", Wire.ANTHROPIC_MESSAGES,
           Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY),
        _A(AgentKind.CODEX, "aidlc.runner.adapters.codex:CodexCli", Wire.OPENAI_RESPONSES, Credential.GATEWAY_GRANT,
           EgressProfile.GATEWAY_ONLY),
        _A(AgentKind.KIRO, "aidlc.runner.adapters.kiro:KiroCli", Wire.NONE, Credential.VENDOR_KEY,
           EgressProfile.VENDOR_PROXY,
           egress_hosts=("prod.us-east-1.auth.desktop.kiro.dev", ".kiro.dev", ".amazonaws.com")),
    )
})


class GatewayHealth(BaseModel):
    """GET llm-gateway /healthz. Which upstream keys and vendor keys the gateway holds."""

    ok: bool
    upstreams: dict[Wire, bool]  # {anthropic_messages: true, openai_responses: false}
    vendor_keys: dict[AgentKind, bool] = {}


def agent_available(kind: AgentKind, health: GatewayHealth, tenant_allows_vendor_keys: bool) -> bool:
    """The API's 422 gate for every agent, replacing the claude-only probe. Stub is always available
    (the gateway answers it with canned responses).

    STUB -> True
    GATEWAY_GRANT -> health.upstreams[wire]
    VENDOR_KEY -> tenant_allows_vendor_keys and health.vendor_keys[kind]
    """
    raise NotImplementedError


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    model: str = "claude-sonnet-5-5"
    max_turns: int = Field(40, ge=1, le=500)  # per turn; enforced natively only where profile.native_caps
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # per task; the gateway meters it against the grant
    stub_sleep_s: int = Field(2, ge=0, le=3600)
    # stub_mode moved into the instruction ("[stub:hang] ..."), so each turn of a test can pick its behaviour.


# --------------------------------------------------------------------------- grant


class AttemptGrant(BaseModel):
    """Signed by the reconciler at StartRunner, after the bind. Verified by ingest and llm-gateway."""

    model_config = ConfigDict(frozen=True)
    task_id: str
    attempt_no: int
    sandbox_id: str  # minted only for the bound sandbox; a stray duplicate never holds a grant
    tenant: str
    agent: AgentKind  # the gateway allows the profile's wire only, and the vendor key only for VENDOR_KEY agents
    vendor_key: bool  # true only if the tenant opted in and the profile needs it
    max_budget_usd: float
    exp: int  # task deadline + slack


# --------------------------------------------------------------------------- runner input and directives


class RunnerInput(BaseModel):
    """GET /internal/v1/attempts/{task}/{n}/input. Fixed for the attempt."""

    model_config = ConfigDict(frozen=True)
    v: Literal[2] = 2
    task_id: str
    attempt_no: int
    repo: RepoRef
    start_sha: str | None  # clone this commit (the published branch head) when resuming after a retry
    context: tuple[ContextFile, ...] = ()
    verify_commands: tuple[str, ...] = ()
    agent: AgentSpec


class TurnBrief(BaseModel):
    """A finished earlier turn, so a cold runner (attempt n+1) can rebuild the agent's context."""

    turn_no: int
    instruction: str
    summary: str


class RunTurn(BaseModel):
    kind: Literal["run"] = "run"
    turn_no: int
    instruction: str
    timeout_s: int  # runner soft deadline for this turn
    history: tuple[TurnBrief, ...] = ()  # non-empty only when the agent has no native session to resume


class Interrupt(BaseModel):
    kind: Literal["interrupt"] = "interrupt"
    turn_no: int  # stop this turn now; report it as interrupted with the partial patch


class Close(BaseModel):
    kind: Literal["close"] = "close"
    reason: str  # user | idle | deadline | batch_done


class Wait(BaseModel):
    kind: Literal["wait"] = "wait"  # nothing yet; poll again


Directive = Annotated[RunTurn | Interrupt | Close | Wait, Field(discriminator="kind")]


# --------------------------------------------------------------------------- outputs

TurnStatus = Literal["succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra"]


class Checkpoint(BaseModel):
    """Common to turn and final reports: the work tree as a cumulative patch against the attempt's base."""

    base_sha: str | None  # the commit the runner cloned (start_sha, or base_ref's tip)
    patch: str | None = Field(None, max_length=2_000_000)  # git diff --binary base_sha, whole tree
    files_changed: int = 0


class TurnReport(Checkpoint):
    """PUT .../turns/{turn_no}/report, once per turn. The runner sends it before it polls for the next directive."""

    turn_no: int
    status: TurnStatus
    reason: str = ""
    summary: str = Field("", max_length=20_000)
    verification_passed: bool | None = None
    agent_session_ref: str | None = None  # claude session_id, codex thread_id, copilot sessionId, kiro resume id
    num_turns: int | None = None
    cost_usd: float | None = None


DigestStatus = Literal["closed", "infra", "interrupted"]


class OutcomeDigest(BaseModel):
    model_config = ConfigDict(frozen=True)
    MAX_BYTES: ClassVar[int] = 3800
    v: Literal[2] = 2
    exit_code: ExitCode
    status: DigestStatus
    reason: str = ""


class FinalReport(Checkpoint):
    """PUT .../report, once per attempt, right before the runner exits. Captures human terminal edits made
    after the last turn, because the snapshot is taken at Close time."""

    digest: OutcomeDigest


EventType = Literal[
    "runner.started", "repo.cloned", "turn.started", "agent.message", "agent.tool_use", "agent.usage",
    "verify.finished", "turn.finished", "runner.finished", "runner.error",
]


class RunnerEvent(BaseModel):
    """(task_id, attempt_no, seq) is still the idempotency key at ingest; seq is gapless per runner daemon."""

    v: Literal[2] = 2
    seq: int = Field(ge=0)
    ts: str
    type: EventType
    turn_no: int | None = None
    data: dict = Field(default_factory=dict)


GRANT_ENV = "AIDLC_GRANT"  # execd command env; never in the BatchSandbox CR
