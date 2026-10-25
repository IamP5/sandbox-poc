"""Delta to src/aidlc/contracts.py: plans, routes, egress profiles, credential material, blocked turns.

The registry stays the one source of truth. Everything that used to read `AgentProfile.credential`,
`.wire`, `.egress` or `.pool` now reads `AGENTS[kind].routes[plan]`: the API's 422 gate, the
reconciler's pool choice, the gateway's route scoping, the broker's issue rules, the egress-proxy's
per-port allowlist, the pool manifests (rendered by up.sh) and the runner's adapters.

Invariants pinned by tests (tests/test_contracts.py):
  - set(AGENTS) == set(AgentKind); every adapter imports.
  - No route of claude_code other than COMPANY may be CUSTODY, ISSUED or USER_KEY: a Claude
    subscription credential is never stored, issued or relayed.
  - Every SUBSCRIPTION route has a non-empty disclosure and an egress profile with a proxy port.
  - Every CUSTODY or SIGN_IN route names its sign_in_file under HOME and its sign_in_how.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator

# AgentKind, Wire, WIRE_PATHS, RunnerInput, RunTurn, Checkpoint ... unchanged and omitted here.


class AgentKind(StrEnum):
    STUB = "stub"
    CLAUDE_CODE = "claude_code"
    COPILOT = "copilot"
    CODEX = "codex"
    KIRO = "kiro"


class Wire(StrEnum):
    ANTHROPIC_MESSAGES = "anthropic_messages"
    OPENAI_RESPONSES = "openai_responses"
    NONE = "none"


# --------------------------------------------------------------------------- who pays, and how


class Plan(StrEnum):
    """Chosen per task by the app. Immutable in the TaskSpec."""

    COMPANY = "company"  # today: the gateway grant, or the company's Kiro key
    SUBSCRIPTION = "subscription"  # the task owner's own vendor plan


class Credential(StrEnum):
    """Where the agent's credential comes from. The first two are company plan, the rest subscription."""

    GATEWAY_GRANT = "gateway_grant"  # the grant is the API key; the gateway swaps it for a company key
    COMPANY_KEY = "company_key"  # the company's vendor key, handed to the runner by the broker (Kiro)
    SIGN_IN = "sign_in"  # the owner signs in inside this sandbox; nothing leaves it (Claude)
    CUSTODY = "custody"  # a sign-in kept from a sandbox, leased to one sandbox at a time; its CLI refreshes (Codex)
    ISSUED = "issued"  # the broker refreshes and issues a short-lived token per turn (Copilot)
    USER_KEY = "user_key"  # the owner's static vendor-issued key, handed per turn (Kiro)

    @property
    def from_broker(self) -> bool:
        return self in {Credential.COMPANY_KEY, Credential.CUSTODY, Credential.ISSUED, Credential.USER_KEY}

    @property
    def gated(self) -> bool:
        """The owner may have to sign in through the terminal before the first turn can run."""
        return self in {Credential.SIGN_IN, Credential.CUSTODY}


class Batch(StrEnum):
    UNATTENDED = "unattended"
    ATTENDED_START = "attended_start"  # the owner signs in at the start; then it runs unattended (Claude)


class ConnectMethod(StrEnum):
    """How a person connects the agent once, in the app's settings."""

    NONE = "none"  # company plan
    CONSENT_ONLY = "consent_only"  # Claude: nothing is stored; each session signs in
    KEEP_FROM_SESSION = "keep_from_session"  # Codex: sign in inside a session with keep_sign_in
    BROKER_DEVICE_FLOW = "broker_device_flow"  # Copilot: GitHub App device flow, run by the broker
    PASTE_KEY = "paste_key"  # Kiro: the browser posts the key to the broker with a deposit ticket


# --------------------------------------------------------------------------- egress


class EgressProfile(StrEnum):
    """Picks the pool. The pool label selects the NetworkPolicy, which allows only its proxy port."""

    GATEWAY_ONLY = "sandbox"
    ANTHROPIC = "sandbox-anthropic"
    OPENAI = "sandbox-openai"
    GITHUB = "sandbox-github"
    VENDOR_PROXY = "sandbox-vendor"  # Kiro, both plans (name kept: the pool and label already exist)


@dataclass(frozen=True)
class Egress:
    pool: str
    proxy_port: int | None  # egress-proxy listener whose allowlist is `hosts`; None = no direct egress
    hosts: tuple[str, ...] = ()  # ".x" = x and its subdomains, else exact
    gateway: bool = False  # the NetworkPolicy allows llm-gateway


EGRESS: Mapping[EgressProfile, Egress] = MappingProxyType({
    EgressProfile.GATEWAY_ONLY: Egress("aidlc-runner", None, gateway=True),
    EgressProfile.ANTHROPIC: Egress("aidlc-runner-anthropic", 3129, (".anthropic.com", ".claude.ai", ".claude.com")),
    EgressProfile.OPENAI: Egress("aidlc-runner-openai", 3130, ("chatgpt.com", ".chatgpt.com", "auth.openai.com")),
    EgressProfile.GITHUB: Egress("aidlc-runner-github", 3131, ("api.github.com", ".githubcopilot.com")),
    EgressProfile.VENDOR_PROXY: Egress("aidlc-runner-vendor", 3128, (".kiro.dev", "q.us-east-1.amazonaws.com")),
})
BROKER_PROXY_PORT = 3132
BROKER_EGRESS_HOSTS = ("github.com", "api.github.com")  # device flow and refresh for the GitHub App

# The vendor CLIs' homes, identical for the runner's CLI child and the owner's terminal shell
# (the pool template renders them into execd's env), so a sign-in in the terminal is the runner's too.
SANDBOX_HOME = "/workspace/home"
CLI_HOME_ENV: Mapping[str, str] = MappingProxyType({
    "CLAUDE_CONFIG_DIR": f"{SANDBOX_HOME}/.claude",
    "CODEX_HOME": f"{SANDBOX_HOME}/.codex",
    "COPILOT_HOME": f"{SANDBOX_HOME}/.copilot",
    "KIRO_HOME": f"{SANDBOX_HOME}/.kiro",
})


# --------------------------------------------------------------------------- routes


@dataclass(frozen=True)
class Disclosure:
    """Shown on the connection card. A new version requires a new acknowledgment before the next task."""

    version: int
    points: tuple[str, ...]


@dataclass(frozen=True)
class Route:
    """One (agent, plan). Everything about that combination that is not code."""

    credential: Credential
    egress: EgressProfile
    wire: Wire = Wire.NONE  # what it speaks to llm-gateway; NONE for every subscription route
    connect: ConnectMethod = ConnectMethod.NONE
    batch: Batch = Batch.UNATTENDED
    default_model: str | None = None  # None = pass no --model; the vendor plan decides
    sign_in_file: str | None = None  # SIGN_IN / CUSTODY: the CLI's own credential file, relative to HOME
    sign_in_how: str | None = None  # SIGN_IN / CUSTODY: what credential.awaiting_sign_in tells the owner
    material_env: str | None = None  # ISSUED / USER_KEY / COMPANY_KEY: the env var the CLI reads
    max_live_per_owner: int | None = None  # admission scope; Codex 1 (refresh-token rotation)
    disclosure: Disclosure | None = None

    @property
    def pool(self) -> str:
        return EGRESS[self.egress].pool


@dataclass(frozen=True)
class AgentProfile:
    kind: AgentKind
    adapter: str
    install_check: tuple[str, ...]
    routes: Mapping[Plan, Route]
    native_caps: bool = False
    experimental: bool = False

    def route(self, plan: Plan) -> Route:
        """KeyError is a 422 at the API: this agent has no such plan."""
        return self.routes[plan]


_CLAUDE_DISCLOSURE = Disclosure(2, (
    "Sessions run Claude Code unmodified on your own Claude plan; your plan's limits apply.",
    "You sign in with Anthropic's /login inside each session's terminal. The platform never stores your login.",
    "While the session runs, the agent and your terminal can read the login inside the sandbox. It is signed out when the session closes.",
    "Only you can send follow-ups, open the terminal or watch it. Admins can stop the session.",
    "Pro and Max are consumer plans. For company work, a Team or Enterprise seat is recommended.",
))

AGENTS: Mapping[AgentKind, AgentProfile] = MappingProxyType({p.kind: p for p in (
    AgentProfile(AgentKind.STUB, "aidlc.runner.adapters:StubCli", ("python", "-m", "aidlc.runner.stub_cli", "--version"), {
        Plan.COMPANY: Route(Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY, Wire.ANTHROPIC_MESSAGES,
                            default_model="claude-sonnet-5-5"),
        # The hardest subscription path, so kind exercises gate, keep, lease, check-in and redaction.
        Plan.SUBSCRIPTION: Route(Credential.CUSTODY, EgressProfile.ANTHROPIC, connect=ConnectMethod.KEEP_FROM_SESSION,
                                 sign_in_file=".stub/auth.json", max_live_per_owner=1,
                                 sign_in_how="Write a fake credential to ~/.stub/auth.json.",
                                 disclosure=Disclosure(1, ("Test agent. Fake credentials only.",))),
    }, native_caps=True),
    AgentProfile(AgentKind.CLAUDE_CODE, "aidlc.runner.adapters:ClaudeCli", ("claude", "--version"), {
        Plan.COMPANY: Route(Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY, Wire.ANTHROPIC_MESSAGES,
                            default_model="claude-sonnet-5-5"),
        Plan.SUBSCRIPTION: Route(Credential.SIGN_IN, EgressProfile.ANTHROPIC, connect=ConnectMethod.CONSENT_ONLY,
                                 batch=Batch.ATTENDED_START, sign_in_file=".claude/.credentials.json",
                                 sign_in_how="Open the terminal, run `claude`, type /login and finish Anthropic's sign-in.",
                                 disclosure=_CLAUDE_DISCLOSURE),
    }, native_caps=True),
    AgentProfile(AgentKind.CODEX, "aidlc.runner.adapters:CodexCli", ("codex", "--version"), {
        Plan.COMPANY: Route(Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY, Wire.OPENAI_RESPONSES,
                            default_model="gpt-5.5-codex"),
        Plan.SUBSCRIPTION: Route(Credential.CUSTODY, EgressProfile.OPENAI, connect=ConnectMethod.KEEP_FROM_SESSION,
                                 sign_in_file=".codex/auth.json", max_live_per_owner=1,
                                 sign_in_how="Open the terminal and run `codex login --device-auth`.",
                                 disclosure=Disclosure(1, ("…",))),
    }),
    AgentProfile(AgentKind.COPILOT, "aidlc.runner.adapters:CopilotCli", ("copilot", "--version"), {
        Plan.COMPANY: Route(Credential.GATEWAY_GRANT, EgressProfile.GATEWAY_ONLY, Wire.ANTHROPIC_MESSAGES,
                            default_model="claude-sonnet-5-5"),
        Plan.SUBSCRIPTION: Route(Credential.ISSUED, EgressProfile.GITHUB, connect=ConnectMethod.BROKER_DEVICE_FLOW,
                                 material_env="COPILOT_GITHUB_TOKEN", disclosure=Disclosure(1, ("…",))),
    }),
    AgentProfile(AgentKind.KIRO, "aidlc.runner.adapters:KiroCli", ("kiro-cli", "--version"), {
        Plan.COMPANY: Route(Credential.COMPANY_KEY, EgressProfile.VENDOR_PROXY, default_model="auto",
                            material_env="KIRO_API_KEY"),
        Plan.SUBSCRIPTION: Route(Credential.USER_KEY, EgressProfile.VENDOR_PROXY, connect=ConnectMethod.PASTE_KEY,
                                 default_model="auto", material_env="KIRO_API_KEY", disclosure=Disclosure(1, ("…",))),
    }, experimental=True),
)})


# --------------------------------------------------------------------------- availability (the API's 422 gate)


class ConnectionState(StrEnum):
    CONSENTED = "consented"  # disclosure acknowledged; nothing stored (Claude's steady state; Codex before a keep)
    PENDING = "pending"  # device flow or deposit ticket outstanding
    ACTIVE = "active"  # a secret is stored
    NEEDS_RECONNECT = "needs_reconnect"  # the vendor rejected it, or its refresh failed
    REVOKED = "revoked"


@dataclass(frozen=True)
class ConnectionFacts:
    """What the API knows about the owner's connection for one agent. None of it is secret."""

    state: ConnectionState
    disclosure_version: int


Unavailable = Literal[
    "no_such_plan", "subscription_disabled", "no_owner", "not_connected", "disclosure_outdated",
    "needs_reconnect", "needs_terminal", "batch_needs_connection", "gateway_unavailable", "vendor_key_unavailable",
]


def route_unavailable(
    kind: AgentKind, plan: Plan, interactive: bool, *, owner: str | None, tenant_agents: frozenset[AgentKind],
    terminal_control: bool, connection: ConnectionFacts | None, gateway: GatewayHealth, company_key: bool,
) -> Unavailable | None:
    """Why a task cannot start on this route, or None. Pure; replaces agent_available.

    Subscription: the owner must be a person, the tenant must list the agent, the owner must have
    acknowledged the current disclosure, and a gated route needs terminal control (the owner signs in
    there). A CUSTODY batch task needs a kept sign-in (ACTIVE), because nobody is there to sign in.
    """
    raise NotImplementedError


class GatewayHealth(BaseModel):
    ok: bool
    upstreams: dict[Wire, bool] = {}


# --------------------------------------------------------------------------- task spec additions


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    plan: Plan = Plan.COMPANY
    model: str | None = None
    max_turns: int = Field(40, ge=1, le=500)
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # company plan only: the gateway meters it
    max_ai_credits: int | None = Field(None, ge=30)  # Copilot subscription: passed as --max-ai-credits
    keep_sign_in: bool = False  # CUSTODY only: deposit a sign-in made in this session for later tasks
    stub_sleep_s: int = Field(2, ge=0, le=3600)

    @model_validator(mode="after")
    def _route_exists(self) -> AgentSpec:
        """plan must be one of the agent's routes; keep_sign_in only on a CUSTODY route."""
        raise NotImplementedError

    @property
    def route(self) -> Route:
        return AGENTS[self.kind].route(self.plan)

    @property
    def resolved_model(self) -> str | None:
        return self.model or self.route.default_model


# --------------------------------------------------------------------------- turn outcomes

TurnStatus = Literal[
    "succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra",
    "credential_expired",  # the vendor refused the owner's credential (401, failed refresh, not signed in by the deadline)
    "usage_limited",  # the owner's plan hit a usage cap; resets_at when the CLI says
]
BLOCKED_STATUSES: frozenset[str] = frozenset({"credential_expired", "usage_limited"})
"""Blocked, not done and not retried: the turn is handed out again on resume or after resets_at."""


class TurnReport(BaseModel):
    """Existing fields unchanged (see contracts.TurnReport); two added."""

    turn_no: int
    status: TurnStatus
    reason: str = ""
    resets_at: datetime | None = None  # usage_limited only
    credential_generation: int | None = None  # broker-sourced routes: the generation this turn used

    @model_validator(mode="after")
    def _resets_only_when_limited(self) -> TurnReport:
        raise NotImplementedError


EventType = Literal[
    "runner.started", "repo.cloned", "turn.started", "agent.message", "agent.tool_use", "agent.usage",
    "verify.finished", "turn.finished", "runner.finished", "runner.error",
    "credential.awaiting_sign_in",  # data: {agent, how}. The UI opens the owner's terminal
    "credential.ready",  # the CLI's sign-in file appeared, or material arrived
    "credential.kept",  # CUSTODY: the sign-in was checked in to the broker (data: {generation}); never the value
    "usage.limited",  # data: {resets_at, message}
]


# --------------------------------------------------------------------------- credential material (broker -> runner)


class EnvSecret(BaseModel):
    """ISSUED, USER_KEY, COMPANY_KEY. Set in the CLI child's env for one turn, never in the runner's own."""

    kind: Literal["env"] = "env"
    var: str
    value: SecretStr
    expires_at: datetime | None = None
    generation: int | None = None


class FileSecret(BaseModel):
    """CUSTODY with a kept sign-in. Written 0600 under HOME (never under the work tree) for the lease."""

    kind: Literal["file"] = "file"
    path: str  # relative to HOME, equals the route's sign_in_file
    content: SecretStr
    generation: int


class SignInHere(BaseModel):
    """CUSTODY without a kept sign-in: the gate applies, and `keep` says whether to check the result in."""

    kind: Literal["sign_in"] = "sign_in"
    keep: bool


CredentialMaterial = Annotated[EnvSecret | FileSecret | SignInHere, Field(discriminator="kind")]


class CheckIn(BaseModel):
    """PUT broker /internal/v1/attempts/{task}/{n}/credential. CUSTODY only."""

    base_generation: int | None  # None = first keep from this session
    content: SecretStr


class Rejected(BaseModel):
    """POST broker .../credential/rejected: the vendor refused the material of this generation."""

    generation: int | None
    reason: str = Field(max_length=500)
