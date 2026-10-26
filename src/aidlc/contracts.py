"""The contract between the control plane and the sandbox runner, and the agent registry both read.

The runner is a per-attempt daemon. The reconciler starts it once through execd with the grant in that
command's env. From then on it pulls directives from ingest (long poll, which is also its heartbeat),
streams events, and PUTs one TurnReport per turn and one FinalReport before it exits. Nothing calls
into the sandbox per turn, and nothing is mounted into it: pool sandboxes take no per-request volumes.

Runner env: AIDLC_GRANT, INGEST_URL, GATEWAY_URL, GIT_URL (read-only clone).
The sandbox never pushes. The control plane publishes each checkpoint as a commit on aidlc/<task_id>.
"""
from __future__ import annotations

import base64
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Annotated, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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


class AuthMode(StrEnum):
    GATEWAY = "gateway"  # the per-attempt grant is the agent's API key; llm-gateway holds the company key
    SUBSCRIPTION = "subscription"  # the task owner's own vendor plan; the vendor CLI talks to the vendor directly


class Credential(StrEnum):
    GATEWAY_GRANT = "gateway_grant"  # the per-attempt grant is the agent's API key; the gateway swaps it
    VENDOR_KEY = "vendor_key"  # the agent needs the vendor's own key in the sandbox (Kiro); tenant opt-in
    USER_SEAT = "user_seat"  # the owner's own plan; nothing of ours is the agent's API key


class EgressProfile(StrEnum):
    """Picks the pool, whose pod label (the value) selects the NetworkPolicy. Pool mode takes no per-request policy."""

    GATEWAY_ONLY = "sandbox"
    KIRO = "sandbox-vendor"  # company-key and subscription Kiro share it; the label keeps its first name
    ANTHROPIC = "sandbox-anthropic"
    OPENAI = "sandbox-openai"
    GITHUB = "sandbox-github"
    STUB = "sandbox-stub"  # the stub subscription profile, so kind exercises seats without a vendor


@dataclass(frozen=True)
class EgressRule:
    """One pool and what its NetworkPolicy allows besides DNS, git-server and ingest."""

    pool: str
    proxy_port: int | None  # egress-proxy listens here with `hosts` as its allowlist; None = no internet at all
    hosts: tuple[str, ...]  # CONNECT on 443 only; ".x" matches x and its subdomains, anything else matches exactly
    gateway: bool  # llm-gateway: company LLM traffic, and the company Kiro key fetch
    broker: bool  # credential-broker: never for a pool whose credential we must not collect

    def __post_init__(self) -> None:
        if bool(self.hosts) != (self.proxy_port is not None):
            raise ValueError(f"{self.pool}: a proxy port needs hosts and hosts need a proxy port")


EGRESS: Mapping[EgressProfile, EgressRule] = MappingProxyType({
    EgressProfile.GATEWAY_ONLY: EgressRule("aidlc-runner", None, (), gateway=True, broker=False),
    EgressProfile.KIRO: EgressRule("aidlc-runner-vendor", 3128, (".kiro.dev", "q.us-east-1.amazonaws.com"),
                                   gateway=True, broker=True),
    # No route to the broker: even a buggy runner cannot check a Claude credential in.
    EgressProfile.ANTHROPIC: EgressRule("aidlc-runner-anthropic", 3129, (".anthropic.com", ".claude.com", ".claude.ai"),
                                        gateway=False, broker=False),
    EgressProfile.OPENAI: EgressRule("aidlc-runner-openai", 3130, ("chatgpt.com", ".chatgpt.com", "auth.openai.com"),
                                     gateway=False, broker=True),
    EgressProfile.GITHUB: EgressRule("aidlc-runner-github", 3131, ("api.github.com", ".githubcopilot.com"),
                                     gateway=False, broker=True),
    EgressProfile.STUB: EgressRule("aidlc-runner-stub", None, (), gateway=False, broker=True),
})


@dataclass(frozen=True)
class Route:
    """Which credential the sandbox holds and where it runs. Pool, proxy port, hosts and broker reach follow."""

    credential: Credential
    egress: EgressProfile

    @property
    def rule(self) -> EgressRule:
        return EGRESS[self.egress]

    @property
    def pool(self) -> str:
        return self.rule.pool


@dataclass(frozen=True)
class AgentProfile:
    """Everything about one agent that is not code. A new agent is one entry here plus one adapter module.

    `adapter` is a dotted path only the runner imports. Tests pin set(AGENTS) == set(AgentKind) and
    import every adapter, so the list cannot drift. `credential` and `egress` are its gateway-mode route;
    subscription mode routes through SUBSCRIPTIONS.
    """

    kind: AgentKind
    adapter: str
    wire: Wire
    credential: Credential
    egress: EgressProfile
    default_model: str
    install_check: tuple[str, ...]  # argv the image build runs; exit 0 means installed
    native_caps: bool = False  # the CLI enforces max_turns and max_budget_usd itself
    experimental: bool = False  # event schema never captured from a real run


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
           EgressProfile.KIRO, "auto", ("kiro-cli", "--version"), experimental=True),
    )
})


# --------------------------------------------------------------------------- subscriptions


class Storage(StrEnum):
    NONE = "none"  # the credential exists only inside the owner's sandbox and dies with it (Claude)
    SEALED = "sealed"  # credential-broker keeps it envelope-encrypted, as an opaque blob


class Connect(StrEnum):
    """The one way a vendor credential comes to exist. No vendor has two."""

    IN_SESSION = "in_session"  # the owner signs in at the session terminal, every session (Claude)
    ENROLL = "enroll"  # a work-less session where the owner runs the vendor's own login; the runner captures it (Codex)
    PASTE = "paste"  # the owner pastes a vendor-issued key, browser to broker (Copilot, Kiro)


class ArtifactKind(StrEnum):
    FILE = "file"  # path relative to the runner's HOME, mode 0600
    ENV = "env"  # variable in the agent child's env only, never the runner's


Identity = tuple[str | None, ...]


def _jwt_sub(token: object) -> str | None:
    """A JWT's sub claim, decoded without verification."""
    try:
        payload = str(token).split(".")[1]
        sub = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["sub"]
    except (ValueError, IndexError, KeyError, TypeError):
        return None
    return str(sub) if sub else None


def chatgpt_identity(text: str) -> Identity | None:
    """Who a ChatGPT-style auth.json (Codex's, and the stub's copy of its shape) signs in as: tokens.account_id and
    the id and access tokens' sub claims. The access token's counts because the vendor honors that token, so a file
    that keeps the owner's account_id around a stranger's access token still reads as the stranger. None = no account."""
    try:
        tokens = json.loads(text)["tokens"]
        found = (str(tokens["account_id"]) if tokens.get("account_id") else None,
                 _jwt_sub(tokens.get("id_token")), _jwt_sub(tokens.get("access_token")))
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    return found if any(found) else None


@dataclass(frozen=True)
class Artifact:
    """One piece of a vendor credential as it exists in a sandbox. Install, capture and redact read this list."""

    kind: ArtifactKind
    name: str
    readable: bool = True  # False = the runner may stat it, never read it: we must not collect it
    identity: Callable[[str], Identity | None] | None = None  # who its content signs in as; a rotation must keep it

    @property
    def key(self) -> str:
        """Its name in a stored credential's material, e.g. "file:.codex/auth.json" or "env:KIRO_API_KEY"."""
        return f"{self.kind.value}:{self.name}"


class Purpose(StrEnum):
    WORK = "work"  # an agent turn per instruction
    ENROLL = "enroll"  # no repo, no turn: the owner signs in at the terminal and the runner checks the result in


@dataclass(frozen=True)
class SubscriptionProfile:
    """How one agent runs on its owner's own plan. Everything that differs per vendor is data here."""

    connect: Connect
    storage: Storage
    rotates: bool  # the CLI rewrites its own credential: one live holder, which writes each rotation back
    max_live_per_owner: int  # live attempts per (tenant, owner, agent); `admit` queues the rest
    egress: EgressProfile
    artifacts: tuple[Artifact, ...]
    terms_url: str
    disclosure_version: str  # bumping it asks every owner to consent again
    tenant_attestation: str | None = None  # what a tenant admin must attest before enabling
    paste_prefixes: tuple[str, ...] = ()  # PASTE only: accepted key prefixes, a boundary check; the vendor decides validity

    def __post_init__(self) -> None:
        if self.storage is Storage.NONE:
            if self.connect is not Connect.IN_SESSION or any(a.readable for a in self.artifacts):
                raise ValueError("an unstored credential is signed in at the terminal and never read")
            if EGRESS[self.egress].broker:
                raise ValueError("an unstored credential must run in a pool with no route to the broker")
        elif self.connect is Connect.IN_SESSION or not all(a.readable for a in self.artifacts):
            raise ValueError("a stored credential is enrolled or pasted, and the runner reads it")
        if self.rotates and (self.storage is not Storage.SEALED or self.max_live_per_owner != 1):
            raise ValueError("a rotating credential is stored and has one live holder")
        if (self.connect is Connect.PASTE) != bool(self.paste_prefixes):
            raise ValueError("paste prefixes go with the paste connect method, and only with it")
        if self.max_live_per_owner < 1:
            raise ValueError("max_live_per_owner must be at least 1")
        if self.rotates and not any(a.identity for a in self.artifacts):
            raise ValueError("a rotating credential names who it signs in as, so a write-back cannot swap the account")

    def identity(self, material: Mapping[str, str]) -> Identity | None:
        """Who the stored material signs in as, from the artifacts that say. None = it names no one."""
        parts = [a.identity(material.get(a.key, "")) for a in self.artifacts if a.identity is not None]
        return None if not parts or None in parts else tuple(x for p in parts for x in p)

    @property
    def batch_allowed(self) -> bool:
        """Unattended runs need a credential that exists without a person present, so a stored one."""
        return self.storage is Storage.SEALED


_DISCLOSURE = "2026-10-25.1"
_S = SubscriptionProfile
SUBSCRIPTIONS: Mapping[AgentKind, SubscriptionProfile] = MappingProxyType({
    AgentKind.CLAUDE_CODE: _S(
        Connect.IN_SESSION, Storage.NONE, rotates=False, max_live_per_owner=2, egress=EgressProfile.ANTHROPIC,
        artifacts=(Artifact(ArtifactKind.FILE, ".claude/.credentials.json", readable=False),),
        terms_url="https://code.claude.com/docs/en/legal-and-compliance", disclosure_version=_DISCLOSURE,
        tenant_attestation="anthropic_commercial_terms"),
    AgentKind.CODEX: _S(
        Connect.ENROLL, Storage.SEALED, rotates=True, max_live_per_owner=1, egress=EgressProfile.OPENAI,
        artifacts=(Artifact(ArtifactKind.FILE, ".codex/auth.json", identity=chatgpt_identity),),
        terms_url="https://learn.chatgpt.com/docs/auth/ci-cd-auth", disclosure_version=_DISCLOSURE),
    AgentKind.COPILOT: _S(
        Connect.PASTE, Storage.SEALED, rotates=False, max_live_per_owner=3, egress=EgressProfile.GITHUB,
        artifacts=(Artifact(ArtifactKind.ENV, "COPILOT_GITHUB_TOKEN"),),
        terms_url="https://docs.github.com/en/site-policy/github-terms/github-terms-of-service",
        disclosure_version=_DISCLOSURE, paste_prefixes=("github_pat_",)),
    AgentKind.KIRO: _S(
        Connect.PASTE, Storage.SEALED, rotates=False, max_live_per_owner=2, egress=EgressProfile.KIRO,
        artifacts=(Artifact(ArtifactKind.ENV, "KIRO_API_KEY"),),
        terms_url="https://kiro.dev/license/", disclosure_version=_DISCLOSURE, paste_prefixes=("ksk_",)),
    AgentKind.STUB: _S(
        Connect.ENROLL, Storage.SEALED, rotates=True, max_live_per_owner=1, egress=EgressProfile.STUB,
        artifacts=(Artifact(ArtifactKind.FILE, ".stub/auth.json", identity=chatgpt_identity),),
        terms_url="https://example.invalid/stub-terms", disclosure_version=_DISCLOSURE),
})

# The stub's Claude-shaped mode (AgentSpec.stub_in_session): signed in at the terminal, never stored, and run in
# the anthropic pool, so kind proves the no-collection path and that pool's missing broker route without Claude.
STUB_IN_SESSION = _S(
    Connect.IN_SESSION, Storage.NONE, rotates=False, max_live_per_owner=2, egress=EgressProfile.ANTHROPIC,
    artifacts=(Artifact(ArtifactKind.FILE, ".stub/credentials.json", readable=False),),
    terms_url="https://example.invalid/stub-terms", disclosure_version=_DISCLOSURE)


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
    auth: AuthMode = AuthMode.GATEWAY
    model: str | None = None  # None = the profile's default_model
    max_turns: int = Field(40, ge=1, le=500)  # per turn; enforced by the CLI only where native_caps
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # per task; carried in the grant. A plan's spend never passes us
    max_ai_credits: int | None = Field(None, ge=30)  # Copilot on a subscription only: the CLI's own soft cap
    stub_sleep_s: int = Field(2, ge=0, le=3600)
    stub_in_session: bool = False  # stub on a subscription: sign in at the terminal like Claude instead of enrolling

    @model_validator(mode="after")
    def _subscription_rules(self) -> AgentSpec:
        sub = self.auth is AuthMode.SUBSCRIPTION
        if sub and self.kind not in SUBSCRIPTIONS:
            raise ValueError(f"{self.kind.value} has no subscription mode")
        if self.max_ai_credits is not None and not (sub and self.kind is AgentKind.COPILOT):
            raise ValueError("max_ai_credits applies to copilot on a subscription only")
        if self.stub_in_session and not (sub and self.kind is AgentKind.STUB):
            raise ValueError("stub_in_session applies to the stub on a subscription only")
        return self

    @property
    def resolved_model(self) -> str:
        return self.model or AGENTS[self.kind].default_model

    @property
    def subscription(self) -> SubscriptionProfile | None:
        """None in gateway mode."""
        if self.auth is AuthMode.GATEWAY:
            return None
        return STUB_IN_SESSION if self.stub_in_session else SUBSCRIPTIONS[self.kind]

    @property
    def route(self) -> Route:
        if (sub := self.subscription) is not None:
            return Route(Credential.USER_SEAT, sub.egress)
        profile = AGENTS[self.kind]
        return Route(profile.credential, profile.egress)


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
    purpose: Purpose = Purpose.WORK
    repo: RepoRef | None  # None exactly for an enrollment: nothing is cloned and no turn comes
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
    reason: str  # user | idle | deadline | batch_done | signin_timeout


class Wait(BaseModel):
    kind: Literal["wait"] = "wait"


Directive = Annotated[RunTurn | Interrupt | Close | Wait, Field(discriminator="kind")]


# --------------------------------------------------------------------------- outputs (runner -> ingest)

TurnStatus = Literal["succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra", "blocked"]

BlockerKind = Literal["credential_expired", "credential_required", "limit_reached", "not_entitled"]


class Blocker(BaseModel):
    """Why a turn stopped for a reason only the owner, or time, can fix. Never infra, never an attempt retry.
    credential_required is the reconciler's own (nobody signed in within signin_timeout_s); the rest come from runners."""

    model_config = ConfigDict(frozen=True)
    kind: BlockerKind
    window: Literal["session", "weekly", "credits", "unknown"] | None = None  # limit_reached only
    resets_at: datetime | None = None  # limit_reached, when the vendor said
    detail: str = Field("", max_length=500)  # the vendor's own words, redacted by the runner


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
    blocker: Blocker | None = None  # set exactly when status is "blocked"

    @model_validator(mode="after")
    def _blocked_has_blocker(self) -> TurnReport:
        if (self.status == "blocked") != (self.blocker is not None):
            raise ValueError("a blocked turn carries a blocker, and only a blocked turn does")
        return self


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
