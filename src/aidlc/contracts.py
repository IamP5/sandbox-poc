"""The contract between the control plane and the sandbox runner, and the agent registry both read.

The runner is a per-attempt daemon. The reconciler starts it once through execd with the grant and the link key in
that command's env. From then on it holds one outbound WebSocket to ingest (the link): a whole DirectiveSet comes
down, events and deltas go up, and it PUTs one TurnReport per turn and one FinalReport before it exits. Nothing calls into the sandbox per turn, and nothing is mounted
into it: pool sandboxes take no per-request volumes.

The live agent's own protocol, ACP over stdio, never leaves the pod: the runner normalizes it into the
event payloads here.

Runner env: AIDLC_GRANT, AIDLC_LINK_KEY, INGEST_URL, GATEWAY_URL, GIT_URL (read-only clone).
The sandbox never pushes. The control plane publishes each checkpoint as a commit on aidlc/<task_id>.
"""
from __future__ import annotations

import base64
import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import IntEnum, StrEnum
from types import MappingProxyType
from typing import Annotated, Any, ClassVar, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

GRANT_ENV = "AIDLC_GRANT"
GRANT_HEADER = "Authorization"  # value: "Bearer <grant>"
# Per attempt, beside the grant, on every ingest call: the link upgrade, GET /input and the report PUTs. Only the
# runner holds it. The agent child holds the grant as its API key and never sees this, so it cannot open or
# supersede the link, read the input, or PUT a forged report.
LINK_KEY_ENV = "AIDLC_LINK_KEY"
LINK_KEY_HEADER = "X-AIDLC-Link-Key"


class ExitCode(IntEnum):
    """Runner daemon exit codes. Agent success or failure is per turn (TurnStatus), not an exit code."""

    OK = 0  # closed by directive, FinalReport stored
    INFRA = 4  # clone failed, ingest unreachable, a turn hit infra. Retried as a new attempt
    DUPLICATE = 5  # another runner holds the attempt lock here, or a repeated start came keyless; never classified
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


# --------------------------------------------------------------------------- live sessions: modes and caps

Mode = Literal["auto", "ask", "edits", "plan"]
"""The one mode axis a person sees. The runner maps it to each agent's native mode, and its permission broker
applies the same mode to whatever the agent still asks.
  auto   nothing asks. Batch is always auto
  ask    reads and searches run; edits, commands and fetches ask a person
  edits  reads and edits run; commands and fetches ask
  plan   the agent plans and edits nothing; every tool that changes something asks"""

MODES: tuple[Mode, ...] = ("auto", "ask", "edits", "plan")


class LiveSettings(BaseModel):
    """What the person wants the live agent to run with. Desired on the task row (API, versioned by settings_rev),
    applied by the runner, which reports what it applied as session.settings."""

    model_config = ConfigDict(frozen=True)
    mode: Mode
    model: str | None = Field(None, min_length=1, max_length=200)  # None = the agent's default


class LiveCaps(BaseModel):
    """What one pinned agent build can do in a live session. Static per AgentKind, so the API refuses a steer or a
    model switch without a runner round trip. The runner checks it against the agent's ACP initialize answer and
    reports a mismatch as runner.error."""

    model_config = ConfigDict(frozen=True)
    modes: frozenset[Mode]
    steer: bool  # a message can join the running turn
    model_switch: bool
    questions: bool  # free-form questions (ACP elicitation), not only permission prompts
    diffs: bool  # tool calls carry file diffs
    usage: bool
    reload: bool  # an agent restart inside one attempt resumes the ACP session
    deny_reason: Literal["native", "steer", "none"]  # how the reason of a deny reaches the agent
    subscription: bool  # the live path runs on the owner's own plan too; False = that plan keeps the turn-by-turn CLI

    @model_validator(mode="after")
    def _batch_and_interactive_modes(self) -> LiveCaps:
        if not {"auto", "ask"} <= self.modes:
            raise ValueError("a live agent runs auto (batch) and ask (the interactive default)")
        return self


_L = LiveCaps
_ALL_MODES: frozenset[Mode] = frozenset(MODES)
LIVE_CAPS: Mapping[AgentKind, LiveCaps] = MappingProxyType({
    AgentKind.STUB: _L(modes=_ALL_MODES, steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                       reload=True, deny_reason="native", subscription=True),
    # The vendor rows match tests/fixtures/acp/<kind>.json, captured from the pinned builds (tests/test_dialects.py).
    # claude-agent-acp 0.95.0 pinned to ACP v1. Gateway mode only: the Agent SDK's terms bar offering claude.ai login.
    # questions and diffs are read from its source (AskUserQuestion as a form elicitation, Edit diffs), not observed.
    AgentKind.CLAUDE_CODE: _L(modes=_ALL_MODES, steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                              reload=True, deny_reason="steer", subscription=False),
    # codex-acp 2.2.2. Its only reject option on an escalation or a file change is "cancel", which ends the turn, so
    # a deny reason has no turn left to reach; the runner reports that turn interrupted, naming the deny.
    # questions and diffs are read from its source, not observed. No edits: see its Dialect.
    AgentKind.CODEX: _L(modes=frozenset({"auto", "ask", "plan"}), steer=True, model_switch=True, questions=True, diffs=True, usage=True,
                        reload=True, deny_reason="none", subscription=True),
    # deploy/images/copilot-acp over @github/copilot-sdk 1.0.26; `copilot --acp` auto-approves (#4537). A reject
    # carries the reason as the SDK's feedback, which reaches the model. No elicitation, no diffs, no session/load.
    AgentKind.COPILOT: _L(modes=frozenset({"auto", "ask", "edits"}), steer=True, model_switch=True, questions=False,
                          diffs=False, usage=True, reload=False, deny_reason="native", subscription=True),
    # kiro-cli 2.34.0 acp, experimental: a turn needs a real key. initialize advertises session/load, and neither
    # steering nor a model option.
    AgentKind.KIRO: _L(modes=frozenset({"auto", "ask"}), steer=False, model_switch=False, questions=False, diffs=False,
                       usage=False, reload=True, deny_reason="none", subscription=True),
})


def paused[T](waits: Iterable[tuple[T, T | None, T | None]], start: T, now: T) -> Any:
    """How long a turn's clock stood still since `start`: the sum of its waits on a person, each (opened, resolved or
    None while open, its own deadline or None). An open wait counts up to now, none past its deadline (the runner
    denies it there) or before `start`, and overlapping waits count once. Any ordered T with a difference: seconds
    in, seconds out; datetimes in, a timedelta out."""
    spans = sorted((max(opened, start), min(t for t in (now if resolved is None else resolved, deadline) if t is not None))
                   for opened, resolved, deadline in waits)
    total, until = now - now, start
    for begin, end in spans:
        begin = max(begin, until)
        if end > begin:
            total += end - begin
            until = end
    return total


class LivePolicy(BaseModel):
    """TaskSpec.live, and RunnerInput.live on the live path. Batch is a policy on the same path: auto, nobody asked."""

    model_config = ConfigDict(frozen=True)
    mode: Mode | None = None  # the first mode; None = ask when interactive, auto for batch
    permission_timeout_s: int | None = Field(None, ge=30, le=8 * 3600)  # None = what the turn has left when asked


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

    @property
    def live_caps(self) -> LiveCaps | None:
        """None = this agent runs turn by turn through its CLI, with no live session."""
        caps = LIVE_CAPS[self.kind]
        return None if self.auth is AuthMode.SUBSCRIPTION and not caps.subscription else caps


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
    live: LivePolicy | None = None  # mode resolved; None = the turn-by-turn CLI path (subscription Claude, enrollment)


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
    actor: str = ""  # who asked for the turn: a person, or "app" for the app itself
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
    "agent.message",  # the turn-by-turn CLI path: one whole text block, {text, model}
    "agent.tool_use",  # the turn-by-turn CLI path: {tool, id, input_summary}
    "agent.usage",
    "verify.finished",
    "turn.finished",
    "runner.finished",
    "runner.error",
    # the live path; each payload is a model in EVENT_PAYLOADS
    "user.message",
    "agent.text",
    "agent.thought",
    "agent.tool_call",
    "agent.plan",
    "request.opened",
    "request.resolved",
    "session.settings",
    "agent.restarted",
]


class RunnerEvent(BaseModel):
    """(task_id, attempt_no, seq) is the idempotency key at ingest; seq is gapless per runner daemon."""

    v: Literal[2] = 2
    seq: int = Field(ge=0)
    ts: str
    type: EventType
    turn_no: int | None = None
    data: dict = Field(default_factory=dict)


# --------------------------------------------------------------------------- live event payloads (durable lane)
# Every payload passes the runner's redactor before it is framed. Text in both lanes is addressed by
# (stream, offset) in redacted characters, so a client merges a delta and a later durable chunk without doubling.


class UserMessage(BaseModel):
    """user.message: a turn's instruction or a steer, as the runner delivered it to the agent."""

    source: Literal["turn", "steer"]
    steer_id: str | None = None  # set exactly when source is "steer"
    actor: str
    text: str

    @model_validator(mode="after")
    def _steer_has_id(self) -> UserMessage:
        if (self.source == "steer") != (self.steer_id is not None):
            raise ValueError("a steer carries its steer_id, and only a steer does")
        return self


class AgentText(BaseModel):
    """agent.text and agent.thought: a durable chunk of one block, coalesced by the runner. A block's chunks,
    concatenated by offset, give its text. The block's last chunk is final; its text may be empty."""

    stream: str  # "m:<id>", minted by the runner per block
    offset: int = Field(ge=0)
    text: str = Field(max_length=16_000)
    final: bool = False


ToolKind = Literal["read", "edit", "delete", "move", "search", "execute", "think", "fetch", "other"]
ToolStatus = Literal["pending", "awaiting_answer", "in_progress", "completed", "failed", "cancelled"]


class DiffContent(BaseModel):
    type: Literal["diff"] = "diff"
    path: str
    old_text: str | None  # None = a new file
    new_text: str
    truncated: bool = False  # a side was cut at 64 KB; the turn's commit has the whole change


class TextContent(BaseModel):
    type: Literal["text"] = "text"
    text: str = Field(max_length=16_000)


class AgentToolCall(BaseModel):
    """agent.tool_call: the whole tool call, emitted whenever any part of it changes (its status, input, content), so
    the latest one per tool_call_id is the truth."""

    tool_call_id: str
    title: str
    kind: ToolKind
    status: ToolStatus
    input_summary: str = ""
    input: dict = Field(default_factory=dict)
    locations: tuple[str, ...] = ()
    content: tuple[Annotated[DiffContent | TextContent, Field(discriminator="type")], ...] = ()


class PlanEntry(BaseModel):
    content: str
    status: Literal["pending", "in_progress", "completed"]
    priority: Literal["high", "medium", "low"] = "medium"


class AgentPlan(BaseModel):
    """agent.plan: the agent's plan or todo list, whole."""

    entries: tuple[PlanEntry, ...]


OptionKind = Literal["allow_once", "allow_always", "reject_once", "reject_always"]


class RequestOption(BaseModel):
    model_config = ConfigDict(frozen=True)
    option_id: str  # the agent's own id, verbatim, so an answer maps back exactly
    kind: OptionKind
    label: str


class RequestOpened(BaseModel):
    """request.opened: the agent is blocked on a person. Ingest projects it into permission_request."""

    request_id: str = Field(min_length=1, max_length=200)  # runner-minted, unique within the task
    kind: Literal["permission", "question"]
    title: str
    tool_call_id: str | None = None  # permission only
    tool_kind: ToolKind | None = None  # permission only; with rule_prefix, what an "allow always" remembers
    # The exact key an "allow always" stores as AllowRule.title_prefix: the tool's own command or path, never its
    # title. None = no rule can cover this request, so an allow always is only an allow once.
    rule_prefix: str | None = Field(None, min_length=1)
    options: tuple[RequestOption, ...] = ()  # permission only
    question_schema: dict | None = None  # question only: the ACP form elicitation schema
    timeout_s: int | None = Field(None, ge=1)  # the runner denies it by itself this long after asking


ResolvedBy = Literal["person", "policy", "timeout", "turn_end"]


class RequestResolved(BaseModel):
    """request.resolved: how a request ended, and who ended it. Emitted once per request_id."""

    request_id: str
    outcome: Literal["allowed", "denied", "answered", "cancelled"]
    option_id: str | None = None
    by: ResolvedBy
    answer_id: str | None = None  # the command that answered it; set exactly when by is "person"
    actor: str | None = None

    @model_validator(mode="after")
    def _person_names_the_answer(self) -> RequestResolved:
        if (self.by == "person") != (self.answer_id is not None):
            raise ValueError("a person's resolution names its answer_id, and only a person's does")
        return self


class SessionSettingsApplied(BaseModel):
    """session.settings: what the agent now runs with, for one settings rev."""

    rev: int
    settings: LiveSettings
    applied: bool
    reason: str = ""  # why not applied, e.g. "model not offered by the agent"
    available_modes: tuple[Mode, ...] = ()
    available_models: tuple[str, ...] = ()


class AgentRestarted(BaseModel):
    """agent.restarted: the runner killed and respawned the agent (cancel ignored, or the process died)."""

    reason: str
    reloaded: bool  # the ACP session was resumed; False = the next prompt carries history briefs


EVENT_PAYLOADS: Mapping[str, type[BaseModel]] = MappingProxyType({
    "user.message": UserMessage,
    "agent.text": AgentText,
    "agent.thought": AgentText,
    "agent.tool_call": AgentToolCall,
    "agent.plan": AgentPlan,
    "request.opened": RequestOpened,
    "request.resolved": RequestResolved,
    "session.settings": SessionSettingsApplied,
    "agent.restarted": AgentRestarted,
})


# --------------------------------------------------------------------------- live directives (ingest -> runner)


class AllowRule(BaseModel):
    """A person's "allow always", kept for the task so a retried attempt does not ask again. title_prefix is the
    rule_prefix of the request it answered. It covers a later request of the same kind whose key starts with it
    word for word: "npm test" covers "npm test --watch", never "npm testing"."""

    model_config = ConfigDict(frozen=True)
    tool_kind: ToolKind
    title_prefix: str = Field(min_length=1)

    def matches(self, tool_kind: str | None, key: str | None) -> bool:
        words = self.title_prefix.split()
        return bool(words) and key is not None and tool_kind == self.tool_kind and key.split()[:len(words)] == words


class ApplySettings(BaseModel):
    model_config = ConfigDict(frozen=True)
    rev: int  # the runner applies a rev once, and never one older than it runs with
    settings: LiveSettings


Decision = Literal["allow_once", "allow_always", "deny", "answer"]


class Answer(BaseModel):
    """A person's answer to one open request. The runner resolves each request_id once."""

    model_config = ConfigDict(frozen=True)
    answer_id: str  # the command id; request.resolved carries it back
    request_id: str
    decision: Decision
    option_id: str | None = None  # the agent's option, picked by the API; None for a question or an optionless deny
    values: dict | None = None  # a question's answer
    reason: str = ""  # a deny's reason
    actor: str


class Steer(BaseModel):
    """A message that joins the running turn. Delivered once per attempt, only while turn_no runs."""

    model_config = ConfigDict(frozen=True)
    steer_id: str
    turn_no: int
    text: str
    actor: str


TurnDirective = Annotated[RunTurn | Interrupt | Close, Field(discriminator="kind")]


class DirectiveSet(BaseModel):
    """The attempt's whole desired state, recomputed by domain.directives_for whenever a row behind it changes and
    pushed whole over the link. The runner keys every item by its identity (rev, rule, answer_id, steer_id,
    turn_no), so a resent set is a no-op and a reconnect needs no catch-up. It applies a person's answers first and
    the agent's own settings change last, so a slow agent delays no answer or interrupt. A turn of None is the long
    poll's Wait."""

    model_config = ConfigDict(frozen=True)
    settings: ApplySettings
    rules: tuple[AllowRule, ...] = ()
    answers: tuple[Answer, ...] = ()
    steers: tuple[Steer, ...] = ()
    turn: TurnDirective | None = None


# --------------------------------------------------------------------------- the link (runner <-> ingest WS)
# The runner dials one WebSocket to ingest with "Authorization: Bearer <grant>" and LINK_KEY_HEADER on the upgrade.
# 401 = a bad grant or link key.
# 410 at the upgrade, or LINK_GONE later, = the attempt is no longer the task's live one: exit 0 without a
# FinalReport, as today. GET /input and the report PUTs stay plain HTTP, with the same two headers.

LINK_PATH = "/internal/v1/attempts/{task_id}/{attempt_no}/link"
LINK_SUPERSEDED = 4409  # a newer link for this attempt took over (attempt.link_epoch moved on)
LINK_GONE = 4410
DELTA_MAX_CHARS = 4096  # one Delta rides a Postgres NOTIFY across replicas; longer text splits into several frames


class Hello(BaseModel):
    """The runner's first frame on every connect."""

    type: Literal["hello"] = "hello"
    v: Literal[3] = 3
    current: int | None  # the turn it is running
    ready: bool
    signed_in: bool | None = None  # subscription only


class LinkState(BaseModel):
    """Sent on change, and as the heartbeat: whenever HEARTBEAT_S (10 s) passed since the runner's last frame,
    changed or not, so an idle runner still moves runner_seen_at, which only an inbound frame moves."""

    type: Literal["state"] = "state"
    current: int | None
    ready: bool
    signed_in: bool | None = None


EVENTS_PER_BATCH_MAX = 100  # the runner sends at most this many per Events frame; ingest refuses each one past it


class Events(BaseModel):
    """A durable batch, of at most EVENTS_PER_BATCH_MAX events. Ingest dedupes on (task, attempt, seq), so the runner
    resends every unacked event after a reconnect."""

    type: Literal["events"] = "events"
    events: tuple[RunnerEvent, ...] = Field(min_length=1)


DeltaKind = Literal["text", "thought"]


class Delta(BaseModel):
    """Ephemeral: never stored, dropped while the link is down. A durable chunk covering the same offsets follows."""

    type: Literal["delta"] = "delta"
    turn_no: int
    stream: str  # "m:<id>", the agent.text or agent.thought block it previews
    kind: DeltaKind
    offset: int = Field(ge=0)
    text: str = Field(min_length=1, max_length=DELTA_MAX_CHARS)


RunnerFrame = Annotated[Hello | LinkState | Events | Delta, Field(discriminator="type")]


class Directives(BaseModel):
    type: Literal["directives"] = "directives"
    set: DirectiveSet


class Ack(BaseModel):
    type: Literal["ack"] = "ack"
    upto_seq: int  # every event this link sent with seq <= upto_seq is committed; the runner drops them


IngestFrame = Annotated[Directives | Ack, Field(discriminator="type")]
