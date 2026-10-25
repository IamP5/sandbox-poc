"""Delta to src/aidlc/contracts.py. Marks: NEW, CHANGED (replaces the existing definition), UNCHANGED (omitted).

One idea: an agent has a *route* per auth mode. `AGENTS[kind].route(auth)` answers "which credential does the
sandbox hold, and which egress profile (so which pool, proxy port and host list) does it run in". The API's
gate, the reconciler's pool choice, the egress-proxy allowlist, the NetworkPolicy render and the runner's
adapter all read that one answer. Nothing else in the codebase learns the word "subscription" except
`seats.py` (policy), `broker.py` (storage) and `runner_seat.py` (the sandbox side).
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from aidlc.contracts import AgentKind, Credential as _Credential, Wire  # noqa: F401  (UNCHANGED names)

# --------------------------------------------------------------------------- auth mode (NEW)


class AuthMode(StrEnum):
    GATEWAY = "gateway"  # today: the per-attempt grant is the API key, llm-gateway holds the company key
    SUBSCRIPTION = "subscription"  # the requester's own vendor plan; the CLI talks to the vendor directly


class Storage(StrEnum):
    NONE = "none"  # the credential exists only inside the owner's sandbox and dies with it (Claude)
    SEALED = "sealed"  # credential-broker keeps it, envelope-encrypted, as an opaque blob


class Connect(StrEnum):
    """Exactly one way per vendor to get a credential into existence. No vendor has two."""

    IN_SESSION = "in_session"  # the owner signs in at the session terminal every time (Claude)
    ENROLL = "enroll"  # a work-less session in which the owner runs the vendor's own login; the runner captures it (Codex)
    PASTE = "paste"  # the owner pastes a key the vendor issued to them, browser -> broker, never via the app (Copilot, Kiro)


class ArtifactKind(StrEnum):
    FILE = "file"  # path relative to the runner's HOME, mode 0600
    ENV = "env"  # variable in the agent child's env only; never the runner's


@dataclass(frozen=True)
class Artifact:
    """One piece of a vendor credential as it exists inside a sandbox. The broker stores a dict
    {f"{kind}:{name}": value} and never looks inside. Install, capture, redact and validate all read this list."""

    kind: ArtifactKind
    name: str
    readable: bool = True  # False = the runner may stat it, never read it (Claude: we must not collect it)

    @property
    def key(self) -> str:
        return f"{self.kind.value}:{self.name}"


# --------------------------------------------------------------------------- egress (CHANGED: enum members + one table)


class EgressProfile(StrEnum):
    GATEWAY_ONLY = "sandbox"  # DNS, git, gateway, ingest (UNCHANGED)
    CLAUDE = "sandbox-claude"  # CHANGED: today's single VENDOR_PROXY is split per vendor, so a Claude sandbox
    CODEX = "sandbox-codex"  # cannot CONNECT to Codex's hosts or to the broker
    COPILOT = "sandbox-copilot"
    KIRO = "sandbox-kiro"  # today's VENDOR_PROXY, renamed; company-key and subscription Kiro share it


@dataclass(frozen=True)
class EgressRule:
    pool: str  # OpenSandbox Pool; its pod label aidlc.io/egress=<profile value> selects the NetworkPolicy
    proxy_port: int | None  # egress-proxy listens once per profile; None = no proxy
    hosts: tuple[str, ...]  # CONNECT allowlist on 443; leading "." = the domain and its subdomains
    broker: bool  # NetworkPolicy lets this pool reach credential-broker:8083


EGRESS: Mapping[EgressProfile, EgressRule] = MappingProxyType({
    EgressProfile.GATEWAY_ONLY: EgressRule("aidlc-runner", None, (), broker=False),
    # No route to the broker: a Claude credential cannot be checked in even by a buggy runner. Structural, not policy.
    EgressProfile.CLAUDE: EgressRule("aidlc-runner-claude", 3141, (".anthropic.com", ".claude.com", ".claude.ai"), broker=False),
    EgressProfile.CODEX: EgressRule("aidlc-runner-codex", 3142, (".chatgpt.com", ".openai.com"), broker=True),
    EgressProfile.COPILOT: EgressRule("aidlc-runner-copilot", 3143, (".github.com", ".githubcopilot.com"), broker=True),
    EgressProfile.KIRO: EgressRule("aidlc-runner-kiro", 3144, (".kiro.dev", ".amazonaws.com"), broker=True),
})
# Rendered into: egress-proxy listeners, the per-pool NetworkPolicies, the Pool CRs (deploy/render_egress.py).
# tests/test_registry.py renders them and fails the build if deploy/ drifts from this table.


# --------------------------------------------------------------------------- the subscription profile (NEW)


@dataclass(frozen=True)
class SubscriptionProfile:
    """How one agent runs on the requester's own plan. Everything that differs per vendor is data here."""

    connect: Connect
    storage: Storage
    rotates: bool  # the CLI rewrites its own credential (refresh-token rotation): one live holder, write-back
    max_live_per_owner: int  # live attempts per (tenant, owner, agent); `admit` queues the rest
    egress: EgressProfile
    artifacts: tuple[Artifact, ...]
    terms_url: str
    disclosure_version: str  # bump to force every owner to consent again
    tenant_attestation: str | None  # what a tenant admin must attest before enabling ("anthropic_commercial_terms")
    paste_prefixes: tuple[str, ...] = ()  # PASTE only: accepted key prefixes (boundary check; the vendor decides validity)
    default_model: str | None = None  # None = pass no --model: the plan decides what the account may use

    def __post_init__(self) -> None:
        if self.storage is Storage.NONE:
            assert self.connect is Connect.IN_SESSION and not any(a.readable for a in self.artifacts), "unstored => never read"
        else:
            assert self.connect in (Connect.ENROLL, Connect.PASTE) and all(a.readable for a in self.artifacts)
        if self.rotates:
            assert self.storage is Storage.SEALED and self.max_live_per_owner == 1, "a rotating credential has one holder"
        assert (self.connect is Connect.PASTE) == bool(self.paste_prefixes)

    @property
    def batch_allowed(self) -> bool:
        """Unattended runs need a credential that exists without a human present: that means stored."""
        return self.storage is Storage.SEALED


SUBSCRIPTIONS: Mapping[AgentKind, SubscriptionProfile] = MappingProxyType({
    AgentKind.CLAUDE_CODE: SubscriptionProfile(
        Connect.IN_SESSION, Storage.NONE, rotates=False, max_live_per_owner=2, egress=EgressProfile.CLAUDE,
        artifacts=(Artifact(ArtifactKind.FILE, ".claude/.credentials.json", readable=False),),
        terms_url="https://code.claude.com/docs/en/legal-and-compliance", disclosure_version="2026-10-25.1",
        tenant_attestation="anthropic_commercial_terms"),
    AgentKind.CODEX: SubscriptionProfile(
        Connect.ENROLL, Storage.SEALED, rotates=True, max_live_per_owner=1, egress=EgressProfile.CODEX,
        artifacts=(Artifact(ArtifactKind.FILE, ".codex/auth.json"),),
        terms_url="https://learn.chatgpt.com/docs/auth/ci-cd-auth", disclosure_version="2026-10-25.1", tenant_attestation=None),
    AgentKind.COPILOT: SubscriptionProfile(
        Connect.PASTE, Storage.SEALED, rotates=False, max_live_per_owner=3, egress=EgressProfile.COPILOT,
        artifacts=(Artifact(ArtifactKind.ENV, "COPILOT_GITHUB_TOKEN"),),
        terms_url="https://docs.github.com/en/site-policy/github-terms/github-terms-of-service",
        disclosure_version="2026-10-25.1", tenant_attestation=None,
        paste_prefixes=("github_pat_", "gho_", "ghu_")),  # ghp_ classic tokens are refused by the CLI, so refuse at the door
    AgentKind.KIRO: SubscriptionProfile(
        Connect.PASTE, Storage.SEALED, rotates=False, max_live_per_owner=2, egress=EgressProfile.KIRO,
        artifacts=(Artifact(ArtifactKind.ENV, "KIRO_API_KEY"),),
        terms_url="https://kiro.dev/license/", disclosure_version="2026-10-25.1", tenant_attestation=None,
        paste_prefixes=("ksk_",)),
})


# --------------------------------------------------------------------------- route (NEW) and AgentProfile (CHANGED)


class Credential(StrEnum):  # CHANGED: one member added
    GATEWAY_GRANT = "gateway_grant"
    VENDOR_KEY = "vendor_key"  # company Kiro key through the gateway, tenant opt-in (UNCHANGED)
    USER_SEAT = "user_seat"  # the owner's own plan; nothing of ours is the agent's API key


@dataclass(frozen=True)
class Route:
    credential: Credential
    egress: EgressProfile

    @property
    def pool(self) -> str:
        return EGRESS[self.egress].pool


# AgentProfile (CHANGED): drop `egress_hosts` (moved to EGRESS), add `subscription` and `route`.
#
#   subscription: SubscriptionProfile | None = None     # filled from SUBSCRIPTIONS; STUB has none
#
#   def route(self, auth: AuthMode) -> Route:
#       if auth is AuthMode.GATEWAY:
#           return Route(self.credential, self.egress)
#       if self.subscription is None:
#           raise ValueError(f"{self.kind} has no subscription mode")
#       return Route(Credential.USER_SEAT, self.subscription.egress)
#
# AGENTS pins (tests): set(SUBSCRIPTIONS) <= set(AgentKind); every EgressProfile used has an EGRESS rule;
# every EGRESS pool has a Pool CR, NetworkPolicy and proxy listener in deploy/.


# --------------------------------------------------------------------------- AgentSpec (CHANGED: one field)


class AgentSpec(BaseModel):
    model_config = ConfigDict(frozen=True)
    kind: AgentKind = AgentKind.STUB
    auth: AuthMode = AuthMode.GATEWAY  # NEW
    model: str | None = None
    max_turns: int = Field(40, ge=1, le=500)
    max_budget_usd: float = Field(5.0, gt=0, le=200)  # gateway mode only: a plan's spend never passes our gateway
    stub_sleep_s: int = Field(2, ge=0, le=3600)

    @model_validator(mode="after")
    def _subscription_exists(self) -> "AgentSpec":
        if self.auth is AuthMode.SUBSCRIPTION and self.kind not in SUBSCRIPTIONS:
            raise ValueError(f"{self.kind.value} has no subscription mode")
        return self

    @property
    def resolved_model(self) -> str | None:
        """None only in subscription mode with no explicit model: adapters then pass no --model."""
        if self.model:
            return self.model
        if self.auth is AuthMode.SUBSCRIPTION:
            return SUBSCRIPTIONS[self.kind].default_model
        raise NotImplementedError("gateway mode: AGENTS[self.kind].default_model, as today")


# --------------------------------------------------------------------------- outcomes the owner must act on (NEW)

# TurnStatus (CHANGED): add "blocked". It is not infra (no retry), not agent_failed (the agent did nothing wrong).
TurnStatus = Literal["succeeded", "agent_failed", "capped", "timed_out", "interrupted", "infra", "blocked"]


class Blocker(BaseModel):
    """Why a turn stopped for a reason only the owner can fix. Carried on TurnReport and shown on TaskView."""

    model_config = ConfigDict(frozen=True)
    kind: Literal["credential_expired", "limit_reached", "not_entitled"]
    window: Literal["session", "weekly", "credits", "unknown"] | None = None  # limit_reached only
    resets_at: datetime | None = None  # limit_reached, when the vendor said
    detail: str = Field("", max_length=500)  # the vendor's own words, redacted by the runner


# TurnReport (CHANGED): + `blocker: Blocker | None = None`; status "blocked" iff blocker is set (validator).
# RunnerInput (CHANGED): + `purpose: Purpose` (domain_delta.py). EventType (CHANGED): + credential.required,
# credential.ready, credential.expired, credential.checked_in.
# AttemptGrant (CHANGED, aidlc/grant.py): + owner: str, auth: AuthMode, purpose: Purpose. The gateway answers 403 to any
# grant with auth == SUBSCRIPTION on its LLM routes and on /v1/vendor-credentials/*: a seat never spends company keys.
