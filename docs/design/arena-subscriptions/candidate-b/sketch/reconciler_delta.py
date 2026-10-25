"""Delta to src/aidlc/dispatch/reconciler.py, store.py (ReconcilerStore.load), grant.py, gateway/app.py, egress_proxy.py.

The reconciler stays free of credentials: it never sees a seat, a blob, a KEK or the broker. It signs a grant that
says whose attempt this is, picks the pool from the route, and tells the runner where the broker is.
"""
from __future__ import annotations

from aidlc.contracts import AGENTS
from aidlc.dispatch.domain import AttemptRef

from .contracts_delta import EGRESS, AuthMode, Credential, Route

# --------------------------------------------------------------------------- reconciler


class RunnerEnvDelta:
    """RunnerEnv.for_attempt (CHANGED): takes the Route, not `vendor_egress: bool`."""

    def for_attempt(self, grant: str, route: Route, stores_credential: bool) -> dict[str, str]:
        """Today's keys, plus:
        EGRESS_PROXY_URL = f"{proxy_host}:{EGRESS[route.egress].proxy_port}"  when that rule has a proxy (this vendor's port only)
        BROKER_URL       = broker_url                                          iff stores_credential (Codex, Copilot, Kiro)
        and GATEWAY_URL is omitted when route.credential is USER_SEAT: a subscription runner is told nothing about the gateway."""
        raise NotImplementedError


def pool_for(spec_agent_kind, auth: AuthMode) -> str:
    """EnsureSandbox: `AGENTS[kind].route(auth).pool` replaces `AGENTS[kind].pool`."""
    return AGENTS[spec_agent_kind].route(auth).pool


async def start_runner_edits() -> None:
    """_start_runner: AttemptGrant(..., owner=spec.owner, auth=spec.agent.auth, purpose=spec.purpose,
    vendor_key=(route.credential is Credential.VENDOR_KEY), max_budget_usd=...). A subscription grant is otherwise identical:
    ed25519, bound to the sandbox id, expiring session_timeout + slack. Admission: snapshots() builds Waiting(..., seat=seat_key(...))
    and seat_live from bound attempts without an outcome, grouped by SeatKey, and calls the new admit()."""
    raise NotImplementedError


# --------------------------------------------------------------------------- gateway and proxy


def gateway_edits() -> None:
    """llm-gateway: _grant() rejects grant.auth is SUBSCRIPTION on /v1/messages, /v1/responses and /v1/vendor-credentials/*
    with 403 "subscription grants do not spend company keys". GatewayHealth and `agent_available` are untouched and used
    for gateway mode only. The keda_active_attempts view counts only gateway-mode attempts, so a day of subscription
    sessions lets the gateway scale to zero."""
    raise NotImplementedError


def egress_proxy_edits() -> None:
    """egress_proxy.py: allowlist() returns {port: hosts} from EGRESS (one listener per profile with a proxy_port); `handle`
    checks the host against the allowlist of the port the connection arrived on. Still CONNECT-only, still no TLS termination:
    the proxy cannot read, add or swap a header, so it cannot touch a vendor credential even if it were compromised."""
    raise NotImplementedError
