"""Deltas to src/aidlc/egress_proxy.py, src/aidlc/dispatch/reconciler.py and src/aidlc/gateway/app.py.

All three read the same routes and EGRESS table, so a new vendor host is one edit in contracts.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from .contracts import AGENTS, AgentKind, BROKER_EGRESS_HOSTS, BROKER_PROXY_PORT, EGRESS, Credential, Plan, Route
from .domain import AttemptGrant, Scope, Waiting, owner_cap, scopes_for

# --------------------------------------------------------------------------- egress-proxy: one process, one allowlist per port


def allowlists() -> Mapping[int, tuple[str, ...]]:
    """port -> hosts, derived. Each pool's NetworkPolicy allows only its own port, so the port a CONNECT
    arrives on identifies the profile without any proxy auth, and no token sits in the owner's shell."""
    lists = {e.proxy_port: e.hosts for e in EGRESS.values() if e.proxy_port is not None}
    lists[BROKER_PROXY_PORT] = BROKER_EGRESS_HOSTS
    return lists


async def serve(ports: Mapping[int, tuple[str, ...]]) -> None:
    """One asyncio server per port, each calling the existing `handle(reader, writer, hosts)` with its own
    list. Still CONNECT-only, 443 only, and TLS is never terminated."""
    raise NotImplementedError


# --------------------------------------------------------------------------- reconciler


def waiting_entry(tenant: str, owner: str, task_id: str, created_at: datetime, agent, plan: Plan) -> Waiting:
    return Waiting(task_id, created_at, scopes_for(tenant, owner, agent, plan))


def caps(tenant_quota: Mapping[str, int], tenant_sub_max: Mapping[str, int], owner_scopes: set[Scope]) -> dict[Scope, int]:
    """Tenant scopes from max_concurrent as today; each owner scope from owner_cap(agent, tenant setting)."""
    out: dict[Scope, int] = {("tenant", t): q for t, q in tenant_quota.items()}
    for scope in owner_scopes:
        _, tenant, _owner, agent = scope
        out[scope] = owner_cap(AgentKind(agent), tenant_sub_max[tenant])
    return out


def runner_env(base: Mapping[str, str], grant: str, route: Route, broker_url: str, proxy_host: str) -> dict[str, str]:
    """RunnerEnv.for_attempt, derived from the route instead of a vendor flag:
    GATEWAY_URL always (the stub and company routes use it), BROKER_URL when route.credential.from_broker,
    EGRESS_PROXY_URL when the route's egress profile has a proxy port."""
    raise NotImplementedError


def mint_grant(task_id: str, attempt_no: int, sandbox_id: str, tenant: str, owner: str, spec, exp: int) -> AttemptGrant:
    """_start_runner: owner = run.owner, plan = spec.agent.plan. Still minted only after the bind."""
    return AttemptGrant(task_id=task_id, attempt_no=attempt_no, sandbox_id=sandbox_id, tenant=tenant, owner=owner,
                        agent=spec.agent.kind, plan=spec.agent.plan, max_budget_usd=spec.agent.max_budget_usd, exp=exp)


# EnsureSandbox: pool = spec.agent.route.pool (was AGENTS[kind].pool).


# --------------------------------------------------------------------------- gateway


def route_allowed(grant: AttemptGrant, path: str) -> bool:
    """Company plan and GATEWAY_GRANT routes only. A subscription grant never spends company keys, even if a
    subscription sandbox could reach the gateway (its NetworkPolicy does not allow it)."""
    route = AGENTS[grant.agent].route(grant.plan)
    if grant.plan is not Plan.COMPANY or route.credential is not Credential.GATEWAY_GRANT:
        return False
    raise NotImplementedError  # then today's WIRE_PATHS[route.wire] check


# GET /v1/vendor-credentials/{agent} is deleted: the broker's COMPANY_KEY source replaces it.
