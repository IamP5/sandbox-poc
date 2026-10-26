"""The pure subscription core: profiles and egress, the owner-only table, TaskSpec rules, seat policy, and the
per-profile deploy rendering."""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from aidlc.contracts import (
    AGENTS,
    EGRESS,
    STUB_IN_SESSION,
    SUBSCRIPTIONS,
    AgentKind,
    AgentSpec,
    Artifact,
    ArtifactKind,
    AuthMode,
    Blocker,
    Connect,
    Credential,
    EgressProfile,
    Purpose,
    RepoRef,
    Storage,
    SubscriptionProfile,
    TurnReport,
)
from aidlc.disclosures import DISCLOSURES
from aidlc.dispatch.domain import Act, Actor, SeatKey, TaskSpec, authorize, authorize_seat
from aidlc.egress_proxy import listeners
from aidlc.egress_render import (
    BROKER_CA_DIR,
    DEPLOY,
    EGRESS_LABEL,
    SANDBOX_HOME,
    broker_clients,
    network_policy,
    pool_meta,
    proxy_service,
    render,
    runner_env,
)
from aidlc.seats import (
    GrantFacts,
    Holder,
    Refusal,
    SeatEvent,
    SeatState,
    SeatStatus,
    TenantSubscription,
    may_checkin,
    may_checkout,
    next_state,
    refuse_deposit,
    refuse_start,
)
T0 = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
OWNER, MATE, ADMIN = Actor("u-17"), Actor("u-42"), Actor("u-99", admin=True)
ALL_PROFILES = (*SUBSCRIPTIONS.values(), STUB_IN_SESSION)


def sub_spec(kind: AgentKind = AgentKind.CODEX, *, interactive: bool = True, owner: str = "u-17", **kw) -> TaskSpec:
    agent = kw.pop("agent", None) or AgentSpec(kind=kind, auth=AuthMode.SUBSCRIPTION)
    repo = kw.pop("repo", RepoRef(name="demo"))
    instruction = kw.pop("instruction", None if kw.get("purpose") is Purpose.ENROLL else "go")
    return TaskSpec(key="k", repo=repo, instruction=instruction, interactive=interactive, owner=owner, agent=agent, **kw)


# --------------------------------------------------------------------------- contracts


def test_registry_still_covers_every_agent_kind():
    assert set(AGENTS) == set(AgentKind)
    assert set(SUBSCRIPTIONS) <= set(AgentKind)


def test_an_unstored_profile_with_a_readable_artifact_is_rejected():
    with pytest.raises(ValueError):
        SubscriptionProfile(Connect.IN_SESSION, Storage.NONE, rotates=False, max_live_per_owner=2,
                            egress=EgressProfile.ANTHROPIC, artifacts=(Artifact(ArtifactKind.FILE, ".claude/.credentials.json"),),
                            terms_url="x", disclosure_version="1")


def test_an_unstored_profile_in_a_pool_that_reaches_the_broker_is_rejected():
    with pytest.raises(ValueError):
        SubscriptionProfile(Connect.IN_SESSION, Storage.NONE, rotates=False, max_live_per_owner=2,
                            egress=EgressProfile.OPENAI,
                            artifacts=(Artifact(ArtifactKind.FILE, ".claude/.credentials.json", readable=False),),
                            terms_url="x", disclosure_version="1")


def test_a_rotating_profile_has_one_live_holder():
    with pytest.raises(ValueError):
        SubscriptionProfile(Connect.ENROLL, Storage.SEALED, rotates=True, max_live_per_owner=2, egress=EgressProfile.OPENAI,
                            artifacts=(Artifact(ArtifactKind.FILE, ".codex/auth.json"),), terms_url="x", disclosure_version="1")


def test_every_subscription_egress_has_a_rule_and_claude_cannot_reach_the_broker():
    for profile in ALL_PROFILES:
        assert profile.egress in EGRESS
    claude = SUBSCRIPTIONS[AgentKind.CLAUDE_CODE]
    assert EGRESS[claude.egress].broker is False
    assert claude.storage is Storage.NONE and not claude.batch_allowed
    assert all(not a.readable for a in claude.artifacts)


def test_per_vendor_shape_matches_the_spec():
    live = {k: p.max_live_per_owner for k, p in SUBSCRIPTIONS.items() if k is not AgentKind.STUB}
    assert live == {AgentKind.CLAUDE_CODE: 2, AgentKind.CODEX: 1, AgentKind.COPILOT: 3, AgentKind.KIRO: 2}
    assert SUBSCRIPTIONS[AgentKind.COPILOT].paste_prefixes == ("github_pat_",)
    assert SUBSCRIPTIONS[AgentKind.KIRO].paste_prefixes == ("ksk_",)
    stub = SUBSCRIPTIONS[AgentKind.STUB]
    assert (stub.connect, stub.storage, stub.rotates) == (Connect.ENROLL, Storage.SEALED, True)
    assert EGRESS[stub.egress].pool not in {EGRESS[p.egress].pool for k, p in SUBSCRIPTIONS.items() if k is not AgentKind.STUB}


@pytest.mark.parametrize("kind", list(AgentKind))
def test_gateway_routes_are_unchanged(kind):
    route = AgentSpec(kind=kind).route
    expected = ("aidlc-runner-vendor", Credential.VENDOR_KEY) if kind is AgentKind.KIRO else ("aidlc-runner", Credential.GATEWAY_GRANT)
    assert (route.pool, route.credential) == expected


def test_subscription_routes_use_the_owners_seat_and_the_vendor_pool():
    pools = {k: AgentSpec(kind=k, auth=AuthMode.SUBSCRIPTION).route for k in SUBSCRIPTIONS}
    assert {k: r.pool for k, r in pools.items()} == {
        AgentKind.CLAUDE_CODE: "aidlc-runner-anthropic", AgentKind.CODEX: "aidlc-runner-openai",
        AgentKind.COPILOT: "aidlc-runner-github", AgentKind.KIRO: "aidlc-runner-vendor", AgentKind.STUB: "aidlc-runner-stub",
    }
    assert all(r.credential is Credential.USER_SEAT for r in pools.values())
    in_session = AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION, stub_in_session=True)
    assert in_session.subscription is STUB_IN_SESSION and in_session.route.pool == "aidlc-runner-anthropic"


def test_agent_spec_knobs_belong_to_their_mode():
    assert AgentSpec(kind=AgentKind.COPILOT, auth=AuthMode.SUBSCRIPTION, max_ai_credits=30).max_ai_credits == 30
    for bad in (dict(kind=AgentKind.COPILOT, auth=AuthMode.SUBSCRIPTION, max_ai_credits=29),
                dict(kind=AgentKind.COPILOT, max_ai_credits=50),
                dict(kind=AgentKind.CODEX, auth=AuthMode.SUBSCRIPTION, max_ai_credits=50),
                dict(kind=AgentKind.STUB, stub_in_session=True)):
        with pytest.raises(ValidationError):
            AgentSpec(**bad)


def test_blocked_turn_reports_carry_a_blocker_and_only_they_do():
    TurnReport(turn_no=1, status="blocked", blocker=Blocker(kind="limit_reached", resets_at=T0))
    with pytest.raises(ValidationError):
        TurnReport(turn_no=1, status="blocked")
    with pytest.raises(ValidationError):
        TurnReport(turn_no=1, status="succeeded", blocker=Blocker(kind="credential_expired"))


# --------------------------------------------------------------------------- the owner-only table


TASK_ACTS = [a for a in Act if a not in (Act.REVOKE_SEAT, Act.READ_AUDIT)]


@pytest.mark.parametrize("act", TASK_ACTS)
def test_owner_may_do_everything_and_a_teammate_only_reads(act):
    spec = sub_spec()
    assert authorize(spec, OWNER, act) is None
    denied = authorize(spec, MATE, act)
    assert (denied is None) == (act is Act.READ)
    if denied is not None:
        assert denied.code == "not_owner"


@pytest.mark.parametrize("act", TASK_ACTS)
def test_admin_may_only_stop_a_subscription_session(act):
    assert (authorize(sub_spec(), ADMIN, act) is None) == (act in (Act.CLOSE, Act.CANCEL, Act.READ))


@pytest.mark.parametrize("act", list(Act))
def test_gateway_tasks_keep_todays_rules(act):
    gateway = TaskSpec(key="k", repo=RepoRef(name="demo"), instruction="go", interactive=True)
    assert authorize(gateway, MATE, act) is None


def test_seat_revoke_and_audit_are_the_owners_or_an_admins():
    seat = SeatKey("acme", "u-17", AgentKind.CODEX)
    for act in (Act.REVOKE_SEAT, Act.READ_AUDIT):
        assert authorize_seat(seat, OWNER, act) is None
        assert authorize_seat(seat, ADMIN, act) is None
        assert authorize_seat(seat, MATE, act) is not None


# --------------------------------------------------------------------------- TaskSpec rules


def test_a_subscription_needs_a_person():
    with pytest.raises(ValidationError, match="subscription_needs_user"):
        sub_spec(owner="app")


def test_claude_on_a_subscription_is_interactive_and_runs_one_attempt():
    with pytest.raises(ValidationError):
        sub_spec(AgentKind.CLAUDE_CODE, interactive=False)
    with pytest.raises(ValidationError):
        sub_spec(AgentKind.CLAUDE_CODE, max_attempts=2)
    assert sub_spec(AgentKind.CLAUDE_CODE).attempts_allowed == 1
    assert sub_spec(AgentKind.CLAUDE_CODE, max_attempts=1).attempts_allowed == 1


def test_stored_vendors_may_run_batch_and_keep_the_default_retries():
    assert sub_spec(AgentKind.CODEX, interactive=False).attempts_allowed == 2
    assert TaskSpec(key="k", repo=RepoRef(name="demo"), instruction="go").attempts_allowed == 2


def test_enroll_rules():
    enroll = sub_spec(AgentKind.CODEX, repo=None, purpose=Purpose.ENROLL)
    assert enroll.purpose is Purpose.ENROLL
    for bad in (
        dict(kind=AgentKind.COPILOT, repo=None, purpose=Purpose.ENROLL),  # pasted, not enrolled
        dict(kind=AgentKind.CLAUDE_CODE, repo=None, purpose=Purpose.ENROLL),  # signed in every session
        dict(kind=AgentKind.CODEX, repo=None, purpose=Purpose.ENROLL, interactive=False),
        dict(kind=AgentKind.CODEX, purpose=Purpose.ENROLL),  # an enrollment has no repo
        dict(kind=AgentKind.CODEX, repo=None),  # work needs a repo
        dict(kind=AgentKind.CODEX, instruction=None),  # and an instruction
        dict(kind=AgentKind.CODEX, repo=None, purpose=Purpose.ENROLL, instruction="go"),  # an enrollment takes no turn
    ):
        with pytest.raises(ValidationError):
            sub_spec(**bad)
    with pytest.raises(ValidationError):
        TaskSpec(key="k", instruction="go", purpose=Purpose.ENROLL, interactive=True)  # gateway mode has nothing to enroll


# --------------------------------------------------------------------------- seats


CODEX = SeatKey("acme", "u-17", AgentKind.CODEX)
ENABLED = TenantSubscription("acme", AgentKind.CODEX, enabled=True, allow_batch=True, attested_by=None, attested_at=None)
DISCLOSURE = SUBSCRIPTIONS[AgentKind.CODEX].disclosure_version


def seat(state: SeatState = SeatState.CONNECTED, consent: str | None = DISCLOSURE, key: SeatKey = CODEX) -> SeatStatus:
    return SeatStatus(key=key, state=state, generation=3, consent_version=consent)


def test_refuse_start_first_failing_rule_wins():
    spec = sub_spec()
    assert refuse_start(spec, OWNER, ENABLED, seat()) is None
    assert refuse_start(spec, MATE, ENABLED, seat()) is Refusal.NOT_A_PERSON
    assert refuse_start(spec, OWNER, None, seat()) is Refusal.TENANT_DISABLED
    no_batch = TenantSubscription("acme", AgentKind.CODEX, True, allow_batch=False, attested_by=None, attested_at=None)
    assert refuse_start(sub_spec(interactive=False), OWNER, no_batch, seat()) is Refusal.BATCH_DISABLED
    assert refuse_start(spec, OWNER, ENABLED, seat(consent="old")) is Refusal.CONSENT_REQUIRED
    assert refuse_start(spec, OWNER, ENABLED, seat(SeatState.EXPIRED)) is Refusal.SEAT_EXPIRED
    assert refuse_start(spec, OWNER, ENABLED, seat(SeatState.REVOKED)) is Refusal.SEAT_NOT_CONNECTED
    enroll = sub_spec(repo=None, purpose=Purpose.ENROLL)
    assert refuse_start(enroll, OWNER, ENABLED, seat(SeatState.NOT_CONNECTED)) is None


def test_claude_needs_the_tenants_attestation_but_no_stored_seat():
    claude = sub_spec(AgentKind.CLAUDE_CODE)
    key = SeatKey("acme", "u-17", AgentKind.CLAUDE_CODE)
    unattested = TenantSubscription("acme", AgentKind.CLAUDE_CODE, True, False, attested_by=None, attested_at=None)
    attested = TenantSubscription("acme", AgentKind.CLAUDE_CODE, True, False, attested_by="u-99", attested_at=T0)
    status = SeatStatus(key=key, state=SeatState.NOT_CONNECTED, generation=0,
                        consent_version=SUBSCRIPTIONS[AgentKind.CLAUDE_CODE].disclosure_version)
    assert refuse_start(claude, OWNER, unattested, status) is Refusal.TENANT_DISABLED
    assert refuse_start(claude, OWNER, attested, status) is None


def test_refuse_deposit():
    kiro = SeatKey("acme", "u-17", AgentKind.KIRO)
    on = TenantSubscription("acme", AgentKind.KIRO, enabled=True, allow_batch=False, attested_by=None, attested_at=None)
    consented = SeatStatus(key=kiro, state=SeatState.NOT_CONNECTED, generation=0,
                           consent_version=SUBSCRIPTIONS[AgentKind.KIRO].disclosure_version)
    assert refuse_deposit(kiro, OWNER, on, consented) is None
    assert refuse_deposit(kiro, MATE, on, consented) is Refusal.NOT_A_PERSON
    assert refuse_deposit(kiro, Actor("app"), on, consented) is Refusal.NOT_A_PERSON
    assert refuse_deposit(kiro, OWNER, None, consented) is Refusal.TENANT_DISABLED
    assert refuse_deposit(kiro, OWNER, on, None) is Refusal.CONSENT_REQUIRED


@pytest.mark.parametrize("profile", ALL_PROFILES, ids=lambda p: p.terms_url)
def test_every_profile_has_a_disclosure_for_its_version(profile):
    kind = next((k for k, v in SUBSCRIPTIONS.items() if v is profile), AgentKind.STUB)
    assert DISCLOSURES[(kind, profile.disclosure_version)]


def facts(attempt_no: int = 1, *, task: str = "t1", key: SeatKey = CODEX, purpose: Purpose = Purpose.WORK,
          live: bool = True) -> GrantFacts:
    return GrantFacts(key=key, task_id=task, attempt_no=attempt_no, purpose=purpose, live_and_bound=live)


def test_may_checkout():
    assert may_checkout(facts(), SeatState.CONNECTED, None) is None
    assert may_checkout(facts(live=False), SeatState.CONNECTED, None) == "attempt_not_live"
    assert may_checkout(facts(), SeatState.CONNECTED, Holder("t2", 1, live=True)) == "seat_busy"
    assert may_checkout(facts(), SeatState.CONNECTED, Holder("t2", 1, live=False)) is None  # the lease ended
    assert may_checkout(facts(), SeatState.CONNECTED, Holder("t1", 1, live=True)) is None  # its own lease
    assert may_checkout(facts(), SeatState.EXPIRED, None) == "seat_expired"
    assert may_checkout(facts(), SeatState.NOT_CONNECTED, None) == "seat_not_connected"
    assert may_checkout(facts(), SeatState.REVOKED, None) == "seat_revoked"
    assert may_checkout(facts(purpose=Purpose.ENROLL), SeatState.REVOKED, None) is None  # reconnecting after a revoke
    assert may_checkout(facts(purpose=Purpose.ENROLL), SeatState.NOT_CONNECTED, None) is None
    claude = SeatKey("acme", "u-17", AgentKind.CLAUDE_CODE)
    assert may_checkout(facts(key=claude), SeatState.CONNECTED, None) == "not_stored"
    copilot = SeatKey("acme", "u-17", AgentKind.COPILOT)
    assert may_checkout(facts(key=copilot), SeatState.CONNECTED, Holder("t2", 1, live=True)) is None  # static: no lease


def test_two_attempts_cannot_both_check_in_on_an_empty_seat():
    first, second = facts(1, task="t1", purpose=Purpose.ENROLL), facts(1, task="t2", purpose=Purpose.ENROLL)
    assert may_checkin(first, 0, 0, None) is None
    # The store applied the first: generation 1, and the lease went to t1 in the same write.
    after = Holder("t1", 1, live=True)
    assert may_checkin(second, 0, 1, after) == "not_holder"
    assert may_checkin(second, 0, 1, None) == "stale_generation"  # even had the lease been lost


def test_a_zombie_check_in_fails_the_generation_cas():
    holder = Holder("t1", 1, live=True)
    assert may_checkin(facts(), 3, 3, holder) is None
    assert may_checkin(facts(), 3, 4, holder) == "stale_generation"
    assert may_checkin(facts(live=False), 4, 4, holder) == "attempt_not_live"
    assert may_checkin(facts(1, task="t9"), 4, 4, holder) == "not_holder"


def test_static_vendors_never_check_in():
    kiro = SeatKey("acme", "u-17", AgentKind.KIRO)
    assert may_checkin(facts(key=kiro), 2, 2, None) == "not_rotating"


@pytest.mark.parametrize(("state", "event", "fenced_ok", "after"), [
    (SeatState.NOT_CONNECTED, SeatEvent.DEPOSIT, True, SeatState.CONNECTED),
    (SeatState.EXPIRED, SeatEvent.DEPOSIT, True, SeatState.CONNECTED),
    (SeatState.REVOKED, SeatEvent.CHECKIN, True, SeatState.CONNECTED),
    (SeatState.CONNECTED, SeatEvent.CHECKIN, True, SeatState.CONNECTED),
    (SeatState.CONNECTED, SeatEvent.CHECKIN, False, SeatState.CONNECTED),
    (SeatState.EXPIRED, SeatEvent.CHECKIN, False, SeatState.EXPIRED),
    (SeatState.CONNECTED, SeatEvent.EXPIRE, True, SeatState.EXPIRED),
    (SeatState.CONNECTED, SeatEvent.EXPIRE, False, SeatState.CONNECTED),  # a stale 401 cannot expire a newer sign-in
    (SeatState.NOT_CONNECTED, SeatEvent.EXPIRE, True, SeatState.NOT_CONNECTED),
    (SeatState.CONNECTED, SeatEvent.REVOKE, False, SeatState.REVOKED),
    (SeatState.EXPIRED, SeatEvent.REVOKE, True, SeatState.REVOKED),
])
def test_next_state(state, event, fenced_ok, after):
    assert next_state(state, event, fenced_ok) is after


# --------------------------------------------------------------------------- deploy rendering


def _allowed_apps(policy: dict) -> dict[str, list[int]]:
    out = {}
    for rule in policy["spec"]["egress"]:
        peer = rule["to"][0]["podSelector"]["matchLabels"]
        out[peer.get("app") or peer.get("k8s-app")] = [p["port"] for p in rule["ports"]]
    return out


@pytest.mark.parametrize("profile", list(EgressProfile))
def test_each_profile_renders_a_pool_and_a_policy_that_allow_exactly_its_rule(profile):
    rule = EGRESS[profile]
    meta = pool_meta(profile)
    policy = network_policy(profile)
    assert meta["name"] == rule.pool and meta["labels"] == policy["spec"]["podSelector"]["matchLabels"]
    expected = {"kube-dns": [53, 53], "git-server": [8080], "dispatch-api": [8081]}
    if rule.gateway:
        expected["llm-gateway"] = [8080]
    if rule.proxy_port is not None:
        expected["egress-proxy"] = [rule.proxy_port]
        assert listeners()[rule.proxy_port] == rule.hosts
    if rule.broker:
        expected["credential-broker"] = [8083]
    assert _allowed_apps(policy) == expected


def test_pools_labels_and_proxy_ports_are_distinct():
    rules = list(EGRESS.values())
    assert len({r.pool for r in rules}) == len(rules)
    assert len({pool_meta(p)["labels"]["aidlc.io/egress"] for p in EgressProfile}) == len(rules)
    ports = [r.proxy_port for r in rules if r.proxy_port is not None]
    assert len(set(ports)) == len(ports)


def test_subscription_pools_never_reach_the_gateway_except_the_shared_kiro_pool():
    for kind, profile in SUBSCRIPTIONS.items():
        assert EGRESS[profile.egress].gateway is (kind is AgentKind.KIRO)


def test_deploy_files_match_egress():
    """Fails when deploy/opensandbox drifts from EGRESS: re-render with `uv run python -m aidlc.egress_render`."""
    assert {name: (DEPLOY / name).read_text() for name in render()} == render()


def test_no_hand_written_manifest_defines_a_pool_or_a_pool_policy():
    rendered = set(render())
    hand_written = [p for d in (DEPLOY, DEPLOY.parents[0] / "k8s") for p in d.glob("*.yaml")
                    if p.name not in rendered and p.name != "values.yaml" and p.name != "pool-template.yaml"]
    for path in hand_written:
        for doc in yaml.safe_load_all(path.read_text()):
            if not doc:
                continue
            kinds = [d["kind"] for d in doc.get("items", [doc])]
            assert "Pool" not in kinds, path
            selector = doc.get("spec", {}).get("podSelector", {}).get("matchLabels", {})
            assert EGRESS_LABEL not in selector, f"{path}: pool egress is rendered from EGRESS"


@pytest.mark.parametrize("profile", list(EgressProfile))
def test_each_pool_gives_the_shell_and_the_runner_the_same_proxy_and_broker(profile):
    rule = EGRESS[profile]
    pools = {d["metadata"]["name"]: d for d in yaml.safe_load_all(render()["20-pools.yaml"]) if d}
    pod = pools[rule.pool]["spec"]["template"]
    assert pod["metadata"]["labels"] == pool_meta(profile)["labels"]
    env = {e["name"]: e.get("value") for e in pod["spec"]["containers"][0]["env"]}
    assert env["HOME"] == SANDBOX_HOME and env["CLAUDE_CONFIG_DIR"] == f"{SANDBOX_HOME}/.claude"
    assert env["CODEX_HOME"] == f"{SANDBOX_HOME}/.codex"
    assert env.get("HTTPS_PROXY") == runner_env(rule).get("EGRESS_PROXY_URL")
    assert (env.get("HTTPS_PROXY") or "").endswith(f":{rule.proxy_port}") or rule.proxy_port is None
    mounts = {m["mountPath"] for m in pod["spec"]["containers"][0]["volumeMounts"]}
    assert (BROKER_CA_DIR in mounts) is rule.broker
    assert ("BROKER_URL" in runner_env(rule)) is rule.broker


def test_only_the_broker_pools_may_reach_the_broker_and_the_proxy_serves_every_port():
    allowed = broker_clients()["spec"]["ingress"][0]["from"][0]["podSelector"]["matchExpressions"][0]["values"]
    assert set(allowed) == {p.value for p, r in EGRESS.items() if r.broker}
    assert EgressProfile.ANTHROPIC.value not in allowed
    assert [p["port"] for p in proxy_service()["spec"]["ports"]] == sorted(listeners())

def test_the_reconciler_hands_each_runner_its_own_proxy_port_and_the_broker_only_where_stored():
    from aidlc.dispatch.reconciler import RunnerEnv

    env = RunnerEnv("http://ingest", "http://gw", "http://git").for_first_start
    claude_like = env("g", "k", AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION, stub_in_session=True).route.rule)
    assert claude_like["EGRESS_PROXY_URL"].endswith(":3129") and "BROKER_URL" not in claude_like
    codex = env("g", "k", AgentSpec(kind=AgentKind.CODEX, auth=AuthMode.SUBSCRIPTION).route.rule)
    assert codex["EGRESS_PROXY_URL"].endswith(":3130") and codex["BROKER_URL"].startswith("https://credential-broker.")
    stub = env("g", "k", AgentSpec(kind=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION).route.rule)
    assert "EGRESS_PROXY_URL" not in stub and "BROKER_CA_FILE" in stub
    company = env("g", "k", AgentSpec(kind=AgentKind.CLAUDE_CODE).route.rule)
    assert not {"EGRESS_PROXY_URL", "BROKER_URL"} & set(company)
