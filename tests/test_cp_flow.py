"""The control plane end to end on a real Postgres: API, ingest, reconciler and publisher, with an
in-memory OpenSandbox and a fake runner that speaks the runner protocol over ingest and makes real
git patches. Proves the session loop (turns, follow-ups, close, retry, cancel, quota, duplicates)
before any cluster is involved.
"""
from __future__ import annotations

import base64
import hashlib
import os
import subprocess
from datetime import timedelta
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import httpx
import pytest
import websockets
from live_kit import LinkRunner, event, serving
from test_cp_pg import token_header

from aidlc.contracts import (
    GRANT_ENV,
    LINK_GONE,
    LINK_KEY_ENV,
    LINK_KEY_HEADER,
    LINK_PATH,
    AgentKind,
    Blocker,
    Checkpoint,
    ExitCode,
    FinalReport,
    GatewayHealth,
    OutcomeDigest,
    TurnReport,
)
from aidlc.dispatch.api import Deps, Hub, build_ingest_app, build_public_app
from aidlc.dispatch.backend import PoolBusy
from aidlc.dispatch.domain import AttemptRef, RunnerState, SandboxObservation, SandboxPhase
from aidlc.dispatch.publisher import Publisher
from aidlc.dispatch.reconciler import Reconciler, RunnerEnv
from aidlc.dispatch.live_store import LiveStore
from aidlc.dispatch.store import ReconcilerStore
from aidlc.grant import new_keypair, verify

pytest_plugins = ["test_cp_pg"]
PRIVATE, PUBLIC = new_keypair()
ACME = token_header("acme")
GIT_ENV = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, env=GIT_ENV, check=True, capture_output=True, text=True).stdout.strip()


class FakeOpenSandbox:
    """Sandboxes keyed by server-generated id, labelled with the attempt name, like OpenSandbox."""

    def __init__(self) -> None:
        self.sandboxes: dict[str, SandboxObservation] = {}
        self.envs: dict[str, dict[str, str]] = {}  # sandbox_id -> runner env (a started runner)
        self.exit_codes: dict[str, int] = {}
        self.lose_next_create_response = False
        self.lose_next_start_response = False
        self.starts: list[dict[str, str]] = []  # every StartRunner's env, repeats included
        self.pool_capacity: int | None = None
        self.n = 0

    async def observe_all(self) -> list[SandboxObservation]:
        return list(self.sandboxes.values())

    async def ensure(self, ref: AttemptRef, pool: str, timeout_s: int) -> str:
        mine = sorted((o for o in self.sandboxes.values() if o.ref == ref), key=lambda o: o.created_at)
        if mine:
            return mine[0].sandbox_id
        if self.pool_capacity is not None and len(self.sandboxes) >= self.pool_capacity:
            raise PoolBusy(pool)
        self.n += 1
        sid = f"sb-{self.n}"
        self.sandboxes[sid] = SandboxObservation(sandbox_id=sid, ref=ref, phase=SandboxPhase.RUNNING,
                                                 created_at=datetime.now(UTC))
        if self.lose_next_create_response:
            self.lose_next_create_response = False
            raise ConnectionError("response lost after the sandbox was created")
        return sid

    async def start_runner(self, sandbox_id: str, env: dict[str, str]) -> None:
        self.starts.append(env)
        self.envs.setdefault(sandbox_id, env)  # a second start finds the runner's lock taken and exits
        if self.lose_next_start_response:
            self.lose_next_start_response = False
            raise ConnectionError("response lost after the runner started")

    async def runner_state(self, sandbox_id: str) -> RunnerState:
        code = self.exit_codes.get(sandbox_id)
        return RunnerState(running=code is None, exit_code=code)

    async def delete(self, sandbox_id: str) -> None:
        self.sandboxes.pop(sandbox_id, None)
        self.envs.pop(sandbox_id, None)

    def vanish(self, sandbox_id: str) -> None:
        self.sandboxes.pop(sandbox_id)
        self.envs.pop(sandbox_id, None)


class FakeRunner:
    """One runner daemon per started sandbox, stepped by the test over a real link. Makes real cumulative git
    patches."""

    def __init__(self, ingest: httpx.AsyncClient, link_url: str, env: dict[str, str], git_url: str, workdir: Path) -> None:
        self.ingest = ingest
        self.grant_token = env["AIDLC_GRANT"]
        self.grant = verify(self.grant_token, PUBLIC)
        self.base = f"/internal/v1/attempts/{self.grant.task_id}/{self.grant.attempt_no}"
        self.link_url = link_url + LINK_PATH.format(task_id=self.grant.task_id, attempt_no=self.grant.attempt_no)
        self.link: LinkRunner | None = None
        self.h = {"Authorization": f"Bearer {self.grant_token}", LINK_KEY_HEADER: env[LINK_KEY_ENV]}
        self.git_url = git_url
        self.workdir = workdir
        self.current: int | None = None
        self.base_sha: str | None = None
        self.seq = 0
        self.done = False
        self.histories: list[int] = []
        self.signed_in: bool | None = None  # what a subscription runner reports in Hello and LinkState

    async def start(self) -> None:
        inp = (await self.ingest.get(f"{self.base}/input", headers=self.h)).json()
        git(self.workdir.parent, "clone", "-q", f"{self.git_url}/{inp['repo']['name']}.git", str(self.workdir))
        if inp["start_sha"]:
            git(self.workdir, "checkout", "-q", inp["start_sha"])
        self.base_sha = git(self.workdir, "rev-parse", "HEAD")

    async def poll(self) -> dict:
        """The turn slot of the whole desired state: pushed after Hello on the first call, the answer to a LinkState
        after that. {"kind": "gone"} once ingest refuses the attempt (410 at the upgrade, or LINK_GONE)."""
        try:
            if self.link is None:
                self.link = await LinkRunner.connect(self.link_url, self.h, current=self.current,
                                                     signed_in=self.signed_in)
                dset = await self.link.directives()
            else:
                dset = await self.link.state(self.current, signed_in=self.signed_in)
        except websockets.InvalidStatus as exc:
            assert exc.response.status_code == 410
            self.done = True
            return {"kind": "gone"}
        except websockets.ConnectionClosed as exc:
            assert exc.rcvd.code == LINK_GONE, exc
            self.done = True
            return {"kind": "gone"}
        d = dset.turn.model_dump(mode="json") if dset.turn is not None else {"kind": "wait"}
        if d["kind"] == "run":
            self.current = d["turn_no"]
            self.histories.append(len(d["history"]))
        return d

    def checkpoint(self) -> Checkpoint:
        git(self.workdir, "add", "-A")
        patch = git(self.workdir, "diff", "--binary", "--cached", self.base_sha)
        return Checkpoint(base_sha=self.base_sha, patch=(patch + "\n") if patch else None)

    async def finish_turn(self, status: str = "succeeded", write: str | None = None, blocker: Blocker | None = None) -> None:
        turn = self.current
        assert turn is not None
        (self.workdir / (write or f"turn{turn}.txt")).write_text(f"work of turn {turn}\n")
        assert self.link is not None
        assert await self.link.events(event(self.seq, "turn.finished", turn)) == self.seq
        self.seq += 1
        report = TurnReport(turn_no=turn, status=status, summary=f"did turn {turn}", blocker=blocker,
                            **self.checkpoint().model_dump())
        resp = await self.ingest.put(f"{self.base}/turns/{turn}/report", json=report.model_dump(mode="json"), headers=self.h)
        assert resp.status_code == 204, resp.text
        self.current = None

    async def close(self, human_edit: str | None = None) -> None:
        if human_edit:
            (self.workdir / human_edit).write_text("typed by a person in the terminal\n")
        final = FinalReport(digest=OutcomeDigest(exit_code=ExitCode.OK, status="closed"), **self.checkpoint().model_dump())
        assert (await self.ingest.put(f"{self.base}/report", json=final.model_dump(mode="json"), headers=self.h)).status_code == 204
        self.done = True


@pytest.fixture
def repo(tmp_path) -> tuple[str, Path]:
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("demo\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-qm", "seed")
    root = tmp_path / "repos"
    root.mkdir()
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(root / "demo.git"))
    return f"file://{root}", root / "demo.git"


class World:
    def __init__(self, api, ingest, link_url, backend, reconciler, git_url, bare, tmp_path, db) -> None:
        self.api, self.ingest, self.link_url, self.backend, self.reconciler = api, ingest, link_url, backend, reconciler
        self.git_url, self.bare, self.tmp, self.db = git_url, bare, tmp_path, db
        self.runners: dict[str, FakeRunner] = {}

    async def settle(self) -> None:
        """Tick until two ticks in a row make no progress (a Terminate needs a second look)."""
        quiet = 0
        for _ in range(30):
            quiet = 0 if await self.reconciler.tick() else quiet + 1
            if quiet == 2:
                return
        raise AssertionError("reconciler kept making progress")

    async def runner(self, sandbox_id: str | None = None) -> FakeRunner:
        """The runner in the given (or the only) started sandbox, starting it on first use."""
        await self.settle()
        if sandbox_id is None:
            live = [s for s in self.backend.envs if s not in self.runners or not self.runners[s].done]
            assert len(live) == 1, f"expected one started runner, got {live}"
            sandbox_id = live[0]
        if sandbox_id not in self.runners:
            r = FakeRunner(self.ingest, self.link_url, self.backend.envs[sandbox_id], self.git_url, self.tmp / f"work-{sandbox_id}")
            await r.start()
            self.runners[sandbox_id] = r
        return self.runners[sandbox_id]

    async def task(self, task_id: str) -> dict:
        return (await self.api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()

    async def post(self, *keys: str, interactive: bool = False, agent: str = "stub", idem: str | None = None) -> list[str]:
        payload = {"tasks": [{"key": k, "repo": {"name": "demo"}, "instruction": f"build {k}", "interactive": interactive,
                              "agent": {"kind": agent}, "limits": {"idle_timeout_s": 30}} for k in keys]}
        resp = await self.api.post("/v1/runs", json=payload, headers={**ACME, "Idempotency-Key": idem or "-".join(keys)})
        assert resp.status_code in (200, 201), resp.text
        return [t["id"] for t in resp.json()["tasks"]]

    async def post_on_seat(self, key: str, owner: str = "u-17") -> str:
        """An interactive stub task on `owner`'s plan: the admin switches it on, the owner consents, and the seat
        holds what credential-broker would have stored (fake bytes)."""
        admin = {**ACME, "X-Actor": "u-99", "X-Actor-Admin": "true"}
        assert (await self.api.put("/v1/admin/subscriptions/stub", json={"enabled": True}, headers=admin)).status_code == 200
        version = (await self.api.get("/v1/subscriptions/stub/disclosure", headers=ACME)).json()["version"]
        await self.api.put("/v1/subscriptions/stub/consent", json={"version": version}, headers={**ACME, "X-Actor": owner})
        await self.db.execute(
            """INSERT INTO seat_credential (tenant_id, owner, agent, state, kek_id, wrapped_dek, nonce, sealed)
               VALUES ('acme', $1, 'stub', 'connected', 'kek', 'dek', 'nonce', 'FAKE-SEALED') ON CONFLICT DO NOTHING""", owner)
        payload = {"tasks": [{"key": key, "repo": {"name": "demo"}, "instruction": f"build {key}", "interactive": True,
                              "agent": {"kind": "stub", "auth": "subscription"}}]}
        resp = await self.api.post("/v1/runs", json=payload, headers={**ACME, "X-Actor": owner, "Idempotency-Key": key})
        assert resp.status_code == 201, resp.text
        return resp.json()["tasks"][0]["id"]

    def branch(self, task_id: str) -> list[str]:
        return git(self.bare, "log", "--format=%s", f"aidlc/{task_id}").splitlines()


@pytest.fixture
async def world(api_pool, reconciler_pool, repo, tmp_path, clean):
    git_url, bare = repo

    async def health() -> GatewayHealth:
        return GatewayHealth(ok=True, upstreams={"anthropic_messages": True}, vendor_keys={})

    deps = Deps(LiveStore(api_pool), Hub(), PUBLIC, health)
    backend = FakeOpenSandbox()
    reconciler = Reconciler(ReconcilerStore(reconciler_pool), backend, Publisher(git_url, "unused"), PRIVATE,
                            RunnerEnv("http://ingest", "http://gw", git_url))
    api = httpx.AsyncClient(transport=httpx.ASGITransport(app=build_public_app(deps)), base_url="http://api")
    ingest_app = build_ingest_app(deps)
    ingest = httpx.AsyncClient(transport=httpx.ASGITransport(app=ingest_app), base_url="http://ingest")
    db = await asyncpg.connect(clean["admin"])
    async with api, ingest, serving(ingest_app) as link_url:
        world = World(api, ingest, link_url, backend, reconciler, git_url, bare, tmp_path, db)
        yield world
        for r in world.runners.values():
            if r.link is not None:
                await r.link.close()
    await db.close()


async def test_batch_tasks_publish_one_commit_each_and_succeed(world) -> None:
    a, b = await world.post("orders", "payments")
    await world.settle()
    assert len(world.backend.envs) == 2
    for sid in list(world.backend.envs):
        r = await world.runner(sid)
        assert (await r.poll())["kind"] == "run"
        await r.finish_turn()
    await world.settle()
    for sid, r in world.runners.items():
        assert (await r.poll())["kind"] == "close"
        await r.close()
    await world.settle()
    for tid in (a, b):
        view = await world.task(tid)
        assert view["state"] == "succeeded", view
        assert view["result"]["head_sha"] == view["branch"]["head_sha"]
        assert world.branch(tid)[0].endswith("(turn 1)")
    assert world.backend.sandboxes == {}


async def test_interactive_session_follow_up_then_close_publishes_a_chain(world) -> None:
    [tid] = await world.post("orders", interactive=True)
    r = await world.runner()
    await r.poll()
    await r.finish_turn()
    await world.settle()
    assert (await world.task(tid))["state"] == "idle"
    assert (await r.poll())["kind"] == "wait"

    resp = await world.api.post(f"/v1/tasks/{tid}/turns", json={"instruction": "also refunds"},
                                headers={**ACME, "Idempotency-Key": "m1"})
    assert resp.status_code == 202 and resp.json()["turn_no"] == 2
    d = await r.poll()
    assert d["kind"] == "run" and d["turn_no"] == 2 and d["instruction"] == "also refunds"
    await r.finish_turn()
    await world.settle()
    view = await world.task(tid)
    assert [t["state"] for t in view["turns"]] == ["succeeded", "succeeded"]
    assert world.branch(tid) == ["aidlc: orders (turn 2)", "aidlc: orders (turn 1)", "seed"]

    assert (await world.api.post(f"/v1/tasks/{tid}/close", headers=ACME)).status_code == 202
    await world.settle()
    assert (await r.poll())["kind"] == "close"
    await r.close(human_edit="HUMAN.md")
    await world.settle()
    view = await world.task(tid)
    assert view["state"] == "succeeded" and view["reason"] == "closed: user"
    assert world.branch(tid)[0] == "aidlc: orders (final)"
    assert "HUMAN.md" in git(world.bare, "show", "--name-only", "--format=", f"aidlc/{tid}")
    refused = await world.api.post(f"/v1/tasks/{tid}/turns", json={"instruction": "late"},
                                   headers={**ACME, "Idempotency-Key": "m2"})
    assert refused.status_code == 409


async def test_lost_sandbox_mid_turn_retries_from_the_published_head(world) -> None:
    [tid] = await world.post("orders", interactive=True)
    r1 = await world.runner()
    await r1.poll()
    await r1.finish_turn()
    await world.settle()
    await world.api.post(f"/v1/tasks/{tid}/turns", json={"instruction": "turn two"}, headers={**ACME, "Idempotency-Key": "x"})
    assert (await r1.poll())["turn_no"] == 2
    first_sid = next(iter(world.backend.envs))
    world.backend.vanish(first_sid)
    await world.settle()
    view = await world.task(tid)
    assert view["attempt"] == 2 and view["branch"] is not None
    head = view["branch"]["head_sha"]

    r2 = await world.runner()
    assert r2.base_sha == head, "attempt 2 must clone the published head"
    d = await r2.poll()
    assert d["kind"] == "run" and d["turn_no"] == 2 and len(d["history"]) == 1
    await r2.finish_turn()
    await world.settle()
    assert (await r1.poll())["kind"] == "gone", "the old attempt's runner is refused with 410"
    assert world.branch(tid)[:2] == ["aidlc: orders (turn 2)", "aidlc: orders (turn 1)"]


async def test_cancel_mid_turn_ends_cancelled_and_publishes_nothing_new(world) -> None:
    [tid] = await world.post("orders", interactive=True)
    r = await world.runner()
    await r.poll()
    assert (await world.api.post(f"/v1/tasks/{tid}/cancel", headers=ACME)).status_code == 202
    await world.settle()
    view = await world.task(tid)
    assert view["state"] == "cancelled" and view["branch"] is None
    assert world.backend.sandboxes == {}
    assert (await r.poll())["kind"] == "gone"


async def test_lost_create_response_makes_a_duplicate_that_never_gets_a_grant(world) -> None:
    world.backend.lose_next_create_response = True
    [tid] = await world.post("orders")
    await world.settle()
    assert len(world.backend.sandboxes) == 1, "list-first adopts the sandbox whose create response was lost"
    r = await world.runner()
    sid = next(iter(world.backend.envs))
    assert r.grant.sandbox_id == sid
    stray = SandboxObservation(sandbox_id="sb-stray", ref=AttemptRef(tid, 1), phase=SandboxPhase.RUNNING,
                               created_at=datetime.now(UTC))
    world.backend.sandboxes["sb-stray"] = stray
    await world.settle()
    assert "sb-stray" not in world.backend.sandboxes and "sb-stray" not in world.backend.envs


async def test_tenant_quota_queues_the_third_task_until_a_slot_frees(world) -> None:
    ids = await world.post("a", "b", "c")
    await world.settle()
    assert len(world.backend.envs) == 2  # acme max_concurrent = 2
    states = sorted([(await world.task(t))["state"] for t in ids])
    assert states.count("queued") == 1
    first = next(iter(world.backend.envs))
    r = await world.runner(first)
    await r.poll()
    await r.finish_turn()
    await world.settle()
    await r.poll()
    await r.close()
    await world.settle()
    assert len(world.backend.envs) == 2 and first not in world.backend.envs


async def test_pool_busy_keeps_the_task_queued(world) -> None:
    world.backend.pool_capacity = 0
    [tid] = await world.post("orders")
    await world.settle()
    assert (await world.task(tid))["state"] == "queued"
    world.backend.pool_capacity = None
    await world.settle()
    assert (await world.task(tid))["state"] == "working" and len(world.backend.envs) == 1


async def test_runner_env_holds_only_the_grant_the_link_key_and_service_urls(world) -> None:
    await world.post("orders")
    await world.settle()
    [env] = world.backend.envs.values()
    assert set(env) == {"AIDLC_GRANT", "AIDLC_LINK_KEY", "INGEST_URL", "GATEWAY_URL", "GIT_URL", "HOME", "WORKSPACE"}
    grant = verify(env["AIDLC_GRANT"], PUBLIC)
    assert grant.agent is AgentKind.STUB and not grant.vendor_key and grant.storage is None
    assert len(base64.urlsafe_b64decode(env["AIDLC_LINK_KEY"] + "=")) == 32
    stored = await world.db.fetchval("SELECT link_key_sha256 FROM attempt")
    assert stored == hashlib.sha256(env["AIDLC_LINK_KEY"].encode()).hexdigest(), "only the key's hash is stored"


async def test_a_runner_started_twice_gets_the_link_key_once_and_the_first_keeps_working(world) -> None:
    """The start response is lost, so the next tick starts the runner again; the first one holds the lock and is
    the one that dials ingest, with the key from the first start. The repeat gets no key: while it boots, before it
    can make itself undumpable, the first runner's agent could read its environ."""
    world.backend.lose_next_start_response = True
    [tid] = await world.post("orders", interactive=True)
    r = await world.runner()
    assert (await r.poll())["kind"] == "run"
    assert (await world.task(tid))["turns"][0]["state"] == "running"
    first, again = world.backend.starts
    assert LINK_KEY_ENV in first and LINK_KEY_ENV not in again and again[GRANT_ENV] == first[GRANT_ENV]


async def test_two_reconcilers_racing_bind_one_sandbox_and_reap_the_other(world, reconciler_pool) -> None:
    """Two replicas tick concurrently against one database and a provider whose list lags."""
    import asyncio

    second = Reconciler(ReconcilerStore(reconciler_pool), world.backend, Publisher(world.git_url, "unused"), PRIVATE,
                        RunnerEnv("http://ingest", "http://gw", world.git_url))
    [tid] = await world.post("orders")
    await world.reconciler.tick()  # inserts attempt 1
    real_ensure = world.backend.ensure
    gate = asyncio.Event()

    async def blind_ensure(ref, pool, timeout_s):
        # Both replicas list before either create lands, so each creates its own sandbox.
        world.backend.n += 1
        sid = f"sb-race-{world.backend.n}"
        await gate.wait()
        world.backend.sandboxes[sid] = SandboxObservation(sandbox_id=sid, ref=ref, phase=SandboxPhase.RUNNING,
                                                          created_at=datetime.now(UTC))
        return sid

    world.backend.ensure = blind_ensure
    racing = asyncio.gather(world.reconciler.tick(), second.tick())
    await asyncio.sleep(0.05)
    gate.set()
    await racing
    world.backend.ensure = real_ensure
    assert len(world.backend.sandboxes) == 2
    await world.settle()
    assert len(world.backend.sandboxes) == 1, "the unbound duplicate is reaped"
    [(sid, env)] = world.backend.envs.items()
    assert verify(env["AIDLC_GRANT"], PUBLIC).sandbox_id == sid, "only the bound sandbox got a grant"


# --------------------------------------------------------------------------- subscriptions


async def test_a_subscription_session_waits_for_a_sign_in_before_turn_1(world) -> None:
    tid = await world.post_on_seat("orders")
    r = await world.runner()
    r.signed_in = False
    assert (await r.poll())["kind"] == "wait"
    await world.settle()
    assert (await world.task(tid))["state"] == "awaiting_credential"
    r.signed_in = True
    assert (await r.poll())["kind"] == "run"
    await world.settle()
    assert (await world.task(tid))["state"] == "working"


async def test_a_blocked_turn_reruns_in_the_same_attempt_after_the_owner_resumes(world) -> None:
    tid = await world.post_on_seat("orders")
    r = await world.runner()
    r.signed_in = True
    assert (await r.poll())["turn_no"] == 1
    limit = Blocker(kind="limit_reached", window="session", resets_at=datetime.now(UTC) + timedelta(hours=2))
    await r.finish_turn("blocked", blocker=limit)
    await world.settle()
    view = await world.task(tid)
    assert view["state"] == "blocked" and view["blocker"]["kind"] == "limit_reached"
    assert (await r.poll())["kind"] == "wait"

    teammate = await world.api.post(f"/v1/tasks/{tid}/resume", headers={**ACME, "X-Actor": "u-42"})
    assert teammate.status_code == 403
    assert (await world.api.post(f"/v1/tasks/{tid}/resume", headers={**ACME, "X-Actor": "u-17"})).status_code == 202
    again = await r.poll()
    assert again["kind"] == "run" and again["turn_no"] == 1
    await r.finish_turn()
    await world.settle()
    view = await world.task(tid)
    assert (view["state"], view["attempt"], view["blocker"]) == ("idle", 1, None)
    assert await world.db.fetchval("SELECT tries FROM turn_run WHERE task_id = $1", tid) == 2
    assert await world.db.fetchval("SELECT count(*) FROM attempt WHERE task_id = $1", tid) == 1
    assert world.branch(tid)[0] == "aidlc: orders (turn 1)"


async def test_revoking_a_seat_hard_cancels_its_live_session(world) -> None:
    tid = await world.post_on_seat("orders")
    r = await world.runner()
    r.signed_in = True
    await r.poll()
    revoked = await world.api.delete("/v1/subscriptions/stub", headers={**ACME, "X-Actor": "u-17"})
    assert revoked.status_code == 202 and revoked.json()["cancelled"] == 1
    await world.settle()
    view = await world.task(tid)
    assert view["state"] == "cancelled" and world.backend.sandboxes == {}
    assert await world.db.fetchval("SELECT sealed FROM seat_credential") is None
    assert (await r.poll())["kind"] == "gone"
    refused = await world.api.post("/v1/runs", json={"tasks": [{"key": "next", "repo": {"name": "demo"}, "instruction": "x",
                                   "interactive": True, "agent": {"kind": "stub", "auth": "subscription"}}]},
                                   headers={**ACME, "X-Actor": "u-17", "Idempotency-Key": "next"})
    assert refused.status_code == 409 and refused.json()["error"] == "seat_not_connected"
