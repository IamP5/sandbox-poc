from __future__ import annotations

import asyncio
import os
import subprocess
from collections import Counter
from pathlib import Path

import httpx
import pytest
from test_cp_pg import token_header

from aidlc.contracts import ExitCode, OutcomeDigest, RunnerInput, RunnerReport
from aidlc.dispatch.api import Deps, Hub, build_ingest_app, build_public_app
from aidlc.dispatch.backend import AttemptSpec
from aidlc.dispatch.domain import AttemptRef, Observation, SandboxPhase
from aidlc.dispatch.publisher import Publisher
from aidlc.dispatch.reconciler import Reconciler
from aidlc.dispatch.store import ApiStore, ReconcilerStore
from aidlc.grant import new_keypair, verify

pytest_plugins = ["test_cp_pg"]
PRIVATE, PUBLIC = new_keypair()
ACME = token_header("acme")
GIT_ENV = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"}


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, env=GIT_ENV, check=True, capture_output=True, text=True).stdout.strip()


class FakeBackend:
    def __init__(self) -> None:
        self.jobs: dict[str, Observation] = {}
        self.terminating: set[str] = set()
        self.specs: dict[str, AttemptSpec] = {}
        self.creates: Counter[str] = Counter()

    async def ensure(self, spec: AttemptSpec) -> None:
        name = spec.ref.name
        self.specs.setdefault(name, spec)
        if name not in self.jobs:
            self.creates[name] += 1
            self.jobs[name] = Observation(ref_name=name, phase=SandboxPhase.PENDING_ADMISSION)

    async def terminate(self, ref: AttemptRef) -> None:
        if ref.name in self.jobs:
            self.terminating.add(ref.name)

    async def delete(self, ref: AttemptRef) -> None:
        self.jobs.pop(ref.name, None)

    async def observe_all(self) -> dict[str, Observation]:
        return dict(self.jobs)

    def set(self, name: str, phase: SandboxPhase, digest: OutcomeDigest | None = None) -> None:
        self.jobs[name] = Observation(ref_name=name, phase=phase, digest=digest)


@pytest.fixture
def repo(tmp_path) -> tuple[str, Path, Path]:
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("demo\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-qm", "seed")
    root = tmp_path / "repos"
    root.mkdir()
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(root / "demo.git"))
    return f"file://{root}", root / "demo.git", seed


@pytest.fixture
async def world(api_pool, reconciler_pool, repo):
    git_url, bare, seed = repo
    deps = Deps(ApiStore(api_pool), Hub(), PUBLIC, lambda: asyncio.sleep(0, False))
    backend = FakeBackend()
    reconciler = Reconciler(ReconcilerStore(reconciler_pool), backend, Publisher(git_url, "unused-for-file-urls"), PRIVATE)
    api = httpx.AsyncClient(transport=httpx.ASGITransport(app=build_public_app(deps)), base_url="http://api")
    ingest = httpx.AsyncClient(transport=httpx.ASGITransport(app=build_ingest_app(deps)), base_url="http://ingest")
    async with api, ingest:
        yield api, ingest, backend, reconciler, bare, seed


async def settle(reconciler: Reconciler) -> None:
    for _ in range(10):
        if not await reconciler.tick():
            return
    raise AssertionError("reconciler kept making progress")


async def states(api, run_id: str) -> dict[str, str]:
    run = (await api.get(f"/v1/runs/{run_id}", headers=ACME)).json()
    return {t["key"]: t["state"] for t in run["tasks"]}


def runner_report(seed: Path, filename: str) -> RunnerReport:
    base = git(seed, "rev-parse", "HEAD")
    (seed / filename).write_text(f"# {filename}\n")
    git(seed, "add", "-A")
    patch = git(seed, "diff", "--binary", "--cached", base) + "\n"
    git(seed, "reset", "-q", "--hard", base)
    return RunnerReport(
        digest=OutcomeDigest(exit_code=ExitCode.OK, status="succeeded"), base_sha=base, patch=patch, summary=f"added {filename}"
    )


async def runner_finishes(ingest, backend: FakeBackend, name: str, report: RunnerReport) -> None:
    spec = backend.specs[name]
    headers = {"Authorization": f"Bearer {spec.grant}"}
    ref = spec.ref
    events = {"events": [{"seq": 0, "ts": "2026-10-25T12:00:00Z", "type": "runner.finished"}]}
    assert (await ingest.post(f"/internal/v1/attempts/{ref.task_id}/{ref.attempt_no}/events", json=events, headers=headers)).status_code == 204
    response = await ingest.put(
        f"/internal/v1/attempts/{ref.task_id}/{ref.attempt_no}/report", json=report.model_dump(mode="json"), headers=headers
    )
    assert response.status_code == 204
    backend.set(name, SandboxPhase.EXITED_OK, report.digest)


async def post_run(api, *keys: str, max_attempts: int = 2) -> dict:
    payload = {"tasks": [{"key": k, "repo": {"name": "demo"}, "instruction": f"build {k}", "max_attempts": max_attempts} for k in keys]}
    response = await api.post("/v1/runs", json=payload, headers={**ACME, "Idempotency-Key": "-".join(keys)})
    assert response.status_code == 201
    return response.json()


async def test_two_tasks_run_to_published_branches(world) -> None:
    api, ingest, backend, reconciler, bare, seed = world
    run = await post_run(api, "orders", "payments")
    ids = {t["key"]: t["id"] for t in run["tasks"]}
    names = {k: AttemptRef(i, 1).name for k, i in ids.items()}

    await settle(reconciler)
    assert set(backend.jobs) == set(names.values())
    assert await states(api, run["id"]) == {"orders": "queued", "payments": "queued"}

    spec = backend.specs[names["orders"]]
    grant = verify(spec.grant, PUBLIC)
    assert (grant.task_id, grant.attempt_no, grant.tenant) == (ids["orders"], 1, "acme")
    assert spec.queue == "tenant-acme"
    assert spec.runner_input == RunnerInput(
        task_id=ids["orders"], attempt_no=1, repo=spec.runner_input.repo, instruction="build orders",
        agent=spec.runner_input.agent, soft_deadline_s=1770,
    )
    assert spec.hard_deadline_s == 1800

    for name in names.values():
        backend.set(name, SandboxPhase.ADMITTED)
    await settle(reconciler)
    assert await states(api, run["id"]) == {"orders": "scheduled", "payments": "scheduled"}
    for name in names.values():
        backend.set(name, SandboxPhase.RUNNING)
    await settle(reconciler)
    assert await states(api, run["id"]) == {"orders": "running", "payments": "running"}

    for key, name in names.items():
        await runner_finishes(ingest, backend, name, runner_report(seed, f"{key}.py"))
    await settle(reconciler)

    run_view = (await api.get(f"/v1/runs/{run['id']}", headers=ACME)).json()
    assert run_view["state"] == "succeeded"
    for task in run_view["tasks"]:
        result = task["result"]
        assert result["branch"] == f"aidlc/{task['id']}"
        assert git(bare, "rev-parse", f"refs/heads/aidlc/{task['id']}") == result["head_sha"]
        assert git(bare, "show", f"{result['head_sha']}:{task['key']}.py") == f"# {task['key']}.py"
    assert backend.jobs == {}
    assert set(backend.creates.values()) == {1}


async def test_cancel_while_running(world) -> None:
    api, _, backend, reconciler, bare, _ = world
    run = await post_run(api, "orders")
    task_id = run["tasks"][0]["id"]
    name = AttemptRef(task_id, 1).name
    await settle(reconciler)
    backend.set(name, SandboxPhase.RUNNING)
    await settle(reconciler)

    assert (await api.post(f"/v1/tasks/{task_id}/cancel", headers=ACME)).status_code == 202
    await settle(reconciler)
    assert name in backend.terminating
    assert (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()["state"] == "running"

    del backend.jobs[name]
    await settle(reconciler)
    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert (view["state"], view["cancelling"], view["result"]) == ("cancelled", False, None)
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_infra_failure_retries_and_second_attempt_publishes(world) -> None:
    api, ingest, backend, reconciler, bare, seed = world
    run = await post_run(api, "orders")
    task_id = run["tasks"][0]["id"]
    first, second = AttemptRef(task_id, 1).name, AttemptRef(task_id, 2).name
    await settle(reconciler)
    backend.set(first, SandboxPhase.EXITED_ERROR, OutcomeDigest(exit_code=ExitCode.INFRA, status="infra", reason="clone failed"))
    await settle(reconciler)

    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert (view["state"], view["attempt"]) == ("queued", 2)
    assert view["reason"] == "retrying after infra_failed: clone failed"
    assert set(backend.jobs) == {second}

    backend.set(second, SandboxPhase.RUNNING)
    await runner_finishes(ingest, backend, second, runner_report(seed, "orders.py"))
    await settle(reconciler)
    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert (view["state"], view["attempt"]) == ("succeeded", 2)
    assert "Aidlc-Attempt: 2" in git(bare, "log", "-1", "--format=%B", view["result"]["head_sha"])


async def test_agent_failure_is_terminal_and_unpublished(world) -> None:
    api, _, backend, reconciler, bare, _ = world
    run = await post_run(api, "orders")
    task_id = run["tasks"][0]["id"]
    name = AttemptRef(task_id, 1).name
    await settle(reconciler)
    failed = OutcomeDigest(exit_code=ExitCode.AGENT_FAILED, status="agent_failed", reason="tests failed")
    backend.set(name, SandboxPhase.EXITED_ERROR, failed)
    await settle(reconciler)
    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert (view["state"], view["reason"]) == ("failed", "agent_failed: tests failed")
    assert backend.jobs == {}
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_concurrent_reconcilers_create_one_sandbox_per_attempt(world, reconciler_pool, repo) -> None:
    api, _, backend, reconciler, _, _ = world
    twin = Reconciler(ReconcilerStore(reconciler_pool), backend, Publisher(repo[0], "x"), PRIVATE)
    run = await post_run(api, "a", "b", "c")
    await asyncio.gather(reconciler.tick(), twin.tick(), reconciler.tick())
    await asyncio.gather(settle(reconciler), settle(twin))
    assert sorted(backend.creates.values()) == [1, 1, 1]
    assert {AttemptRef.parse(n).attempt_no for n in backend.jobs} == {1}
    assert await states(api, run["id"]) == {"a": "queued", "b": "queued", "c": "queued"}


async def test_publish_failure_fails_the_task(world) -> None:
    api, ingest, backend, reconciler, _, seed = world
    run = await post_run(api, "orders")
    task_id = run["tasks"][0]["id"]
    name = AttemptRef(task_id, 1).name
    await settle(reconciler)
    broken = runner_report(seed, "orders.py").model_copy(update={"base_sha": "1" * 40})
    await runner_finishes(ingest, backend, name, broken)
    await settle(reconciler)
    view = (await api.get(f"/v1/tasks/{task_id}", headers=ACME)).json()
    assert view["state"] == "failed"
    assert view["reason"].startswith("publish_failed: base commit")
