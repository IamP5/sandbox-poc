from __future__ import annotations

import importlib.util
import os
import subprocess
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from aidlc.contracts import ExitCode, OutcomeDigest, RepoRef, RunnerReport
from aidlc.dispatch.publisher import Publisher, PublishError, ulid_seconds

TOKEN = "push-secret"
TASK = "01jbx3k9q2w8e5r7t6y4u1i0p9"
GIT_SERVER = Path(__file__).resolve().parents[1] / "deploy/images/git_server.py"
GIT_ENV = {
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
}


def git(cwd: Path, *args: str) -> str:
    env = {**os.environ, **GIT_ENV}
    return subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def server(tmp_path, monkeypatch):
    root = tmp_path / "repos"
    root.mkdir()
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("demo\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-qm", "seed")
    git(tmp_path, "clone", "-q", "--bare", str(seed), str(root / "demo.git"))
    git(root / "demo.git", "config", "http.receivepack", "true")

    monkeypatch.setenv("GIT_PUSH_TOKEN", TOKEN)
    monkeypatch.setenv("GIT_PROJECT_ROOT", str(root))
    spec = importlib.util.spec_from_file_location("git_server_under_test", GIT_SERVER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), module.Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", root / "demo.git", seed
    httpd.shutdown()


def make_report(seed: Path, edit) -> RunnerReport:
    base = git(seed, "rev-parse", "HEAD")
    edit(seed)
    git(seed, "add", "-A")
    patch = subprocess.run(
        ["git", "diff", "--binary", "--cached", base], cwd=seed, env={**os.environ, **GIT_ENV}, capture_output=True, text=True, check=True
    ).stdout
    git(seed, "reset", "-q", "--hard", base)
    return RunnerReport(
        digest=OutcomeDigest(exit_code=ExitCode.OK, status="succeeded"),
        base_sha=base,
        patch=patch or None,
        summary="Added orders module.",
        files_changed=1,
    )


def add_orders(repo: Path) -> None:
    (repo / "orders.py").write_text("def total():\n    return 42\n")
    (repo / "logo.bin").write_bytes(bytes(range(256)))


def remote_branch(bare: Path) -> str:
    return git(bare, "rev-parse", f"refs/heads/aidlc/{TASK}")


async def test_publish_pushes_a_deterministic_commit(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)
    publisher = Publisher(url, TOKEN)

    sha = await publisher.publish(TASK, "orders", 1, RepoRef(name="demo"), report)

    assert remote_branch(bare) == sha
    assert git(bare, "rev-parse", f"{sha}^") == report.base_sha
    assert git(bare, "show", f"{sha}:orders.py") == "def total():\n    return 42"
    blob = subprocess.run(["git", "cat-file", "blob", f"{sha}:logo.bin"], cwd=bare, capture_output=True, check=True).stdout
    assert blob == bytes(range(256))
    assert git(bare, "log", "-1", "--format=%an <%ae> %at|%cn %ct", sha) == (
        f"aidlc-agent <agent@aidlc.local> {ulid_seconds(TASK)}|aidlc-agent {ulid_seconds(TASK)}"
    )
    assert f"Aidlc-Task: {TASK}" in git(bare, "log", "-1", "--format=%B", sha)

    again = await Publisher(url, TOKEN).publish(TASK, "orders", 1, RepoRef(name="demo"), report)
    assert again == sha
    assert remote_branch(bare) == sha


async def test_publish_applies_onto_the_cloned_base_even_if_base_ref_moved(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)
    (seed / "later.txt").write_text("someone else\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-qm", "later")
    git(seed, "push", "-q", str(bare), "main")

    sha = await Publisher(url, TOKEN).publish(TASK, "orders", 1, RepoRef(name="demo"), report)

    assert git(bare, "rev-parse", f"{sha}^") == report.base_sha


async def test_empty_patch_publishes_the_base_tree(server) -> None:
    url, bare, seed = server
    report = make_report(seed, lambda repo: None)
    assert report.patch is None

    sha = await Publisher(url, TOKEN).publish(TASK, "orders", 1, RepoRef(name="demo"), report)

    assert git(bare, "rev-parse", f"{sha}^{{tree}}") == git(bare, "rev-parse", f"{report.base_sha}^{{tree}}")


async def test_patch_that_does_not_apply_is_a_permanent_error(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders).model_copy(update={"patch": "diff --git a/nope b/nope\n--- a/nope\n+++ b/nope\n@@ -1 +1 @@\n-x\n+y\n"})

    with pytest.raises(PublishError):
        await Publisher(url, TOKEN).publish(TASK, "orders", 1, RepoRef(name="demo"), report)
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_wrong_token_cannot_push(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)

    with pytest.raises(RuntimeError, match="push"):
        await Publisher(url, "wrong").publish(TASK, "orders", 1, RepoRef(name="demo"), report)
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_unknown_base_sha_is_a_permanent_error(server) -> None:
    url, _, seed = server
    report = make_report(seed, add_orders).model_copy(update={"base_sha": "1" * 40})

    with pytest.raises(PublishError):
        await Publisher(url, TOKEN).publish(TASK, "orders", 1, RepoRef(name="demo"), report)


def test_ulid_seconds() -> None:
    assert ulid_seconds("01ARYZ6S41TSV4RRFFQ69G5FAV") == 1469918176
