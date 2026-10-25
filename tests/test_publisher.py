from __future__ import annotations

import importlib.util
import os
import subprocess
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from aidlc.contracts import Checkpoint, RepoRef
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


def make_report(seed: Path, edit) -> Checkpoint:
    base = git(seed, "rev-parse", "HEAD")
    edit(seed)
    git(seed, "add", "-A")
    patch = subprocess.run(
        ["git", "diff", "--binary", "--cached", base], cwd=seed, env={**os.environ, **GIT_ENV}, capture_output=True, text=True, check=True
    ).stdout
    git(seed, "reset", "-q", "--hard", base)
    return Checkpoint(base_sha=base, patch=patch or None, files_changed=1)


def publish(url: str, report: Checkpoint, parent: str | None = None, token: str = TOKEN, label: str = "turn 1"):
    return Publisher(url, token).publish(TASK, "orders", label, RepoRef(name="demo"), report, "Added orders module.", parent)


def add_orders(repo: Path) -> None:
    (repo / "orders.py").write_text("def total():\n    return 42\n")
    (repo / "logo.bin").write_bytes(bytes(range(256)))


def remote_branch(bare: Path) -> str:
    return git(bare, "rev-parse", f"refs/heads/aidlc/{TASK}")


async def test_publish_pushes_a_deterministic_commit(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)
    sha = await publish(url, report)

    assert remote_branch(bare) == sha
    assert git(bare, "rev-parse", f"{sha}^") == report.base_sha
    assert git(bare, "show", f"{sha}:orders.py") == "def total():\n    return 42"
    blob = subprocess.run(["git", "cat-file", "blob", f"{sha}:logo.bin"], cwd=bare, capture_output=True, check=True).stdout
    assert blob == bytes(range(256))
    assert git(bare, "log", "-1", "--format=%an <%ae> %at|%cn %ct", sha) == (
        f"aidlc-agent <agent@aidlc.local> {ulid_seconds(TASK)}|aidlc-agent {ulid_seconds(TASK)}"
    )
    assert f"Aidlc-Task: {TASK}" in git(bare, "log", "-1", "--format=%B", sha)

    again = await publish(url, report)
    assert again == sha
    assert remote_branch(bare) == sha


async def test_publish_applies_onto_the_cloned_base_even_if_base_ref_moved(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)
    (seed / "later.txt").write_text("someone else\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-qm", "later")
    git(seed, "push", "-q", str(bare), "main")

    sha = await publish(url, report)

    assert git(bare, "rev-parse", f"{sha}^") == report.base_sha


async def test_unchanged_tree_makes_no_commit_and_points_the_branch_at_the_parent(server) -> None:
    url, bare, seed = server
    report = make_report(seed, lambda repo: None)
    assert report.patch is None

    sha = await publish(url, report)

    assert sha == report.base_sha
    assert remote_branch(bare) == report.base_sha


async def test_checkpoints_chain_one_commit_per_turn(server) -> None:
    url, bare, seed = server
    first = make_report(seed, add_orders)
    sha1 = await publish(url, first)

    def add_more(repo: Path) -> None:
        add_orders(repo)
        (repo / "payments.py").write_text("def pay():\n    return 1\n")

    second = make_report(seed, add_more)  # cumulative: both files against the same base
    sha2 = await publish(url, second, parent=sha1, label="turn 2")

    assert git(bare, "rev-parse", f"{sha2}^") == sha1
    assert git(bare, "show", f"{sha2}:payments.py").startswith("def pay")
    assert git(bare, "diff", "--name-only", sha1, sha2) == "payments.py"
    assert remote_branch(bare) == sha2
    assert await publish(url, second, parent=sha1, label="turn 2") == sha2


async def test_patch_that_does_not_apply_is_a_permanent_error(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders).model_copy(update={"patch": "diff --git a/nope b/nope\n--- a/nope\n+++ b/nope\n@@ -1 +1 @@\n-x\n+y\n"})

    with pytest.raises(PublishError):
        await publish(url, report)
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_wrong_token_cannot_push(server) -> None:
    url, bare, seed = server
    report = make_report(seed, add_orders)

    with pytest.raises(RuntimeError, match="push"):
        await publish(url, report, token="wrong")
    assert git(bare, "branch", "--list", "aidlc/*") == ""


async def test_unknown_base_sha_is_a_permanent_error(server) -> None:
    url, _, seed = server
    report = make_report(seed, add_orders).model_copy(update={"base_sha": "1" * 40})

    with pytest.raises(PublishError):
        await publish(url, report)


def test_ulid_seconds() -> None:
    assert ulid_seconds("01ARYZ6S41TSV4RRFFQ69G5FAV") == 1469918176
