"""Publishes one checkpoint: apply its cumulative patch onto the base it was cut from, commit it on
the previous checkpoint, and push aidlc/<task_id>.

The commit's tree, parent, message, author, committer and dates all derive from the task and the
stored report, so the same checkpoint always yields the same sha and re-publishing is a no-op push.
The tree is the commit the runner cloned (`base_sha`) plus the patch, not the branch tip, so a moved
`base_ref` cannot change the result. A checkpoint whose tree equals its parent's makes no commit.
"""
from __future__ import annotations

import asyncio
import base64
import os
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

from aidlc.contracts import Checkpoint, RepoRef
from aidlc.dispatch.domain import work_branch

AUTHOR_NAME = "aidlc-agent"
AUTHOR_EMAIL = "agent@aidlc.local"
_CROCKFORD = "0123456789abcdefghjkmnpqrstvwxyz"


class PublishError(Exception):
    """The report cannot become a commit (base missing, patch does not apply). Retrying will not help."""


def ulid_seconds(ulid: str) -> int:
    """Unix seconds from a ULID's 48-bit millisecond timestamp (its first 10 characters)."""
    ms = 0
    for char in ulid[:10].lower():
        ms = ms * 32 + _CROCKFORD.index(char)
    return ms // 1000


def commit_message(task_key: str, task_id: str, label: str, summary: str) -> str:
    body = summary.strip() or "No summary reported."
    return f"aidlc: {task_key} ({label})\n\n{body}\n\nAidlc-Task: {task_id}\nAidlc-Checkpoint: {label}\n"


@dataclass(frozen=True)
class Publisher:
    git_url: str
    push_token: str

    async def publish(
        self, task_id: str, task_key: str, label: str, repo: RepoRef, report: Checkpoint, summary: str, parent: str | None
    ) -> str:
        """`label` names the checkpoint ("turn 2", "final"). `parent` None = the checkpoint's own base."""
        return await asyncio.to_thread(self._publish, task_id, task_key, label, repo, report, summary, parent)

    def _publish(
        self, task_id: str, task_key: str, label: str, repo: RepoRef, report: Checkpoint, summary: str, parent: str | None
    ) -> str:
        url = f"{self.git_url.rstrip('/')}/{repo.name}.git"
        with tempfile.TemporaryDirectory(prefix="aidlc-publish-") as tmp:
            git = _Git(Path(tmp), self.push_token)
            git("init", "-q", "--bare", ".")
            git("fetch", "-q", url, f"+refs/heads/{repo.base_ref}:refs/aidlc/base")
            base = report.base_sha or git("rev-parse", "refs/aidlc/base").strip()
            parent = parent or base
            if not (git.has_commit(base) and git.has_commit(parent)):
                git("fetch", "-q", url, "+refs/heads/*:refs/aidlc/all/*")
                for rev in (base, parent):
                    if not git.has_commit(rev):
                        raise PublishError(f"commit {rev} is not on {url}")

            index = {"GIT_INDEX_FILE": str(Path(tmp) / "publish.index")}
            git("read-tree", base, env=index)
            if report.patch:
                patch_file = Path(tmp) / "report.patch"
                patch_file.write_text(report.patch)
                applied = git.run("apply", "--cached", "--binary", "--whitespace=nowarn", str(patch_file), env=index)
                if applied.returncode != 0:
                    raise PublishError(f"patch does not apply onto {base}: {applied.stderr.strip()[-500:]}")
            tree = git("write-tree", env=index).strip()
            if tree == git("rev-parse", f"{parent}^{{tree}}").strip():
                git("push", "-q", "--force", url, f"{parent}:refs/heads/{work_branch(task_id)}")
                return parent

            date = f"{ulid_seconds(task_id)} +0000"
            identity = {
                "GIT_AUTHOR_NAME": AUTHOR_NAME,
                "GIT_AUTHOR_EMAIL": AUTHOR_EMAIL,
                "GIT_AUTHOR_DATE": date,
                "GIT_COMMITTER_NAME": AUTHOR_NAME,
                "GIT_COMMITTER_EMAIL": AUTHOR_EMAIL,
                "GIT_COMMITTER_DATE": date,
            }
            message = commit_message(task_key, task_id, label, summary)
            sha = git("commit-tree", tree, "-p", parent, env=identity, stdin=message).strip()
            # The publisher is the only writer of aidlc/* branches, so forcing is safe and makes a
            # stray ref converge to the reported work.
            git("push", "-q", "--force", url, f"{sha}:refs/heads/{work_branch(task_id)}")
            return sha


class _Git:
    def __init__(self, repo: Path, push_token: str) -> None:
        self.repo = repo
        basic = base64.b64encode(f"publisher:{push_token}".encode()).decode()
        # Config through the environment keeps the token out of argv and out of any git config file.
        self.env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(repo),
            "GIT_DIR": str(repo),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_0": "http.extraHeader",
            "GIT_CONFIG_VALUE_0": f"Authorization: Basic {basic}",
            "GIT_CONFIG_KEY_1": "commit.gpgSign",
            "GIT_CONFIG_VALUE_1": "false",
        }

    def run(self, *args: str, env: dict | None = None, stdin: str | None = None) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git", *args], cwd=self.repo, env={**self.env, **(env or {})}, input=stdin, capture_output=True, text=True
        )

    def __call__(self, *args: str, env: dict | None = None, stdin: str | None = None) -> str:
        result = self.run(*args, env=env, stdin=stdin)
        if result.returncode != 0:
            raise RuntimeError(f"git {args[0]} failed: {result.stderr.strip()[-500:]}")
        return result.stdout

    def has_commit(self, rev: str) -> bool:
        return self.run("cat-file", "-e", f"{rev}^{{commit}}").returncode == 0
