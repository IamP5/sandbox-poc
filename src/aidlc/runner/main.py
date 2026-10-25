"""Sandbox entrypoint: clone, run the agent, verify, report the patch. See aidlc.contracts."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import signal
import sys
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from aidlc.contracts import DigestStatus, ExitCode, OutcomeDigest, RunnerInput, RunnerReport

from .agents import AgentContext, AgentOutcome, adapter_for
from .events import EventSink, Ingest

log = logging.getLogger("aidlc.runner")

EXIT_FOR_STATUS: dict[DigestStatus, ExitCode] = {
    "succeeded": ExitCode.OK,
    "agent_failed": ExitCode.AGENT_FAILED,
    "capped": ExitCode.CAPPED,
    "infra": ExitCode.INFRA,
    "interrupted": ExitCode.SIGTERM,
}
VERIFY_TIMEOUT_S = 600
MAX_PATCH_CHARS = 2_000_000
# Never part of a work product, and verification or the agent's own test runs create them.
GIT_EXCLUDES = [".aidlc/", "__pycache__/", "*.pyc", ".pytest_cache/"]
PATCH_PATHSPEC = [".", ":(exclude).aidlc"]


@dataclass(frozen=True)
class Config:
    input_dir: Path
    workspace: Path
    home: Path
    gateway_url: str
    ingest_url: str
    git_url: str
    termination_log: Path
    gateway_wait_s: float

    @classmethod
    def from_env(cls) -> Config:
        env = os.environ
        return cls(
            input_dir=Path(env.get("AIDLC_INPUT_DIR", "/etc/aidlc")),
            workspace=Path(env.get("WORKSPACE", "/workspace/repo")),
            home=Path(env.get("HOME", "/workspace/home")),
            gateway_url=env["GATEWAY_URL"],
            ingest_url=env["INGEST_URL"],
            git_url=env["GIT_URL"],
            termination_log=Path(env.get("TERMINATION_LOG", "/dev/termination-log")),
            gateway_wait_s=float(env.get("AIDLC_GATEWAY_WAIT_S", "120")),
        )


@dataclass
class Patch:
    text: str
    files_changed: int


@dataclass
class Work:
    """What the work phase has produced so far. Read after an interrupt to report partial work."""

    base_sha: str | None = None
    patch: Patch | None = None
    verification_passed: bool | None = None
    log: list[str] = field(default_factory=list)


class InfraError(Exception):
    pass


# --------------------------------------------------------------------------- git


def git_env(cfg: Config) -> dict[str, str]:
    return {
        **os.environ,
        "HOME": str(cfg.home),
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_AUTHOR_NAME": "aidlc-agent",
        "GIT_AUTHOR_EMAIL": "agent@aidlc.invalid",
        "GIT_COMMITTER_NAME": "aidlc-agent",
        "GIT_COMMITTER_EMAIL": "agent@aidlc.invalid",
    }


async def run_cmd(args: list[str], cwd: Path | None, env: dict[str, str], timeout: float | None = None) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *args, cwd=cwd, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        start_new_session=True,
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
    except BaseException:
        # Also on cancel (SIGTERM, soft deadline): kill the whole process group, not just the shell.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()
        raise
    return proc.returncode or 0, out.decode(errors="replace")


async def git(cfg: Config, *args: str) -> str:
    code, out = await run_cmd(["git", *args], cfg.workspace, git_env(cfg))
    if code != 0:
        raise InfraError(f"git {args[0]} failed: {out.strip()[-500:]}")
    return out


async def clone(cfg: Config, inp: RunnerInput) -> str:
    url = f"{cfg.git_url.rstrip('/')}/{inp.repo.name}.git"
    last = ""
    for attempt in range(3):
        code, out = await run_cmd(
            ["git", "clone", "--quiet", "--branch", inp.repo.base_ref, url, str(cfg.workspace)], None, git_env(cfg)
        )
        if code == 0:
            break
        last = out.strip()[-500:]
        await run_cmd(["rm", "-rf", str(cfg.workspace)], None, git_env(cfg))
        await asyncio.sleep(2**attempt)
    else:
        raise InfraError(f"clone failed: {last}")
    exclude = cfg.workspace / ".git" / "info" / "exclude"
    exclude.parent.mkdir(parents=True, exist_ok=True)
    with exclude.open("a") as fh:
        fh.write("\n" + "\n".join(GIT_EXCLUDES) + "\n")
    return (await git(cfg, "rev-parse", "HEAD")).strip()


def write_task_files(cfg: Config, inp: RunnerInput) -> None:
    root = cfg.workspace / ".aidlc"
    for f in inp.context:
        path = root / "context" / f.path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f.content)
    context = "\n".join(f"- .aidlc/context/{f.path}" for f in inp.context) or "- (none)"
    verify = "\n".join(f"- `{c}`" for c in inp.verify_commands) or "- (none)"
    (root / "TASK.md").write_text(
        f"# Task\n\n{inp.instruction}\n\n"
        f"## Context files (read on demand)\n\n{context}\n\n"
        f"## Verify commands (all must pass)\n\n{verify}\n\n"
        "## Rules\n\n"
        "- Work only inside this repository. Do not modify `.aidlc/`.\n"
        "- Do not push or change remotes. Your working tree is collected after you finish.\n"
        "- Finish with a short summary of what you changed.\n"
    )


async def make_patch(cfg: Config, base_sha: str) -> Patch:
    await git(cfg, "add", "-A")
    text = await git(cfg, "diff", "--binary", "--cached", base_sha, "--", *PATCH_PATHSPEC)
    names = await git(cfg, "diff", "--cached", "--name-only", base_sha, "--", *PATCH_PATHSPEC)
    return Patch(text=text, files_changed=len(names.split()))


async def verify(cfg: Config, inp: RunnerInput, sink: EventSink) -> bool:
    env = {**os.environ, "HOME": str(cfg.home)}
    for cmd in inp.verify_commands:
        try:
            code, out = await run_cmd(["sh", "-c", cmd], cfg.workspace, env, VERIFY_TIMEOUT_S)
        except TimeoutError:
            code, out = -1, f"timed out after {VERIFY_TIMEOUT_S}s"
        sink.emit("verify.finished", {"command": cmd, "exit_code": code, "output_tail": out[-2000:]})
        if code != 0:
            return False
    return True


# --------------------------------------------------------------------------- the attempt


async def do_work(cfg: Config, inp: RunnerInput, grant: str, sink: EventSink, work: Work) -> AgentOutcome:
    try:
        work.base_sha = await clone(cfg, inp)
    except InfraError as exc:
        return AgentOutcome("infra", reason=str(exc))
    sink.emit("repo.cloned", {"repo": inp.repo.name, "base_ref": inp.repo.base_ref, "base_sha": work.base_sha})
    write_task_files(cfg, inp)
    ctx = AgentContext(
        inp=inp, workspace=cfg.workspace, home=cfg.home, grant=grant,
        gateway_url=cfg.gateway_url, gateway_wait_s=cfg.gateway_wait_s, emit=sink.emit,
    )
    outcome = await adapter_for(inp.agent.kind).run(ctx)
    if outcome.status == "infra":
        return outcome
    # Snapshot before verification so nothing the verify commands write ends up in the patch.
    work.patch = await make_patch(cfg, work.base_sha)
    if outcome.status != "succeeded":
        return outcome
    work.verification_passed = await verify(cfg, inp, sink)
    if not work.verification_passed:
        return AgentOutcome("agent_failed", outcome.summary, "verification failed", outcome.num_turns, outcome.cost_usd)
    return outcome


async def attempt(cfg: Config) -> int:
    inp = RunnerInput.model_validate_json((cfg.input_dir / "task.json").read_text())
    grant = (cfg.input_dir / "grant").read_text().strip()
    cfg.home.mkdir(parents=True, exist_ok=True)
    loop = asyncio.get_running_loop()

    async with httpx.AsyncClient(timeout=30) as http:
        ingest = Ingest(http, cfg.ingest_url, inp.task_id, inp.attempt_no, grant)
        sink = EventSink(ingest)
        sink.start()
        sink.emit("runner.started", {"agent": inp.agent.kind.value, "soft_deadline_s": inp.soft_deadline_s})

        work = Work()
        task = asyncio.create_task(do_work(cfg, inp, grant, sink, work))
        terminated = False

        def on_sigterm() -> None:
            nonlocal terminated
            terminated = True
            task.cancel()

        loop.add_signal_handler(signal.SIGTERM, on_sigterm)
        status: DigestStatus
        try:
            outcome = await asyncio.wait_for(task, inp.soft_deadline_s)
            status, reason = outcome.status, outcome.reason
        except TimeoutError:
            outcome, status, reason = AgentOutcome("agent_failed"), "interrupted", "soft deadline reached"
        except asyncio.CancelledError:
            if not terminated:
                raise
            outcome, status, reason = AgentOutcome("agent_failed"), "interrupted", "SIGTERM"
        except Exception as exc:
            log.exception("runner crashed")
            outcome, status, reason = AgentOutcome("infra"), "infra", f"runner error: {type(exc).__name__}: {exc}"

        if status == "interrupted" and work.base_sha and work.patch is None:
            try:
                work.patch = await asyncio.wait_for(make_patch(cfg, work.base_sha), 10)
            except (InfraError, TimeoutError) as exc:
                reason += f"; partial patch unavailable: {exc}"

        patch = work.patch
        if patch and len(patch.text) > MAX_PATCH_CHARS:
            status, reason, patch = "agent_failed", f"patch exceeds {MAX_PATCH_CHARS} chars", None
        if status in ("infra", "agent_failed", "capped") and reason:
            sink.emit("runner.error", {"status": status, "reason": reason})

        patch_text = patch.text if patch and patch.text else None
        digest = OutcomeDigest(
            exit_code=EXIT_FOR_STATUS[status],
            status=status,
            patch_sha256=hashlib.sha256(patch_text.encode()).hexdigest() if patch_text else None,
            reason=reason,
        )
        report = RunnerReport(
            digest=digest,
            base_sha=work.base_sha,
            patch=patch_text,
            summary=outcome.summary[:20_000],
            files_changed=patch.files_changed if patch else 0,
            verification_passed=work.verification_passed,
            num_turns=outcome.num_turns,
            cost_usd=outcome.cost_usd,
        )
        sink.emit("runner.finished", {"digest": digest.model_dump(mode="json")})
        # After SIGTERM the kubelet's grace period is short, so spend little time on the network.
        await sink.close(5 if terminated else 30)
        reported = await ingest.put_report(report, 10 if terminated else 120)

    if not reported and digest.exit_code is ExitCode.OK:
        digest = digest.model_copy(update={
            "exit_code": ExitCode.INFRA, "status": "infra", "reason": "report upload to ingest failed",
        })
    try:
        cfg.termination_log.write_text(digest.to_termination_message())
    except OSError as exc:
        log.warning("cannot write termination log: %s", exc)
    return int(digest.exit_code)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    return asyncio.run(attempt(Config.from_env()))
