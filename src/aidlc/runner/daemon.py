"""The per-attempt session daemon. See docs/design/RUNNER-PROTOCOL.md for the transport it speaks."""
from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
import signal
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import httpx

from aidlc.contracts import (
    GRANT_ENV,
    LINK_KEY_ENV,
    AgentRestarted,
    ApplySettings,
    Blocker,
    Close,
    DigestStatus,
    DirectiveSet,
    ExitCode,
    FinalReport,
    Interrupt,
    LiveSettings,
    OutcomeDigest,
    Purpose,
    RunnerInput,
    RunTurn,
    SessionSettingsApplied,
    Steer,
    Storage,
    TurnBrief,
    TurnDirective,
    TurnReport,
    TurnStatus,
    UserMessage,
    paused,
)
from aidlc.grant import AttemptGrant

from .acp import (
    AGENT_RPC_TIMEOUT_S,
    AcpDriver,
    AgentEvent,
    AgentExited,
    AgentUpdate,
    Applied,
    PromptResult,
    RpcError,
    TextChunk,
    ToolUpdate,
    UsageUpdate,
    killpg,
    make_undumpable,
)
from .dialects import DIALECTS, AgentInfra, Dialect, SessionContext
from .events import Gone, Ingest, IngestFailed
from .link import Link
from .permissions import AgentRequest, PermissionBroker, Reply, denied
from .seat import CREDENTIAL_DIRS, Redactor, Seat, SeatClient, SeatUnavailable
from .state import DEFAULT_DIR, runner_state, take_lock, write_state
from .streams import TextStreams

log = logging.getLogger("aidlc.runner")

VERIFY_TIMEOUT_S = 600
CLONE_RETRY_DELAYS_S: tuple[float, ...] = (1, 2)
MAX_PATCH_CHARS = 2_000_000
MAX_SUMMARY = 20_000
# Never part of a work product, and verification or the agent's own test runs create them.
GIT_EXCLUDES = [".aidlc/", "__pycache__/", "*.pyc", ".pytest_cache/", *CREDENTIAL_DIRS]
PATCH_PATHSPEC = [".", ":(exclude).aidlc"]
SECRET_IN_PATCH = "the patch contains the owner's credential and was not published"
FINAL_SYNC_S = 15
CANCEL_GRACE_S = 10.0
TASK_POINTER = "Context files, verify commands and rules for this task are in .aidlc/TASK.md."
# The image names the toolchain env (package mirror, JDK, browser) its agents and verify commands get. Nothing else
# of the runner's own env reaches them.
TOOLCHAIN_ENV = "AIDLC_TOOLCHAIN_ENV"
ENVIRONMENT_GUIDE = "/etc/aidlc/ENVIRONMENT.md"


@dataclass(frozen=True)
class Config:
    grant: str
    ingest_url: str
    git_url: str
    egress_proxy_url: str | None
    home: Path
    workspace: Path
    runner_dir: Path
    path: str
    lang: str
    ingest_retry_s: float = 300
    broker_url: str | None = None  # credential-broker; set only in pools whose profile stores the credential
    broker_ca: str | None = None  # the broker's TLS CA bundle; None = system roots
    seat_tick_s: float = 5
    link_key: str = ""
    tool_env: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        env = dict(os.environ if env is None else env)
        return cls(
            grant=env.get(GRANT_ENV, ""),
            ingest_url=env["INGEST_URL"],
            git_url=env["GIT_URL"],
            egress_proxy_url=env.get("EGRESS_PROXY_URL") or None,
            home=Path(env.get("HOME", "/workspace/home")),
            workspace=Path(env.get("WORKSPACE", "/workspace/repo")),
            runner_dir=Path(env.get("AIDLC_RUNNER_DIR", str(DEFAULT_DIR))),
            path=env.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            lang=env.get("LANG", "C.UTF-8"),
            ingest_retry_s=float(env.get("AIDLC_INGEST_RETRY_S", "300")),
            broker_url=env.get("BROKER_URL") or None,
            broker_ca=env.get("BROKER_CA_FILE") or None,
            seat_tick_s=float(env.get("AIDLC_SEAT_TICK_S", "5")),
            link_key=env.get(LINK_KEY_ENV, ""),
            tool_env={name: env[name] for name in env.get(TOOLCHAIN_ENV, "").split()
                      if name in env and name not in (GRANT_ENV, LINK_KEY_ENV)},
        )

    def base_env(self) -> dict[str, str]:
        """What git and the verify commands see: the image's toolchain env and our own. Never the runner's own env,
        which holds the grant."""
        return {**self.tool_env, "PATH": self.path, "HOME": str(self.home), "LANG": self.lang, "GIT_TERMINAL_PROMPT": "0"}


def grant_attempt(token: str) -> AttemptGrant:
    """The grant body, unverified: the runner holds no key, and ingest checks the signature on every call."""
    body = token.split(".", 1)[0]
    return AttemptGrant.model_validate_json(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))


class InfraError(Exception):
    pass


@dataclass(frozen=True)
class TurnOutcome:
    status: TurnStatus
    reason: str = ""
    summary: str = ""
    session_ref: str | None = None
    cost_usd: float | None = None
    blocker: Blocker | None = None  # set exactly when status is "blocked"


def prompt_text(instruction: str, history: tuple[TurnBrief, ...]) -> str:
    parts: list[str] = []
    if history:
        parts.append("Earlier turns of this task. Their changes are already in the working tree.")
        parts += [f"Turn {b.turn_no}. Instruction: {b.instruction}\nOutcome: {b.summary}" for b in history]
        parts.append("Current instruction:")
    parts += [instruction, TASK_POINTER]
    return "\n\n".join(parts)


async def run_cmd(args: list[str], cwd: Path | None, env: dict[str, str], timeout: float | None = None) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *args, cwd=cwd, env=env, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT, start_new_session=True,
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
    except BaseException:
        killpg(proc.pid, signal.SIGKILL)  # also on cancel: the whole group, not just the shell
        await proc.wait()
        raise
    return proc.returncode or 0, out.decode(errors="replace")


@dataclass
class Patch:
    text: str
    files_changed: int


@dataclass
class Running:
    turn: RunTurn
    stop: asyncio.Event
    task: asyncio.Task[TurnReport]


class Session:
    """What every attempt does around its agent: the workspace, the seat, the link and the reports. On its own it
    is an enrollment's session, which takes no turns; LiveSession runs the agent."""

    def __init__(self, cfg: Config, ingest: Ingest, link: Link, redactor: Redactor) -> None:
        self.cfg = cfg
        self.ingest = ingest
        self.link = link
        self.redactor = redactor
        self.inp: RunnerInput | None = None
        self.seat: Seat | None = None  # subscription only
        self.base_sha: str | None = None
        self.running: Running | None = None
        self.reported: set[int] = set()
        self.interrupted: set[int] = set()

    # ------------------------------------------------------------------ workspace

    async def git(self, *args: str) -> str:
        code, out = await run_cmd(["git", *args], self.cfg.workspace, self.cfg.base_env())
        if code != 0:
            raise InfraError(f"git {args[0]} failed: {out.strip()[-500:]}")
        return out

    async def clone(self, inp: RunnerInput) -> None:
        assert inp.repo is not None, "an enrollment clones nothing"
        url = f"{self.cfg.git_url.rstrip('/')}/{inp.repo.name}.git"
        ws = self.cfg.workspace
        last = ""
        for delay in (*CLONE_RETRY_DELAYS_S, None):
            code, out = await run_cmd(["git", "clone", "--quiet", "--branch", inp.repo.base_ref, url, str(ws)],
                                      None, self.cfg.base_env())
            if code == 0:
                break
            last = out.strip()[-500:]
            await run_cmd(["rm", "-rf", str(ws)], None, self.cfg.base_env())
            if delay is None:
                raise InfraError(f"clone failed: {last}")
            await asyncio.sleep(delay)
        if inp.start_sha:
            await self.git("checkout", "--quiet", "--detach", inp.start_sha)
        exclude = ws / ".git" / "info" / "exclude"
        exclude.parent.mkdir(parents=True, exist_ok=True)
        with exclude.open("a") as fh:
            fh.write("\n" + "\n".join(GIT_EXCLUDES) + "\n")
        self.base_sha = (await self.git("rev-parse", "HEAD")).strip()
        write_task_files(ws, inp)

    async def snapshot(self) -> Patch | None:
        if self.base_sha is None:
            return None
        await self.git("add", "-A")
        text = await self.git("diff", "--binary", "--cached", self.base_sha, "--", *PATCH_PATHSPEC)
        names = await self.git("diff", "--cached", "--name-only", self.base_sha, "--", *PATCH_PATHSPEC)
        return Patch(text=text, files_changed=len(names.split()))

    async def verify(self, turn_no: int) -> bool:
        assert self.inp
        for cmd in self.inp.verify_commands:
            try:
                code, out = await run_cmd(["sh", "-c", cmd], self.cfg.workspace, self.cfg.base_env(), VERIFY_TIMEOUT_S)
            except TimeoutError:
                code, out = -1, f"timed out after {VERIFY_TIMEOUT_S}s"
            self.link.emit("verify.finished", {"command": cmd, "exit_code": code, "output_tail": out[-2000:]}, turn_no)
            if code != 0:
                return False
        return True

    # ------------------------------------------------------------------ turns

    async def run_turn(self, turn: RunTurn, stop: asyncio.Event) -> TurnReport:
        raise NotImplementedError("only a live session runs turns")

    async def finish_turn(self, n: int, outcome: TurnOutcome, verify: bool = True) -> TurnReport:
        assert self.inp
        status, reason, blocker = outcome.status, outcome.reason, outcome.blocker
        if self.seat:
            if blocker and blocker.kind == "credential_expired":
                await self.seat.rejected()
            await self.seat_tick()  # write back a rotation, and learn its values before anything is reported
        verified: bool | None = None
        try:
            patch = await self.snapshot()
            if status == "succeeded" and verify and self.inp.verify_commands:
                verified = await self.verify(n)
                if not verified:
                    status, reason = "agent_failed", "verification failed"
        except InfraError as exc:
            patch, status, reason, blocker = None, "infra", str(exc), None
        patch, reason, status = clip_patch(patch, reason, status)
        patch, reason, status = self.withhold_secrets(patch, reason, status)
        redact = self.redactor.text
        report = TurnReport(
            base_sha=self.base_sha, patch=(patch.text or None) if patch else None,
            files_changed=patch.files_changed if patch else 0, turn_no=n, status=status, reason=redact(reason),
            summary=redact(outcome.summary)[:MAX_SUMMARY], verification_passed=verified,
            agent_session_ref=outcome.session_ref, cost_usd=outcome.cost_usd,
            blocker=blocker.model_copy(update={"detail": redact(blocker.detail)[:500]}) if blocker else None,
        )
        self.link.emit("turn.finished", {"status": status, "reason": reason, "files_changed": report.files_changed,
                                         "verification_passed": verified}, n)
        await self.link.flush(5)
        await self.ingest.put_turn_report(report)
        if status != "blocked":  # ingest hands a blocked turn out again once its blocker clears
            self.reported.add(n)
        return report

    def withhold_secrets(self, patch: Patch | None, reason: str, status: TurnStatus) -> tuple[Patch | None, str, TurnStatus]:
        if patch is None or not self.redactor.leaks(patch.text):
            return patch, reason, status
        return None, f"{reason}; {SECRET_IN_PATCH}".lstrip("; "), "agent_failed" if status == "succeeded" else status

    async def seat_tick(self) -> None:
        assert self.seat
        try:
            await self.seat.tick()
        except SeatUnavailable as exc:
            log.warning("%s", exc)

    async def watch(self) -> None:
        """The seat's clock: rotation write-back, enrollment capture, a refused checkout retried, sign-in seen."""
        while True:
            await asyncio.sleep(self.cfg.seat_tick_s)
            await self.seat_tick()

    def signed_in(self) -> bool | None:
        return self.seat.signed_in() if self.seat else None

    def start(self, turn: RunTurn) -> None:
        stop = asyncio.Event()
        self.running = Running(turn, stop, asyncio.create_task(self.run_turn(turn, stop)))

    def state(self) -> None:
        self.link.set_state(self.running.turn.turn_no if self.running else None, True, self.signed_in())

    async def apply(self, dset: DirectiveSet) -> int | None:
        return await self.apply_turn(dset.turn)

    async def apply_turn(self, directive: TurnDirective | None) -> int | None:
        running = self.running
        assert self.inp
        if isinstance(directive, RunTurn) and self.inp.purpose is Purpose.ENROLL:
            log.warning("ignoring run for turn %s: an enrollment takes no turns", directive.turn_no)
        elif isinstance(directive, RunTurn):
            if running is None and directive.turn_no not in self.reported:
                self.interrupted.discard(directive.turn_no)
                self.start(directive)
                self.state()
            elif running and running.turn.turn_no != directive.turn_no:
                log.warning("ignoring run for turn %s while turn %s runs", directive.turn_no, running.turn.turn_no)
        elif isinstance(directive, Interrupt):
            if running and running.turn.turn_no == directive.turn_no and directive.turn_no not in self.interrupted:
                self.interrupted.add(directive.turn_no)
                running.stop.set()
        elif isinstance(directive, Close):
            if running:  # ingest sends close only between turns; stop a straggler rather than lose its report
                running.stop.set()
                await running.task
                self.running = None
            await self.shutdown()
            return await self.final(ExitCode.OK, "closed", directive.reason)
        return None

    async def serve(self) -> int:
        assert self.inp
        self.state()
        watcher = asyncio.ensure_future(self.watch()) if self.seat else None
        changed: asyncio.Future | None = None
        try:
            while True:
                if self.running and self.running.task.done():
                    report = self.running.task.result()
                    self.running = None
                    self.state()
                    if report.status == "infra":
                        return await self.final(ExitCode.INFRA, "infra", f"turn {report.turn_no}: {report.reason}")
                    await self.between_turns()
                if self.inp.purpose is Purpose.ENROLL and self.signed_in():
                    # The broker holds the capture. Tell ingest, which records it as the enrollment's success, then end.
                    self.state()
                    return await self.final(ExitCode.OK, "closed", "enrolled")
                if self.seat:
                    self.seat.changed.clear()
                    changed = asyncio.ensure_future(self.seat.changed.wait())
                fetch = asyncio.ensure_future(self.link.next_set())
                waits: set[asyncio.Future] = {fetch, *([self.running.task] if self.running else []),
                                              *([changed, watcher] if changed and watcher else [])}
                done, _ = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                if watcher in done:
                    watcher.result()  # raises Gone when the broker says this attempt is over
                if changed is not None:
                    if changed in done:
                        self.state()
                    changed.cancel()
                if fetch not in done:
                    fetch.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await fetch
                    continue
                if (code := await self.apply(fetch.result())) is not None:
                    return code
        finally:
            for fut in (watcher, changed):
                if fut and not fut.done():
                    fut.cancel()
            if self.running and not self.running.task.done():
                self.running.task.cancel()
                with contextlib.suppress(BaseException):
                    await self.running.task
            await self.shutdown()

    async def between_turns(self) -> None:
        pass

    async def shutdown(self) -> None:
        pass

    async def final(self, exit_code: ExitCode, status: DigestStatus, reason: str) -> int:
        if self.seat:
            with contextlib.suppress(TimeoutError, Gone):
                await asyncio.wait_for(self.seat_tick(), FINAL_SYNC_S)
        try:
            patch = await self.snapshot()
        except InfraError as exc:
            patch, reason = None, f"{reason}; snapshot failed: {exc}"
        patch, reason, _ = clip_patch(patch, reason, "infra")
        patch, reason, _ = self.withhold_secrets(patch, reason, "infra")
        reason = self.redactor.text(reason)
        digest = OutcomeDigest(exit_code=exit_code, status=status, reason=reason[: OutcomeDigest.MAX_REASON])
        self.link.emit("runner.finished", {"digest": digest.model_dump(mode="json")})
        await self.link.close(30)
        await self.ingest.put_final_report(FinalReport(
            base_sha=self.base_sha, patch=(patch.text or None) if patch else None,
            files_changed=patch.files_changed if patch else 0, digest=digest,
        ))
        return int(exit_code)


class LiveSession(Session):
    def __init__(self, cfg: Config, ingest: Ingest, link: Link, redactor: Redactor) -> None:
        super().__init__(cfg, ingest, link, redactor)
        self.driver: AcpDriver | None = None
        self.broker: PermissionBroker | None = None
        self.streams = TextStreams(redactor, link.emit, link.delta)
        self.settings: ApplySettings | None = None
        self.applied_rev: int | None = None
        self.stashed: dict[str, Steer] = {}
        self.steered: set[str] = set()
        self.steer_wake = asyncio.Event()
        self.agent_lock = asyncio.Lock()
        self.briefs: list[TurnBrief] = []
        self.cold = False
        self.prompted = False
        self.signed_out = False  # the agent's CLI saw an expired login: respawn it once the owner signed in again
        self.turn_no: int | None = None
        self.turn_started = 0.0
        self.turn_timeout_s = 0
        self.cost_usd: float | None = None

    @property
    def dialect(self) -> Dialect:
        assert self.inp
        return DIALECTS[self.inp.agent.kind]

    async def serve(self) -> int:
        assert self.inp and self.inp.live
        self.broker = PermissionBroker(self.inp.attempt_no, self.inp.live.mode or "auto", self.link.emit,
                                       self.inp.live.permission_timeout_s)
        return await super().serve()

    async def between_turns(self) -> None:
        await self.configure()

    async def shutdown(self) -> None:
        if self.driver is not None:
            await self.driver.close()

    async def apply(self, dset: DirectiveSet) -> int | None:
        assert self.broker
        for answer in dset.answers:
            self.broker.answer(answer)
        self.broker.set_rules(dset.rules)
        self.stash_steers(dset.steers)
        self.record_settings(dset.settings)
        if (code := await self.apply_turn(dset.turn)) is not None:
            return code
        await self.configure()
        return None

    def stash_steers(self, steers: tuple[Steer, ...]) -> None:
        for steer in steers:
            if steer.steer_id not in self.steered and steer.steer_id not in self.stashed:
                self.stashed[steer.steer_id] = steer
                self.steer_wake.set()

    def record_settings(self, settings: ApplySettings) -> None:
        assert self.broker
        if self.settings is not None and settings.rev <= self.settings.rev:
            return
        self.settings = settings
        self.broker.set_mode(settings.settings.mode)

    async def configure(self) -> None:
        async with self.agent_lock:
            driver, want = self.driver, self.settings
            if driver is None or want is None or want.rev == self.applied_rev or not driver.alive:
                return
            try:
                applied = await driver.configure(want.settings)
            except (RpcError, AgentExited):
                return
            except TimeoutError:
                try:
                    await self._restart(f"the agent left a settings change unanswered for {AGENT_RPC_TIMEOUT_S:g}s")
                    applied = await driver.configure(want.settings)
                except (AgentInfra, AgentExited, RpcError, TimeoutError) as exc:
                    log.warning("settings rev %s not applied: %s", want.rev, exc)
                    return
            self.report_settings(want, applied)

    def report_settings(self, want: ApplySettings, applied: Applied) -> None:
        self.applied_rev = want.rev
        self.link.emit("session.settings", SessionSettingsApplied(
            rev=want.rev, settings=want.settings, applied=applied.applied, reason=applied.reason,
            available_modes=applied.available_modes, available_models=applied.available_models).model_dump(mode="json"))

    def turn_left(self) -> float:
        assert self.broker and self.turn_no is not None
        now = asyncio.get_running_loop().time()
        waited = paused(self.broker.turn_waits(self.turn_no), self.turn_started, now)
        return self.turn_started + self.turn_timeout_s + waited - now

    async def on_request(self, req: AgentRequest) -> Reply:
        if self.turn_no is None or self.broker is None:
            return denied(req)
        return await self.broker.ask(self.turn_no, req, self.turn_left())

    def on_update(self, update: AgentUpdate) -> None:
        n = self.turn_no
        match update:
            case TextChunk(kind=kind, text=text, message_id=message_id):
                self.streams.text(n or 0, kind, text, message_id)
            case ToolUpdate(call=call):
                self.streams.break_block()
                self.link.emit("agent.tool_call", call.model_dump(mode="json"), n)
            case AgentEvent(type=type_, payload=payload):
                self.link.emit(type_, payload.model_dump(mode="json"), n)
            case UsageUpdate(data=data):
                cost = data.get("cost")
                if isinstance(cost, dict) and isinstance(cost.get("amount"), int | float):
                    self.cost_usd = float(cost["amount"])
                self.link.emit("agent.usage", data, n)

    async def ensure_agent(self) -> AcpDriver:
        assert self.inp and self.broker
        if self.driver is None:
            ctx = SessionContext(
                inp=self.inp, workspace=self.cfg.workspace, home=self.cfg.home,
                egress_proxy_url=self.cfg.egress_proxy_url, path=self.cfg.path, lang=self.cfg.lang,
                tool_env=self.cfg.tool_env, seat_env=self.seat.env() if self.seat else {})
            driver = AcpDriver(self.dialect, ctx, self.on_update, self.on_request, learn=self.redactor.learn)
            want = self.settings or ApplySettings(rev=-1, settings=LiveSettings(mode=self.broker.mode))
            try:
                applied = await driver.start(want.settings)
            except BaseException:
                await driver.close()
                raise
            self.driver = driver
            self.report_settings(want, applied)
        elif not self.driver.alive:
            await self.restart_agent("the agent exited")
        elif self.signed_out:
            # claude-agent-acp 0.95.0 recreates its query after a sign-out only under --hide-claude-auth, so on a
            # subscription a new /login needs a new agent process.
            await self.restart_agent("the owner signed in again")
        self.signed_out = False
        await self.configure()
        return self.driver

    async def restart_agent(self, reason: str) -> None:
        async with self.agent_lock:
            await self._restart(reason)

    async def _restart(self, reason: str) -> None:
        assert self.driver
        reloaded = await self.driver.restart()
        self.cold = self.cold or not reloaded
        self.prompted = self.prompted and reloaded
        self.link.emit("agent.restarted", AgentRestarted(reason=reason, reloaded=reloaded).model_dump(), self.turn_no)

    async def run_turn(self, turn: RunTurn, stop: asyncio.Event) -> TurnReport:
        assert self.inp and self.broker
        n = turn.turn_no
        self.streams.start_turn()
        self.cost_usd = None
        try:
            driver = await self.ensure_agent()
        except (AgentInfra, AgentExited) as exc:
            return await self.finish_turn(n, TurnOutcome("infra", f"the agent did not start: {exc}"[:2000]))
        history = turn.history or (tuple(self.briefs) if self.cold else ())
        self.cold = False
        self.link.emit("user.message", UserMessage(source="turn", actor=turn.actor, text=turn.instruction).model_dump(), n)
        self.link.emit("turn.started", {"instruction": turn.instruction, "resume": self.prompted}, n)
        self.turn_no, self.turn_started, self.turn_timeout_s = n, asyncio.get_running_loop().time(), turn.timeout_s
        prompt = asyncio.ensure_future(driver.prompt(prompt_text(turn.instruction, history), n))
        pump = asyncio.ensure_future(self.pump_steers(n))
        self.prompted = True
        try:
            stopped_by = await self.wait_turn(prompt, stop, n)
            result, exited = await self.end_prompt(prompt, n, stopped_by)
        except (AgentInfra, AgentExited) as exc:
            result, exited, stopped_by = None, None, None
            infra = f"the agent did not restart: {exc}"[:2000]
        else:
            infra = None
        finally:
            pump.cancel()
            self.streams.break_block()
            self.broker.end_turn(n)
            self.turn_no = None
            for steer_id in [k for k, s in self.stashed.items() if s.turn_no == n]:
                del self.stashed[steer_id]
        outcome = TurnOutcome("infra", infra) if infra else self.outcome(n, result, exited, stopped_by, turn.timeout_s)
        report = await self.finish_turn(n, outcome, verify=self.broker.mode != "plan")
        self.signed_out = outcome.blocker is not None and outcome.blocker.kind == "credential_expired"
        if report.status != "blocked":
            self.briefs.append(TurnBrief(turn_no=n, instruction=turn.instruction, summary=report.summary))
        return report

    async def wait_turn(self, prompt: asyncio.Future, stop: asyncio.Event, n: int
                        ) -> Literal["interrupt", "deadline"] | None:
        assert self.broker
        stopping = asyncio.ensure_future(stop.wait())
        try:
            while not prompt.done():
                left = self.turn_left()
                if left <= 0:
                    return "deadline"
                await asyncio.wait({prompt, stopping}, timeout=min(left, 1.0) if self.broker.asking(n) else left,
                                   return_when=asyncio.FIRST_COMPLETED)
                if not prompt.done() and stop.is_set():
                    return "interrupt"
            return None
        finally:
            stopping.cancel()

    async def end_prompt(self, prompt: asyncio.Future, n: int, stopped_by: str | None
                         ) -> tuple[PromptResult | None, str | None]:
        assert self.driver and self.broker
        if stopped_by is not None:
            await self.driver.cancel()
            self.broker.end_turn(n)
            try:
                await asyncio.wait_for(asyncio.shield(prompt), CANCEL_GRACE_S)
            except TimeoutError:
                await self.restart_agent(f"the agent ignored session/cancel for {CANCEL_GRACE_S:g}s")
                with contextlib.suppress(AgentExited, asyncio.CancelledError):
                    await prompt
                return PromptResult(stop="cancelled"), None
            except AgentExited:
                pass
        try:
            return prompt.result(), None
        except AgentExited as exc:
            return None, str(exc).strip()[-500:] or "no output"

    def outcome(self, n: int, result: PromptResult | None, exited: str | None, stopped_by: str | None,
                timeout_s: int) -> TurnOutcome:
        assert self.driver and self.broker
        common = {"summary": self.streams.last_text, "session_ref": self.driver.session_id, "cost_usd": self.cost_usd}
        if stopped_by == "deadline":
            return TurnOutcome("timed_out", f"turn soft deadline of {timeout_s:.0f}s reached", **common)
        if stopped_by == "interrupt":
            return TurnOutcome("interrupted", "interrupted by directive", **common)
        if exited is not None or result is None:
            return TurnOutcome("agent_failed", f"agent exited: {exited}", **common)
        if result.error is not None:
            err = result.error
            status, reason, blocker = self.dialect.classify(err.message, err.status, self.driver.stderr_tail(),
                                                            self.driver.ctx)
            return TurnOutcome(status, reason, blocker=blocker, **common)
        if result.stop == "end_turn":
            return TurnOutcome("succeeded", **common)
        if result.stop == "max_turn_requests":
            return TurnOutcome("capped", "max_turn_requests", **common)
        if result.stop == "cancelled" and (denial := self.broker.denials.get(n)) is not None:
            return TurnOutcome("interrupted", denial.ended_turn(), **common)
        return TurnOutcome("agent_failed", f"the agent stopped: {result.stop}", **common)

    async def pump_steers(self, n: int) -> None:
        assert self.driver
        while True:
            await self.driver.prompting.wait()
            await self.send_stashed_steers(n)
            await self.steer_wake.wait()

    async def send_stashed_steers(self, n: int) -> None:
        assert self.driver
        self.steer_wake.clear()
        for steer in [s for s in self.stashed.values() if s.turn_no == n]:
            del self.stashed[steer.steer_id]
            self.steered.add(steer.steer_id)
            if await self.driver.steer(steer.text):
                self.link.emit("user.message", UserMessage(source="steer", steer_id=steer.steer_id,
                                                           actor=steer.actor, text=steer.text).model_dump(), n)


def clip_patch(patch: Patch | None, reason: str, status: TurnStatus) -> tuple[Patch | None, str, TurnStatus]:
    if patch and len(patch.text) > MAX_PATCH_CHARS:
        failed: TurnStatus = "blocked" if status == "blocked" else "agent_failed"
        return None, f"{reason}; patch exceeds {MAX_PATCH_CHARS} chars".lstrip("; "), failed
    return patch, reason, status


def open_seat(cfg: Config, inp: RunnerInput, http: httpx.AsyncClient, redactor: Redactor, link: Link) -> Seat | None:
    """The attempt's seat, or None for the keyless stub. A stored credential needs the broker; an unstored one must not
    have it (its pool has no route there anyway)."""
    sub = inp.agent.subscription
    if sub is None:
        return None
    client = None
    if sub.storage is Storage.SEALED:
        if not cfg.broker_url:
            raise SeatUnavailable("BROKER_URL is not set for a stored subscription")
        client = SeatClient(http, cfg.broker_url, cfg.grant, cfg.ingest_retry_s)
    return Seat(sub, inp.purpose, cfg.home, client, redactor, lambda data: link.emit("runner.error", data))


def write_task_files(workspace: Path, inp: RunnerInput) -> None:
    root = workspace / ".aidlc"
    for f in inp.context:
        path = root / "context" / f.path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f.content)
    context = "\n".join(f"- .aidlc/context/{f.path}" for f in inp.context) or "- (none)"
    verify = "\n".join(f"- `{c}`" for c in inp.verify_commands) or "- (none)"
    root.mkdir(parents=True, exist_ok=True)
    attended = ("- You run unattended. Nobody will answer questions.\n"
                if inp.live is None or inp.live.mode in (None, "auto") else
                "- A person may answer your questions and approve your actions while you work.\n")
    (root / "TASK.md").write_text(
        f"# Task {inp.task_id}\n\n"
        f"## Context files (read on demand)\n\n{context}\n\n"
        f"## Verify commands (all must pass)\n\n{verify}\n\n"
        "## Rules\n\n"
        f"{attended}"
        "- Work only inside this repository. Do not modify `.aidlc/`.\n"
        "- Do not push or change remotes. Your working tree is collected after each turn.\n"
        f"- Read {ENVIRONMENT_GUIDE} before you install packages, build, test or run an app.\n"
        "- Finish with a short summary of what you changed.\n"
    )


async def attempt(cfg: Config) -> int:
    try:
        grant = grant_attempt(cfg.grant)
    except ValueError as exc:
        log.error("%s is missing or malformed: %s", GRANT_ENV, type(exc).__name__)
        return int(ExitCode.INFRA)
    cfg.home.mkdir(parents=True, exist_ok=True)
    # trust_env=False: a pool's HTTPS_PROXY is for the vendor CLI, never for ingest or the broker.
    async with httpx.AsyncClient(timeout=30, trust_env=False) as http, \
            httpx.AsyncClient(timeout=30, trust_env=False, verify=cfg.broker_ca or True) as broker_http:
        ingest = Ingest(http, cfg.ingest_url, grant.task_id, grant.attempt_no, cfg.grant, cfg.link_key,
                        cfg.ingest_retry_s)
        redactor = Redactor()
        redactor.learn({GRANT_ENV: cfg.grant, LINK_KEY_ENV: cfg.link_key})
        link: Link | None = None
        try:
            inp = await ingest.get_input()
            link = Link(cfg.ingest_url, grant.task_id, grant.attempt_no, cfg.grant, cfg.link_key, redactor.scrub,
                        cfg.ingest_retry_s)
            link.start()
            session = Session(cfg, ingest, link, redactor) if inp.live is None else LiveSession(cfg, ingest, link, redactor)
            session.inp = inp
            link.emit("runner.started", {"pid": os.getpid(), "agent": grant.agent.value})
            try:
                session.seat = open_seat(cfg, inp, broker_http, redactor, link)
                if inp.repo is not None:
                    await session.clone(inp)
                if session.seat:
                    await session.seat.start()
            except (InfraError, SeatUnavailable) as exc:
                return await session.final(ExitCode.INFRA, "infra", str(exc))
            if inp.repo is not None:
                link.emit("repo.cloned", {"repo": inp.repo.name, "base_ref": inp.repo.base_ref,
                                          "base_sha": session.base_sha})
            return await session.serve()
        except Gone:
            log.warning("attempt superseded (410); exiting without a final report")
            return int(ExitCode.OK)
        except IngestFailed as exc:
            log.error("%s", exc)
            return int(ExitCode.INFRA)
        finally:
            if link is not None:
                link.abort()


async def daemon(cfg: Config) -> int:
    make_undumpable()
    if not cfg.link_key:
        log.error("no %s: a repeated start of this attempt's runner gets none, and the first start's runner is the "
                  "attempt's", LINK_KEY_ENV)
        return int(ExitCode.DUPLICATE)
    lock = take_lock(cfg.runner_dir)
    if lock is None:
        return int(ExitCode.DUPLICATE)
    pid = os.getpid()
    write_state(cfg.runner_dir, pid, None)
    loop = asyncio.get_running_loop()
    main = asyncio.current_task()
    assert main
    terminated = False

    def on_sigterm() -> None:
        nonlocal terminated
        terminated = True
        main.cancel()

    loop.add_signal_handler(signal.SIGTERM, on_sigterm)
    code = int(ExitCode.INFRA)
    try:
        code = await attempt(cfg)
    except asyncio.CancelledError:
        if not terminated:
            raise
        code = int(ExitCode.SIGTERM)
    except Exception:
        log.exception("runner crashed")
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        write_state(cfg.runner_dir, pid, code)
        os.close(lock)
    return code


def main(argv: list[str]) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    command = argv[0] if argv else ""
    if command == "status":
        print(json.dumps(runner_state(Path(os.environ.get("AIDLC_RUNNER_DIR", str(DEFAULT_DIR))))))
        return 0
    if command == "daemon":
        return asyncio.run(daemon(Config.from_env()))
    print("usage: python -m aidlc.runner {daemon|status}", file=sys.stderr)
    return 2

