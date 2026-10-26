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
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import httpx

from aidlc.contracts import (
    GRANT_ENV,
    AgentRestarted,
    ApplySettings,
    Close,
    DigestStatus,
    Directive,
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
    TurnReport,
    TurnStatus,
    UserMessage,
)
from aidlc.grant import AttemptGrant

from .acp import (
    AcpDriver,
    AgentExited,
    AgentUpdate,
    Applied,
    PlanUpdate,
    PromptResult,
    RpcError,
    TextChunk,
    ToolUpdate,
    UsageUpdate,
    make_undumpable,
)
from .adapters import AgentInfra, TurnContext, TurnOutcome, adapter_class, prompt_text
from .dialects import DIALECTS, Dialect, SessionContext
from .driver import drive, killpg
from .events import EventSink, Gone, Ingest, IngestFailed
from .link import Link
from .permissions import AgentRequest, PermissionBroker, Reply, denied, paused_s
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
CANCEL_GRACE_S = 10.0  # session/cancel, then kill and respawn the agent


@dataclass(frozen=True)
class Config:
    grant: str
    ingest_url: str
    gateway_url: str
    git_url: str
    egress_proxy_url: str | None
    home: Path
    workspace: Path
    runner_dir: Path
    path: str
    lang: str
    gateway_wait_s: float = 120
    ingest_retry_s: float = 300
    broker_url: str | None = None  # credential-broker; set only in pools whose profile stores the credential
    broker_ca: str | None = None  # the broker's TLS CA bundle; None = system roots
    seat_tick_s: float = 5

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        env = dict(os.environ if env is None else env)
        return cls(
            grant=env.get(GRANT_ENV, ""),
            ingest_url=env["INGEST_URL"],
            gateway_url=env["GATEWAY_URL"],
            git_url=env["GIT_URL"],
            egress_proxy_url=env.get("EGRESS_PROXY_URL") or None,
            home=Path(env.get("HOME", "/workspace/home")),
            workspace=Path(env.get("WORKSPACE", "/workspace/repo")),
            runner_dir=Path(env.get("AIDLC_RUNNER_DIR", str(DEFAULT_DIR))),
            path=env.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            lang=env.get("LANG", "C.UTF-8"),
            gateway_wait_s=float(env.get("AIDLC_GATEWAY_WAIT_S", "120")),
            ingest_retry_s=float(env.get("AIDLC_INGEST_RETRY_S", "300")),
            broker_url=env.get("BROKER_URL") or None,
            broker_ca=env.get("BROKER_CA_FILE") or None,
            seat_tick_s=float(env.get("AIDLC_SEAT_TICK_S", "5")),
        )

    def base_env(self) -> dict[str, str]:
        """What git and the verify commands see. Never the runner's own env, which holds the grant."""
        return {"PATH": self.path, "HOME": str(self.home), "LANG": self.lang, "GIT_TERMINAL_PROMPT": "0"}


def grant_attempt(token: str) -> AttemptGrant:
    """The grant body, unverified: the runner holds no key, and ingest checks the signature on every call."""
    body = token.split(".", 1)[0]
    return AttemptGrant.model_validate_json(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))


class InfraError(Exception):
    pass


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
    """One attempt: the clone, the inbox loop, at most one running turn, and the final report."""

    def __init__(self, cfg: Config, ingest: Ingest, sink: EventSink | Link, redactor: Redactor) -> None:
        self.cfg = cfg
        self.ingest = ingest
        self.sink = sink
        self.redactor = redactor
        self.inp: RunnerInput | None = None
        self.seat: Seat | None = None  # subscription only
        self.base_sha: str | None = None
        self.running: Running | None = None
        self.reported: set[int] = set()
        self.session_ref: str | None = None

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
            self.sink.emit("verify.finished", {"command": cmd, "exit_code": code, "output_tail": out[-2000:]}, turn_no)
            if code != 0:
                return False
        return True

    # ------------------------------------------------------------------ turns

    async def run_turn(self, turn: RunTurn, stop: asyncio.Event) -> TurnReport:
        assert self.inp
        n = turn.turn_no
        self.sink.emit("turn.started", {"instruction": turn.instruction, "resume": self.session_ref is not None}, n)
        ctx = TurnContext(
            inp=self.inp, turn=turn, workspace=self.cfg.workspace, home=self.cfg.home, grant=self.cfg.grant,
            gateway_url=self.cfg.gateway_url, resume_ref=self.session_ref, egress_proxy_url=self.cfg.egress_proxy_url,
            path=self.cfg.path, lang=self.cfg.lang, gateway_wait_s=self.cfg.gateway_wait_s,
            seat_env=self.seat.env() if self.seat else {},
        )
        adapter = adapter_class(self.inp.agent.kind)(ctx)
        outcome = await drive(adapter, lambda type_, data: self.sink.emit(type_, data, n), turn.timeout_s, stop)
        return await self.finish_turn(n, outcome)

    async def finish_turn(self, n: int, outcome: TurnOutcome, verify: bool = True) -> TurnReport:
        """Every turn's tail: the seat, the cumulative patch, verification, redaction, the report."""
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
            agent_session_ref=outcome.session_ref, num_turns=outcome.num_turns, cost_usd=outcome.cost_usd,
            blocker=blocker.model_copy(update={"detail": redact(blocker.detail)[:500]}) if blocker else None,
        )
        self.sink.emit("turn.finished", {"status": status, "reason": reason, "files_changed": report.files_changed,
                                         "verification_passed": verified}, n)
        await self.sink.flush(5)
        await self.ingest.put_turn_report(report)
        if status != "blocked":  # ingest hands a blocked turn out again once its blocker clears
            self.reported.add(n)
        self.session_ref = outcome.session_ref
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

    async def apply(self, directive: Directive) -> int | None:
        """Act on one directive. Returns the exit code when the session is over."""
        running = self.running
        assert self.inp
        if isinstance(directive, RunTurn) and self.inp.purpose is Purpose.ENROLL:
            log.warning("ignoring run for turn %s: an enrollment takes no turns", directive.turn_no)
        elif isinstance(directive, RunTurn):
            if running is None and directive.turn_no not in self.reported:
                self.start(directive)
            elif running and running.turn.turn_no != directive.turn_no:
                log.warning("ignoring run for turn %s while turn %s runs", directive.turn_no, running.turn.turn_no)
        elif isinstance(directive, Interrupt):
            if running and running.turn.turn_no == directive.turn_no:
                running.stop.set()
        elif isinstance(directive, Close):
            if running:  # ingest sends close only between turns; stop a straggler rather than lose its report
                running.stop.set()
                await running.task
                self.running = None
            return await self.final(ExitCode.OK, "closed", directive.reason)
        return None

    async def serve(self) -> int:
        assert self.inp
        watcher = asyncio.ensure_future(self.watch()) if self.seat else None
        changed: asyncio.Future | None = None
        try:
            while True:
                if self.running and self.running.task.done():
                    report = self.running.task.result()
                    self.running = None
                    if report.status == "infra":
                        return await self.final(ExitCode.INFRA, "infra", f"turn {report.turn_no}: {report.reason}")
                if self.inp.purpose is Purpose.ENROLL and self.signed_in():
                    # The broker holds the capture. Tell ingest, which records it as the enrollment's success, then end.
                    await self.ingest.poll(0, ready=True, signed_in=True)
                    return await self.final(ExitCode.OK, "closed", "enrolled")
                current = self.running.turn.turn_no if self.running else 0
                if self.seat:
                    self.seat.changed.clear()
                    changed = asyncio.ensure_future(self.seat.changed.wait())
                poll = asyncio.ensure_future(self.ingest.poll(current, ready=True, signed_in=self.signed_in()))
                waits: set[asyncio.Future] = {poll, *([self.running.task] if self.running else []),
                                              *([changed, watcher] if changed and watcher else [])}
                done, _ = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
                if watcher in done:
                    watcher.result()  # raises Gone when the broker says this attempt is over
                if changed and not changed.done():
                    changed.cancel()
                if poll not in done:  # the turn ended or signed_in flipped: re-poll at once
                    poll.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Gone, IngestFailed):
                        await poll
                    continue
                if (code := await self.apply(poll.result())) is not None:
                    return code
        finally:
            for fut in (watcher, changed):
                if fut and not fut.done():
                    fut.cancel()
            if self.running and not self.running.task.done():
                self.running.task.cancel()
                with contextlib.suppress(BaseException):
                    await self.running.task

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
        self.sink.emit("runner.finished", {"digest": digest.model_dump(mode="json")})
        await self.sink.close(30)
        await self.ingest.put_final_report(FinalReport(
            base_sha=self.base_sha, patch=(patch.text or None) if patch else None,
            files_changed=patch.files_changed if patch else 0, digest=digest,
        ))
        return int(exit_code)


class LiveSession(Session):
    """One live attempt: the link instead of the long poll, and one ACP agent process for every turn.

    Each DirectiveSet is applied in field order, and every item is a no-op once applied: settings by rev, rules
    as a set, answers by request_id, steers by steer_id, the turn slot by turn_no.
    """

    def __init__(self, cfg: Config, ingest: Ingest, link: Link, redactor: Redactor) -> None:
        super().__init__(cfg, ingest, link, redactor)
        self.link = link
        self.driver: AcpDriver | None = None
        self.broker: PermissionBroker | None = None
        self.streams = TextStreams(redactor, link.emit, link.delta)
        self.settings: ApplySettings | None = None  # the newest desired settings
        self.applied_rev: int | None = None  # the rev the agent runs with
        self.stashed: dict[str, Steer] = {}  # accepted, not yet handed to the agent
        self.steered: set[str] = set()
        self.steer_wake = asyncio.Event()
        self.interrupted: set[int] = set()
        self.briefs: list[TurnBrief] = []  # this attempt's finished turns, for an agent that lost its session
        self.cold = False  # the agent's session was lost: the next prompt carries the briefs
        self.prompted = False  # the agent's current session has run a turn
        self.turn_no: int | None = None
        self.turn_started = 0.0
        self.turn_timeout_s = 0
        self.cost_usd: float | None = None

    @property
    def dialect(self) -> Dialect:
        assert self.inp
        return DIALECTS[self.inp.agent.kind]

    def state(self) -> None:
        self.link.set_state(self.running.turn.turn_no if self.running else None, True, self.signed_in())

    # ------------------------------------------------------------------ the directive loop

    async def serve(self) -> int:
        assert self.inp and self.inp.live
        self.broker = PermissionBroker(self.inp.attempt_no, self.inp.live.mode or "auto", self.link.emit,
                                       self.inp.live.permission_timeout_s)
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
                    if self.settings is not None and self.applied_rev != self.settings.rev:
                        await self.configure()  # refused while the turn ran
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
            if self.driver is not None:
                await self.driver.close()

    async def apply(self, dset: DirectiveSet) -> int | None:
        assert self.broker
        await self.apply_settings(dset.settings)
        self.broker.set_rules(dset.rules)
        for answer in dset.answers:
            self.broker.answer(answer)
        for steer in dset.steers:
            if steer.steer_id not in self.steered and steer.steer_id not in self.stashed:
                self.stashed[steer.steer_id] = steer
                self.steer_wake.set()
        running, turn = self.running, dset.turn
        if isinstance(turn, RunTurn):
            if running is None and turn.turn_no not in self.reported:
                self.interrupted.discard(turn.turn_no)
                self.start(turn)
                self.state()
            elif running and running.turn.turn_no != turn.turn_no:
                log.warning("ignoring run for turn %s while turn %s runs", turn.turn_no, running.turn.turn_no)
        elif isinstance(turn, Interrupt):
            if running and running.turn.turn_no == turn.turn_no and turn.turn_no not in self.interrupted:
                self.interrupted.add(turn.turn_no)
                running.stop.set()
        elif isinstance(turn, Close):
            if running:  # ingest closes between turns; stop a straggler rather than lose its report
                running.stop.set()
                await running.task
                self.running = None
            if self.driver is not None:
                await self.driver.close()
            return await self.final(ExitCode.OK, "closed", turn.reason)
        return None

    async def apply_settings(self, settings: ApplySettings) -> None:
        assert self.broker
        if self.settings is not None and settings.rev <= self.settings.rev:
            return
        self.settings = settings
        self.broker.set_mode(settings.settings.mode)
        if self.driver is not None and self.driver.alive:
            await self.configure()

    async def configure(self) -> None:
        assert self.driver and self.settings
        want = self.settings
        try:
            applied = await self.driver.configure(want.settings)
        except RpcError:
            return  # the agent refused a change mid-turn; serve retries when the turn ends
        except AgentExited:
            return  # the respawned agent gets it
        self.report_settings(want, applied)

    def report_settings(self, want: ApplySettings, applied: Applied) -> None:
        self.applied_rev = want.rev
        self.sink.emit("session.settings", SessionSettingsApplied(
            rev=want.rev, settings=want.settings, applied=applied.applied, reason=applied.reason,
            available_modes=applied.available_modes, available_models=applied.available_models).model_dump(mode="json"))

    # ------------------------------------------------------------------ the agent's callbacks

    def turn_left(self) -> float:
        assert self.broker and self.turn_no is not None
        now = asyncio.get_running_loop().time()
        paused = paused_s(self.broker.turn_waits(self.turn_no), self.turn_started, now)
        return self.turn_started + self.turn_timeout_s + paused - now

    async def on_request(self, req: AgentRequest) -> Reply:
        if self.turn_no is None or self.broker is None:
            return denied(req)  # nothing asks between turns; nobody would be waiting for it
        return await self.broker.ask(self.turn_no, req, self.turn_left())

    def on_update(self, update: AgentUpdate) -> None:
        n = self.turn_no
        match update:
            case TextChunk(kind=kind, text=text, message_id=message_id):
                self.streams.text(n or 0, kind, text, message_id)
            case ToolUpdate(call=call):
                self.streams.break_block()
                self.sink.emit("agent.tool_call", call.model_dump(mode="json"), n)
            case PlanUpdate(plan=plan):
                self.sink.emit("agent.plan", plan.model_dump(mode="json"), n)
            case UsageUpdate(data=data):
                cost = data.get("cost")
                if isinstance(cost, dict) and isinstance(cost.get("amount"), int | float):
                    self.cost_usd = float(cost["amount"])
                self.sink.emit("agent.usage", data, n)

    # ------------------------------------------------------------------ one turn

    async def ensure_agent(self) -> AcpDriver:
        """The attempt's one agent: started on the first turn, respawned if it died since."""
        assert self.inp and self.broker
        if self.driver is None:
            ctx = SessionContext(
                inp=self.inp, workspace=self.cfg.workspace, home=self.cfg.home, grant=self.cfg.grant,
                gateway_url=self.cfg.gateway_url, egress_proxy_url=self.cfg.egress_proxy_url, path=self.cfg.path,
                lang=self.cfg.lang, gateway_wait_s=self.cfg.gateway_wait_s,
                seat_env=self.seat.env() if self.seat else {})
            driver = AcpDriver(self.dialect, ctx, self.on_update, self.on_request)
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
        if self.settings is not None and self.applied_rev != self.settings.rev:
            await self.configure()
        return self.driver

    async def restart_agent(self, reason: str) -> None:
        assert self.driver
        reloaded = await self.driver.restart()
        self.cold = self.cold or not reloaded
        self.prompted = self.prompted and reloaded
        self.sink.emit("agent.restarted", AgentRestarted(reason=reason, reloaded=reloaded).model_dump(), self.turn_no)

    async def run_turn(self, turn: RunTurn, stop: asyncio.Event) -> TurnReport:
        assert self.inp and self.broker
        n = turn.turn_no
        self.streams.start_turn()
        self.cost_usd = None
        try:
            driver = await self.ensure_agent()
        except (AgentInfra, AgentExited) as exc:  # an agent that cannot start, or dies as it starts
            return await self.finish_turn(n, TurnOutcome("infra", f"the agent did not start: {exc}"[:2000]))
        history = turn.history or (tuple(self.briefs) if self.cold else ())
        self.cold = False
        self.sink.emit("user.message", UserMessage(source="turn", actor="", text=turn.instruction).model_dump(), n)
        self.sink.emit("turn.started", {"instruction": turn.instruction, "resume": self.prompted}, n)
        self.turn_no, self.turn_started, self.turn_timeout_s = n, asyncio.get_running_loop().time(), turn.timeout_s
        prompt = asyncio.ensure_future(driver.prompt(prompt_text(turn.instruction, history), n))
        pump = asyncio.ensure_future(self.pump_steers(n))
        self.prompted = True
        try:
            stopped_by = await self.wait_turn(prompt, stop, n)
            result, exited = await self.end_prompt(prompt, n, stopped_by)
        except (AgentInfra, AgentExited) as exc:  # the cancel ladder could not respawn the agent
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
                del self.stashed[steer_id]  # missed: the turn ended before the agent heard it
        outcome = TurnOutcome("infra", infra) if infra else self.outcome(result, exited, stopped_by, turn.timeout_s)
        # plan edits nothing, so there is nothing to verify, and failing the turn for it would be wrong
        report = await self.finish_turn(n, outcome, verify=self.broker.mode != "plan")
        if report.status != "blocked":
            self.briefs.append(TurnBrief(turn_no=n, instruction=turn.instruction, summary=report.summary))
        return report

    async def wait_turn(self, prompt: asyncio.Future, stop: asyncio.Event, n: int
                        ) -> Literal["interrupt", "deadline"] | None:
        """Until the prompt ends, an interrupt, or the soft deadline, whose clock stops while a person is asked."""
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
        """The prompt's result, or the exit tail of an agent that died. Stopping is session/cancel, then, after
        CANCEL_GRACE_S, killing and respawning the agent: the session goes on either way."""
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

    def outcome(self, result: PromptResult | None, exited: str | None, stopped_by: str | None,
                timeout_s: int) -> TurnOutcome:
        assert self.driver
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
        return TurnOutcome("agent_failed", f"the agent stopped: {result.stop}", **common)

    async def pump_steers(self, n: int) -> None:
        """Hand each accepted steer for turn n to the agent once its prompt runs. A taken steer is told as
        user.message; one the agent refuses is missed, and the control plane says so."""
        assert self.driver
        while True:
            await self.driver.prompting.wait()
            for steer in [s for s in self.stashed.values() if s.turn_no == n]:
                del self.stashed[steer.steer_id]
                self.steered.add(steer.steer_id)
                if await self.driver.steer(steer.text):
                    self.sink.emit("user.message", UserMessage(source="steer", steer_id=steer.steer_id,
                                                               actor=steer.actor, text=steer.text).model_dump(), n)
            self.steer_wake.clear()
            await self.steer_wake.wait()


def clip_patch(patch: Patch | None, reason: str, status: TurnStatus) -> tuple[Patch | None, str, TurnStatus]:
    if patch and len(patch.text) > MAX_PATCH_CHARS:
        failed: TurnStatus = "blocked" if status == "blocked" else "agent_failed"
        return None, f"{reason}; patch exceeds {MAX_PATCH_CHARS} chars".lstrip("; "), failed
    return patch, reason, status


def open_seat(cfg: Config, inp: RunnerInput, http: httpx.AsyncClient, redactor: Redactor, sink: EventSink | Link
              ) -> Seat | None:
    """The attempt's seat, or None in gateway mode. A stored credential needs the broker; an unstored one must not
    have it (its pool has no route there anyway)."""
    sub = inp.agent.subscription
    if sub is None:
        return None
    client = None
    if sub.storage is Storage.SEALED:
        if not cfg.broker_url:
            raise SeatUnavailable("BROKER_URL is not set for a stored subscription")
        client = SeatClient(http, cfg.broker_url, cfg.grant, cfg.ingest_retry_s)
    return Seat(sub, inp.purpose, cfg.home, client, redactor, lambda data: sink.emit("runner.error", data))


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
        ingest = Ingest(http, cfg.ingest_url, grant.task_id, grant.attempt_no, cfg.grant, cfg.ingest_retry_s)
        redactor = Redactor()
        sink: EventSink | Link | None = None
        try:
            inp = await ingest.get_input()
            session: Session
            if inp.live is None:
                sink = EventSink(ingest, redactor.scrub)
                session = Session(cfg, ingest, sink, redactor)
            else:
                sink = Link(cfg.ingest_url, grant.task_id, grant.attempt_no, cfg.grant, redactor.scrub,
                            cfg.ingest_retry_s)
                session = LiveSession(cfg, ingest, sink, redactor)
            sink.start()
            session.inp = inp
            sink.emit("runner.started", {"pid": os.getpid(), "agent": grant.agent.value})
            try:
                session.seat = open_seat(cfg, inp, broker_http, redactor, sink)
                if inp.repo is not None:
                    await session.clone(inp)
                if session.seat:
                    await session.seat.start()
            except (InfraError, SeatUnavailable) as exc:
                return await session.final(ExitCode.INFRA, "infra", str(exc))
            if inp.repo is not None:
                sink.emit("repo.cloned", {"repo": inp.repo.name, "base_ref": inp.repo.base_ref,
                                          "base_sha": session.base_sha})
            return await session.serve()
        except Gone:
            log.warning("attempt superseded (410); exiting without a final report")
            return int(ExitCode.OK)
        except IngestFailed as exc:
            log.error("%s", exc)
            return int(ExitCode.INFRA)
        finally:
            if sink is not None:
                sink.abort()


async def daemon(cfg: Config) -> int:
    make_undumpable()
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

