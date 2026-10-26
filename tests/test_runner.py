import asyncio
import contextlib
import dataclasses
import json
import logging
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import uvicorn
from fastapi import Body, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import TypeAdapter

from aidlc.contracts import (
    LINK_GONE,
    LINK_KEY_HEADER,
    SUBSCRIPTIONS,
    Ack,
    AgentKind,
    ApplySettings,
    DirectiveSet,
    Directives,
    Events,
    FinalReport,
    Hello,
    LinkState,
    LiveSettings,
    Purpose,
    RunnerEvent,
    RunnerFrame,
    RunnerInput,
    TurnDirective,
    TurnReport,
)
from aidlc.grant import AttemptGrant, new_keypair, sign
from aidlc.runner import daemon as daemon_mod
from aidlc.runner.daemon import SECRET_IN_PATCH, Config, daemon
from aidlc.runner.seat import Redactor, Seat
from aidlc.runner.state import runner_state, take_lock, write_state

PRIV, _PUB = new_keypair()
TASK_ID = "01JBX3ORDERS"
GRANT = sign(AttemptGrant(task_id=TASK_ID, attempt_no=1, sandbox_id="sb-1", tenant="acme", agent=AgentKind.STUB,
                          max_budget_usd=5, exp=int(time.time()) + 3600), PRIV)
LINK_KEY = "link-key-0123456789abcdef"
BASE = f"/internal/v1/attempts/{TASK_ID}/1"
WAIT = {"kind": "wait"}
GONE = object()
TURN = TypeAdapter(TurnDirective)
RUNNER_FRAME = TypeAdapter(RunnerFrame)


def run(n: int, instruction: str = "Implement Unit 'orders'.", timeout_s: int = 60) -> dict:
    return {"kind": "run", "turn_no": n, "instruction": instruction, "timeout_s": timeout_s}


def close(reason: str = "user") -> dict:
    return {"kind": "close", "reason": reason}


def sh(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True).stdout


class Server:
    def __init__(self, handler: type[BaseHTTPRequestHandler]) -> None:
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def stop(self) -> None:
        self.server.shutdown()


class FakeIngest:

    TICK_S = 0.05

    def __init__(self, inp: dict, script: Callable, trail: list | None = None) -> None:
        self.inp = inp
        self.script = script
        self.requests = 0
        self.polls: list[tuple[int, int]] = []
        self.signed: list[int | None] = []  # signed_in per poll; None when the runner did not say
        self.trail = [] if trail is None else trail  # shared with a FakeBroker, to see the order across both
        self.events: dict[int, RunnerEvent] = {}
        self.turns: dict[int, TurnReport] = {}
        self.final: FinalReport | None = None
        self.bad_auth = 0
        self.workspace: Path | None = None
        self.state: tuple[int | None, bool, bool | None] = (None, False, None)
        fake = self
        app = FastAPI()

        def seen(headers) -> None:
            fake.requests += 1
            if headers.get("authorization") != f"Bearer {GRANT}" or headers.get(LINK_KEY_HEADER) != LINK_KEY:
                fake.bad_auth += 1
                raise HTTPException(401, "grant and link key required")

        @app.get(f"{BASE}/input")
        def get_input(request: Request) -> dict:
            seen(request.headers)
            return fake.inp

        @app.put(f"{BASE}/report")
        def put_final(request: Request, body: dict = Body(...)) -> dict:
            seen(request.headers)
            assert fake.final is None, "FinalReport is sent once"
            fake.final = FinalReport.model_validate(body)
            return {}

        @app.put(BASE + "/turns/{turn_no}/report")
        def put_turn(turn_no: int, request: Request, body: dict = Body(...)) -> dict:
            seen(request.headers)
            report = TurnReport.model_validate(body)
            assert report.turn_no == turn_no
            fake.turns[turn_no] = report
            return {}

        @app.websocket(f"{BASE}/link")
        async def link(ws: WebSocket) -> None:
            seen(ws.headers)
            await ws.accept()
            await fake.serve(ws)

        class Quiet(uvicorn.Server):
            @contextlib.contextmanager
            def capture_signals(self):  # a server thread cannot install signal handlers
                yield

        self.server = Quiet(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="off"))
        threading.Thread(target=self.server.run, daemon=True).start()
        while not self.server.started:
            time.sleep(0.01)
        self.url = f"http://127.0.0.1:{self.server.servers[0].sockets[0].getsockname()[1]}"

    def stop(self) -> None:
        self.server.should_exit = True

    async def serve(self, ws: WebSocket) -> None:
        pushed: DirectiveSet | None = None

        async def push(always: bool) -> bool:
            nonlocal pushed
            current, ready, signed_in = self.state
            if not ready:
                return True
            self.polls.append((current or 0, 1))
            self.signed.append(None if signed_in is None else int(signed_in))
            self.trail.append(("poll", self.signed[-1]))
            directive = self.script(self, current or 0)
            if directive is GONE:
                await ws.close(LINK_GONE)
                return False
            turn = None if directive == WAIT else TURN.validate_python(directive)
            dset = DirectiveSet(settings=ApplySettings(rev=0, settings=LiveSettings(mode="auto")), turn=turn)
            if always or dset != pushed:
                await ws.send_text(Directives(set=dset).model_dump_json())
                pushed = dset
            return True

        frames = asyncio.ensure_future(ws.receive_text())
        try:
            while True:
                done, _ = await asyncio.wait({frames}, timeout=self.TICK_S)
                if not done:
                    if not await push(always=False):
                        return
                    continue
                frame = RUNNER_FRAME.validate_json(frames.result())
                frames = asyncio.ensure_future(ws.receive_text())
                if isinstance(frame, Hello | LinkState):
                    self.state = (frame.current, frame.ready, frame.signed_in)
                    if not await push(always=True):
                        return
                elif isinstance(frame, Events):
                    for e in frame.events:
                        self.events.setdefault(e.seq, e)
                    await ws.send_text(Ack(upto_seq=max(e.seq for e in frame.events)).model_dump_json())
        except WebSocketDisconnect:
            return
        finally:
            frames.cancel()

    def types(self, turn_no: int | None = None) -> list[str]:
        return [e.type for s, e in sorted(self.events.items()) if turn_no is None or e.turn_no == turn_no]


class FakeGateway(Server):
    """Stands in for llm-gateway's canned /v1/messages; counts calls that carry the grant."""

    def __init__(self) -> None:
        self.calls = 0
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers["content-length"]))
                ok = self.path == "/v1/messages" and self.headers.get("authorization") == f"Bearer {GRANT}"
                fake.calls += ok
                body = json.dumps({"type": "message", "role": "assistant",
                                   "content": [{"type": "text", "text": "canned"}]}).encode()
                self.send_response(200 if ok else 401)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        super().__init__(Handler)


@pytest.fixture(scope="module")
def gateway():
    gw = FakeGateway()
    yield gw
    gw.stop()


@pytest.fixture
def git_url(tmp_path: Path) -> str:
    src = tmp_path / "src-repo"
    src.mkdir()
    sh("git", "init", "-q", "-b", "main", cwd=src)
    (src / "README.md").write_text("demo\n")
    sh("git", "add", "-A", cwd=src)
    sh("git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "init", cwd=src)
    root = tmp_path / "git"
    root.mkdir()
    sh("git", "clone", "-q", "--bare", str(src), str(root / "demo.git"))
    return f"file://{root}"


VERIFY = f"{sys.executable} -m pytest -q -p no:cacheprovider tests"


def runner_input(repo: str | None = "demo", verify: tuple[str, ...] = (VERIFY,), stub_sleep_s: int = 0,
                 agent: dict | None = None, purpose: str = "work") -> dict:
    return RunnerInput(
        task_id=TASK_ID, attempt_no=1, repo={"name": repo} if repo else None, start_sha=None, purpose=purpose,
        context=[{"path": "construction/orders/spec.md", "content": "# spec\n"}],
        verify_commands=verify, agent={"kind": "stub", "stub_sleep_s": stub_sleep_s, **(agent or {})},
        live={"mode": "auto"} if purpose == "work" else None,
    ).model_dump(mode="json")


class Harness:
    def __init__(self, tmp_path: Path, git_url: str, gateway: FakeGateway, script: Callable,
                 broker: "FakeBroker | None" = None, path: str | None = None, **inp) -> None:
        self.ingest = FakeIngest(runner_input(**inp), script, broker.trail if broker else None)
        self.broker = broker
        self.cfg = Config(
            grant=GRANT, ingest_url=self.ingest.url, gateway_url=gateway.url, git_url=git_url, egress_proxy_url=None,
            home=tmp_path / "home", workspace=tmp_path / "repo", runner_dir=tmp_path / "runner",
            path=path or os.environ["PATH"], lang="C.UTF-8", gateway_wait_s=5, ingest_retry_s=3,
            broker_url=broker.url if broker else None, seat_tick_s=0.2, link_key=LINK_KEY,
        )
        self.ingest.workspace = self.cfg.workspace

    def run(self, timeout: float = 60) -> int:
        try:
            return asyncio.run(asyncio.wait_for(daemon(self.cfg), timeout))
        finally:
            self.ingest.stop()
            if self.broker:
                self.broker.stop()

    def everything(self) -> str:
        """Every byte the runner sent to ingest."""
        ing = self.ingest
        parts = [e.model_dump_json() for e in ing.events.values()] + [t.model_dump_json() for t in ing.turns.values()]
        return "\n".join(parts + ([ing.final.model_dump_json()] if ing.final else []))

    def state(self) -> dict:
        return json.loads((self.cfg.runner_dir / "state.json").read_text())


def two_turns_then_close(f: FakeIngest, current: int):
    if current:
        return WAIT
    if 1 not in f.turns:
        return run(1)
    if 2 not in f.turns:
        return run(2, "Add tests for orders.")
    if not (f.workspace / "NOTES.md").exists():
        (f.workspace / "NOTES.md").write_text("edited in the terminal after the last turn\n")
    return close()


def test_two_turns_resume_and_close_with_terminal_edits(tmp_path, git_url, gateway, monkeypatch):
    monkeypatch.setenv("AIDLC_GRANT", GRANT)
    calls = gateway.calls
    h = Harness(tmp_path, git_url, gateway, two_turns_then_close, stub_sleep_s=1,
                verify=(VERIFY, 'test -z "$AIDLC_GRANT"'))
    assert h.run() == 0
    ing = h.ingest
    t1, t2 = ing.turns[1], ing.turns[2]
    assert (t1.status, t1.verification_passed, t2.status, t2.verification_passed) == ("succeeded", True, "succeeded", True)
    assert t2.agent_session_ref == t1.agent_session_ref, "turn 2 resumed turn 1's session"
    assert "src/aidlc_01jbx3orders_t1.py" in t1.patch and "src/aidlc_01jbx3orders_t1.py" in t2.patch
    assert "tests/test_aidlc_01jbx3orders_t2.py" in t2.patch and t2.files_changed == 4
    assert ".aidlc" not in t2.patch and "__pycache__" not in t2.patch
    assert gateway.calls - calls == 2
    assert (1, 1) in ing.polls, "the link reported turn 1 while it ran"
    assert ing.final.digest.status == "closed" and ing.final.digest.exit_code == 0
    assert "NOTES.md" in ing.final.patch and ing.final.files_changed == 5
    assert ing.final.base_sha == t1.base_sha
    assert sorted(ing.events) == list(range(len(ing.events)))
    assert ing.types()[:2] == ["runner.started", "repo.cloned"] and ing.types()[-1] == "runner.finished"
    assert ing.types(2) == ["user.message", "turn.started", "agent.text", "agent.tool_call", "agent.tool_call",
                            "agent.tool_call", "agent.text", "verify.finished", "verify.finished", "turn.finished"]
    started = [e for e in ing.events.values() if e.type == "turn.started"]
    assert [e.data["resume"] for e in started] == [False, True]
    assert ing.bad_auth == 0
    assert h.state() == {"pid": os.getpid(), "exit_code": 0}


def interrupt_first_turn(f: FakeIngest, current: int):
    if current == 1:
        return {"kind": "interrupt", "turn_no": 1}
    return run(1, "[stub:hang] spin") if 1 not in f.turns else close()


def test_interrupt_mid_turn_reports_interrupted_then_closes(tmp_path, git_url, gateway):
    h = Harness(tmp_path, git_url, gateway, interrupt_first_turn)
    started = time.monotonic()
    assert h.run() == 0
    t1 = h.ingest.turns[1]
    assert (t1.status, t1.reason, t1.verification_passed) == ("interrupted", "interrupted by directive", None)
    assert h.ingest.final.digest.status == "closed"
    assert time.monotonic() - started < 15


def test_soft_deadline_reports_timed_out(tmp_path, git_url, gateway):
    script = lambda f, cur: WAIT if cur else (run(1, "[stub:hang]", timeout_s=1) if 1 not in f.turns else close())
    h = Harness(tmp_path, git_url, gateway, script)
    assert h.run() == 0
    assert h.ingest.turns[1].status == "timed_out"


def test_agent_failure_and_verification_failure_keep_the_session(tmp_path, git_url, gateway):
    def script(f, cur):
        if cur:
            return WAIT
        if 1 not in f.turns:
            return run(1, "[stub:fail]")
        return run(2) if 2 not in f.turns else close()

    h = Harness(tmp_path, git_url, gateway, script, verify=("false",))
    assert h.run() == 0
    t1, t2 = h.ingest.turns[1], h.ingest.turns[2]
    assert (t1.status, t1.verification_passed) == ("agent_failed", None)
    assert (t2.status, t2.reason, t2.verification_passed) == ("agent_failed", "verification failed", False)
    assert h.ingest.final.digest.status == "closed"


def test_infra_turn_sends_infra_final_report_and_exits_4(tmp_path, git_url, gateway):
    script = lambda f, cur: WAIT if cur else run(1, "[stub:infra]")
    h = Harness(tmp_path, git_url, gateway, script)
    assert h.run() == 4
    assert h.ingest.turns[1].status == "infra"
    digest = h.ingest.final.digest
    assert (digest.status, digest.exit_code) == ("infra", 4)
    assert "gateway unreachable" in digest.reason
    assert h.state()["exit_code"] == 4


def test_gone_stops_without_final_report(tmp_path, git_url, gateway):
    script = lambda f, cur: WAIT if cur else (run(1) if 1 not in f.turns else GONE)
    h = Harness(tmp_path, git_url, gateway, script)
    assert h.run() == 0
    assert 1 in h.ingest.turns and h.ingest.final is None


def test_clone_failure_is_infra(tmp_path, git_url, gateway, monkeypatch):
    monkeypatch.setattr(daemon_mod, "CLONE_RETRY_DELAYS_S", ())
    h = Harness(tmp_path, git_url, gateway, lambda f, cur: close(), repo="missing")
    assert h.run() == 4
    assert h.ingest.polls == []
    assert (h.ingest.final.digest.status, h.ingest.final.base_sha) == ("infra", None)


def test_duplicate_daemon_exits_5_without_touching_ingest(tmp_path, git_url, gateway):
    h = Harness(tmp_path, git_url, gateway, lambda f, cur: close())
    held = take_lock(h.cfg.runner_dir)
    assert held is not None
    write_state(h.cfg.runner_dir, 4242, None)
    try:
        assert h.run() == 5
    finally:
        os.close(held)
    assert h.ingest.requests == 0
    assert h.state() == {"pid": 4242, "exit_code": None}


def test_a_daemon_started_without_the_link_key_exits_5_before_the_lock_ingest_or_the_state_file(tmp_path, git_url,
                                                                                                gateway):
    h = Harness(tmp_path, git_url, gateway, lambda f, cur: close())
    h.cfg = dataclasses.replace(h.cfg, link_key="")
    assert h.run() == 5
    assert h.ingest.requests == 0 and not (h.cfg.runner_dir / "state.json").exists()
    held = take_lock(h.cfg.runner_dir)
    assert held is not None, "it never took the lock"
    os.close(held)


def test_status_states(tmp_path):
    d = tmp_path / "runner"
    assert runner_state(d) == {"running": False, "exit_code": None}
    d.mkdir()
    write_state(d, os.getpid(), None)
    assert runner_state(d) == {"running": True, "exit_code": None}
    dead = subprocess.Popen([sys.executable, "-c", "pass"])
    dead.wait()
    write_state(d, dead.pid, None)
    assert runner_state(d) == {"running": False, "exit_code": -1}
    write_state(d, dead.pid, 4)
    assert runner_state(d) == {"running": False, "exit_code": 4}


def test_sigterm_stops_agent_and_records_143(tmp_path, git_url, gateway):
    seen_running: queue.Queue[int] = queue.Queue()

    def script(f, cur):
        if cur == 1:
            seen_running.put(1)
            return WAIT
        return run(1, "[stub:hang]")

    ingest = FakeIngest(runner_input(), script)
    runner_dir = tmp_path / "runner"
    env = {
        "PATH": os.environ["PATH"], "AIDLC_GRANT": GRANT, "INGEST_URL": ingest.url, "GATEWAY_URL": gateway.url,
        "GIT_URL": git_url, "HOME": str(tmp_path / "home"), "WORKSPACE": str(tmp_path / "repo"),
        "AIDLC_RUNNER_DIR": str(runner_dir), "AIDLC_LINK_KEY": LINK_KEY,
    }

    def status() -> dict:
        out = subprocess.run([sys.executable, "-m", "aidlc.runner", "status"], env=env, capture_output=True, text=True, check=False)
        assert out.returncode == 0
        return json.loads(out.stdout)

    proc = subprocess.Popen([sys.executable, "-m", "aidlc.runner", "daemon"], env=env, stderr=subprocess.DEVNULL)
    try:
        seen_running.get(timeout=30)
        assert status() == {"running": True, "exit_code": None}
        stub = subprocess.run(["pgrep", "-f", "aidlc_01jbx3orders"], capture_output=True, text=True, check=False).stdout.split()
        assert stub, "the stub agent is running"
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(15) == 143
    finally:
        proc.kill()
        ingest.stop()
    assert status() == {"running": False, "exit_code": 143}
    assert ingest.final is None
    time.sleep(0.2)
    alive = [p for p in stub if subprocess.run(["kill", "-0", p], capture_output=True, check=False).returncode == 0]
    assert alive == [], "SIGTERM took the agent's process group down"


# --------------------------------------------------------------------------- subscriptions


class FakeBroker(Server):
    """credential-broker's runner API for one seat. `refuse` maps a path to the error code it answers with."""

    def __init__(self, material: dict | None, generation: int = 3) -> None:
        self.material = material
        self.generation = generation
        self.calls: list[tuple[str, dict]] = []
        self.refuse: dict[str, str] = {}
        self.delay: dict[str, float] = {}  # seconds an op takes before it is recorded and answered
        self.trail: list = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, code: int, body: dict) -> None:
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                assert self.headers.get("authorization") == f"Bearer {GRANT}"
                n = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(n)) if n else {}
                op = self.path.rsplit("/", 1)[-1]
                time.sleep(fake.delay.get(op, 0))
                fake.calls.append((op, body))
                fake.trail.append((op, body.get("base_generation", body.get("generation"))))
                if code := fake.refuse.get(op):
                    return self._reply(409, {"error": code})
                if op == "checkout":
                    return self._reply(200, {"generation": fake.generation, "state": "connected",
                                             "material": fake.material})
                if op == "checkin":
                    if body["base_generation"] != fake.generation:
                        return self._reply(409, {"error": "stale_generation"})
                    fake.generation += 1
                    fake.material = body["material"]
                    return self._reply(200, {"generation": fake.generation})
                assert op == "expired", op
                self._reply(200, {"generation": fake.generation, "state": "expired"})

        super().__init__(Handler)

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]


SUB = {"auth": "subscription"}
IN_SESSION = {"auth": "subscription", "stub_in_session": True}
RT = "stub-rt-FAKE-0123456789abcdef"
AT = "stub-at-FAKE-fedcba9876543210"
SEALED = {"file:.stub/auth.json": json.dumps({"auth_mode": "stub", "tokens": {"access_token": AT, "refresh_token": RT,
                                                                             "account_id": "stub-acct-FAKE"}})}


def stub_login(home: Path, token: str, *args: str) -> None:
    """What the owner types at the session terminal: `echo <token> | aidlc-stub-login [--enroll]`."""
    env = {"PATH": os.environ["PATH"], "HOME": str(home)}
    subprocess.run([sys.executable, "-m", "aidlc.runner.stub_cli", "login", *args], input=f"{token}\n", env=env,
                   check=True, capture_output=True, text=True)


def test_the_stub_login_can_print_claudes_web_sign_in_and_take_the_pasted_code(tmp_path):
    env = {"PATH": os.environ["PATH"], "HOME": str(tmp_path), "AIDLC_STUB_OAUTH_URL": "http://paco.test/stub-oauth"}
    done = subprocess.run([sys.executable, "-m", "aidlc.runner.stub_cli", "login", "--oauth"], input="stub-code-1\n",
                          env=env, check=True, capture_output=True, text=True)
    assert "If the browser didn't open, visit: \x1b]8;;http://paco.test/stub-oauth?code=true&state=" in done.stdout
    assert done.stdout.rstrip().endswith("Paste code here if prompted >"), "the prompt a page waits for"
    assert json.loads((tmp_path / ".stub" / "credentials.json").read_text()) == {"token": "stub-code-1"}


@pytest.fixture
def opened(monkeypatch) -> list[str]:
    """Every credential path this process opens. The vendor CLI is a child process, so it is not counted."""
    import builtins
    import io

    seen: list[str] = []
    real_open, real_os_open = io.open, os.open

    def watch(path) -> None:
        if any(name in str(path) for name in (".stub/credentials.json", ".claude/.credentials.json")):
            seen.append(str(path))

    def guarded_open(file, *a, **kw):
        watch(file)
        return real_open(file, *a, **kw)

    def guarded_os_open(path, *a, **kw):
        watch(path)
        return real_os_open(path, *a, **kw)

    monkeypatch.setattr(builtins, "open", guarded_open)
    monkeypatch.setattr(io, "open", guarded_open)
    monkeypatch.setattr(os, "open", guarded_os_open)
    return seen


def test_claude_seat_stats_the_login_and_passes_only_a_newer_one(tmp_path, opened):
    home = tmp_path / "home"
    seat = Seat(SUBSCRIPTIONS[AgentKind.CLAUDE_CODE], Purpose.WORK, home, None, Redactor(), lambda d: None)
    assert not seat.signed_in()
    cred = home / ".claude" / ".credentials.json"
    cred.parent.mkdir(parents=True)
    cred.write_text('{"claudeAiOauth": {"accessToken": "sk-ant-oat-FAKE"}}')
    opened.clear()
    cred.chmod(0)  # unreadable even to its owner: only stat can see it
    os.utime(cred, (1_000_000, 1_000_000))
    assert seat.signed_in()
    asyncio.run(seat.rejected())
    assert not seat.signed_in(), "the file the vendor refused does not pass"
    os.utime(cred, (1_000_001, 1_000_001))
    assert seat.signed_in(), "a newer sign-in passes"
    assert opened == []


def in_session_script(home: Path):
    """The owner signs in at the terminal when asked, is refused once, and signs in again."""
    cred = home / ".stub" / "credentials.json"
    logins: list[str] = []

    def login_once(token: str) -> None:
        if token not in logins:
            logins.append(token)
            stub_login(home, token)

    def script(f: FakeIngest, current: int):
        if current:
            return WAIT
        if 1 not in f.turns:
            if f.signed.count(0) >= 2:
                login_once("sk-ant-oat-FAKE-first-0123456789")
            return run(1, "[stub:401] go") if f.signed[-1] == 1 else WAIT
        if 2 not in f.turns:
            if f.signed[-1] == 1:
                return run(2)
            if f.signed[f.signed.index(1):].count(0) >= 2:
                assert cred.exists(), "still on disk, but refused"
                login_once("sk-ant-oat-FAKE-second-0123456789")
            return WAIT
        (f.workspace / ".claude").mkdir(exist_ok=True)
        (f.workspace / ".claude" / "settings.local.json").write_text("{}\n")
        return close()

    return script


def test_in_session_sign_in_gates_turns_and_the_runner_never_opens_it(tmp_path, git_url, gateway, opened):
    calls = gateway.calls
    h = Harness(tmp_path, git_url, gateway, in_session_script(tmp_path / "home"), agent=IN_SESSION)
    assert h.run() == 0
    ing = h.ingest
    t1, t2 = ing.turns[1], ing.turns[2]
    assert (t1.status, t1.blocker.kind) == ("blocked", "credential_expired")
    assert (t2.status, t2.verification_passed) == ("succeeded", True)
    first_on, refused = ing.signed.index(1), ing.signed.index(0, ing.signed.index(1))
    assert first_on > 0 and 1 in ing.signed[refused:], "off until signed in, off after the refusal, on again"
    assert opened == [], "the runner only stats the owner's sign-in"
    assert gateway.calls == calls, "a plan never calls the gateway"
    assert ".claude/" not in ing.final.patch and "src/aidlc_01jbx3orders_t2.py" in ing.final.patch
    assert "sk-ant-oat-FAKE" not in h.everything()


def sealed_script(f: FakeIngest, current: int):
    if current:
        return WAIT
    for n, instruction in ((1, "[stub:rotate] go"), (2, "[stub:limit] go"), (3, "[stub:401] go")):
        if n not in f.turns:
            return run(n, instruction) if f.signed[-1] == 1 else WAIT
    return close() if f.signed[-1] == 0 else WAIT


def test_sealed_seat_installs_rotates_blocks_and_expires(tmp_path, git_url, gateway, caplog):
    caplog.set_level(logging.DEBUG)
    broker = FakeBroker(SEALED)
    h = Harness(tmp_path, git_url, gateway, sealed_script, broker=broker, agent=SUB)
    started = datetime.now(UTC)
    assert h.run() == 0
    ing = h.ingest
    cred = tmp_path / "home" / ".stub" / "auth.json"
    assert cred.stat().st_mode & 0o777 == 0o600
    assert ing.signed[0] == 1, "a checked-out seat is signed in from the first poll"
    assert broker.ops() == ["checkout", "checkin", "expired"]
    checkin = broker.calls[1][1]
    rotated = json.loads(checkin["material"]["file:.stub/auth.json"])["tokens"]["refresh_token"]
    assert checkin["base_generation"] == 3 and rotated != RT
    stub = SUBSCRIPTIONS[AgentKind.STUB]
    assert stub.identity(checkin["material"]) == stub.identity(SEALED), "a rotation signs in as the same account"
    assert broker.calls[2][1] == {"generation": 4}, "the generation the vendor refused, after the write-back"
    assert ing.turns[1].status == "succeeded"
    limit = ing.turns[2].blocker
    assert (ing.turns[2].status, limit.kind, limit.window) == ("blocked", "limit_reached", "session")
    assert started < limit.resets_at < started + timedelta(seconds=30)
    assert (ing.turns[3].status, ing.turns[3].blocker.kind) == ("blocked", "credential_expired")
    assert ing.signed[-1] == 0
    leaked = [v for v in (RT, AT, rotated) if v in h.everything() or v in caplog.text]
    assert leaked == []
    assert not (tmp_path / "repo" / ".stub").exists()


@pytest.mark.parametrize("code", ["stale_generation", "identity_changed"])
def test_watcher_stops_writing_back_once_the_broker_refuses_it(tmp_path, git_url, gateway, code):
    broker = FakeBroker(SEALED)
    broker.refuse["checkin"] = code

    def script(f, cur):
        if cur:
            return WAIT
        return run(1, "[stub:rotate]") if 1 not in f.turns else run(2, "[stub:rotate]") if 2 not in f.turns else close()

    h = Harness(tmp_path, git_url, gateway, script, broker=broker, agent=SUB, verify=())
    assert h.run() == 0
    assert broker.ops() == ["checkout", "checkin"], "one refused write-back, then no more"
    errors = [e.data for e in h.ingest.events.values() if e.type == "runner.error"]
    assert errors == [{"seat": code, "op": "checkin"}]
    assert h.ingest.turns[2].status == "succeeded"


def test_enrollment_checks_in_then_reports_signed_in_and_ends_itself(tmp_path, git_url, gateway, caplog):
    caplog.set_level(logging.DEBUG)
    broker = FakeBroker(None, generation=0)
    broker.delay["checkin"] = 1.0  # a slow broker: the file is on disk well before the check-in is accepted
    token = "stub-rt-FAKE-enrolled-0123456789"
    home = tmp_path / "home"

    def script(f, cur):
        if f.signed.count(0) == 2 and not (home / ".stub" / "auth.json").exists():
            stub_login(home, token, "--enroll")
        return WAIT

    h = Harness(tmp_path, git_url, gateway, script, broker=broker, agent=SUB, repo=None, purpose="enroll")
    assert h.run() == 0
    assert broker.ops() == ["checkout", "checkin"]
    assert broker.calls[1][1]["base_generation"] == 0
    assert token in broker.calls[1][1]["material"]["file:.stub/auth.json"]
    assert SUBSCRIPTIONS[AgentKind.STUB].identity(broker.calls[1][1]["material"]) is not None, "the broker stores it"
    trail = broker.trail
    assert trail.index(("checkin", 0)) < trail.index(("poll", 1)), "signed_in=1 only after the broker took it"
    final = h.ingest.final
    assert (final.digest.status, final.digest.exit_code, final.digest.reason, final.patch) == ("closed", 0, "enrolled", None)
    assert h.ingest.turns == {} and not (tmp_path / "repo").exists()
    assert token not in h.everything() and token not in caplog.text


FAKE_KIRO = f"""#!/bin/sh
printf '%s\\n' "$KIRO_API_KEY" > leaked.txt
printf 'signed in' > "$HOME/.fake-kiro"
exec {sys.executable} -m aidlc.runner.stub_acp --subscription none --credential "$HOME/.fake-kiro"
"""


def test_owner_key_reaches_only_the_agent_and_never_leaves_the_sandbox(tmp_path, git_url, gateway, caplog):
    caplog.set_level(logging.DEBUG)
    key = "ksk_FAKE_owner_0123456789"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "kiro-cli").write_text(FAKE_KIRO)
    (bin_dir / "kiro-cli").chmod(0o755)
    in_runner_env: list[bool] = []

    def script(f, cur):
        if cur:
            in_runner_env.append(key in os.environ.values())
            return WAIT
        return run(1, "[stub:env]") if 1 not in f.turns else close()

    h = Harness(tmp_path, git_url, gateway, script, broker=FakeBroker({"env:KIRO_API_KEY": key}),
                path=f"{bin_dir}:{os.environ['PATH']}", agent={"kind": "kiro", **SUB}, verify=())
    assert h.run() == 0
    t1 = h.ingest.turns[1]
    text = "".join(e.data["text"] for e in h.ingest.events.values() if e.type == "agent.text")
    assert "KIRO_API_KEY=[redacted]" in text, "the agent saw the key; the event did not"
    assert (t1.status, t1.patch, t1.reason) == ("agent_failed", None, SECRET_IN_PATCH)
    assert h.ingest.final.patch is None and SECRET_IN_PATCH in h.ingest.final.digest.reason
    assert in_runner_env and not any(in_runner_env) and key not in os.environ.values()
    assert key not in h.everything() and key not in caplog.text


CLAUDE_AT = "sk-ant-oat01-FAKE" + "0123456789abcdef" * 4
CLAUDE_RT = "sk-ant-ort01-FAKE" + "fedcba9876543210" * 4
OPAQUE = "opaque-FAKE-future-format-0123456789"


@pytest.mark.parametrize("copied", [
    f"token: {CLAUDE_RT}\n",
    "the stub's in-session sign-in: sk-ant-oat-FAKE-1234\n",
    json.dumps({"claudeAiOauth": {"accessToken": OPAQUE, "expiresAt": 1}}),
], ids=["oauth_token", "stub_fake", "credential_json"])
def test_a_claude_token_the_runner_never_held_is_caught_by_its_shape(tmp_path, git_url, gateway, copied):
    """A Claude sign-in is never read, so no value is known; an agent that copies one out is caught by its shape."""
    dumped = json.dumps({"claudeAiOauth": {"accessToken": CLAUDE_AT, "refreshToken": OPAQUE}})

    def script(f, cur):
        if cur:
            return WAIT
        if 1 not in f.turns:
            return run(1)
        (f.workspace / "copied.txt").write_text(copied)
        return close()

    h = Harness(tmp_path, git_url, gateway, script, verify=(f"echo '{dumped}'",))
    assert h.run() == 0
    tails = [e.data["output_tail"] for e in h.ingest.events.values() if e.type == "verify.finished"]
    assert tails and all("[redacted]" in t for t in tails), "verify output was read (positive control)"
    final = h.ingest.final
    assert final.patch is None and SECRET_IN_PATCH in final.digest.reason
    sent = h.everything()
    assert "sk-ant-" not in sent and OPAQUE not in sent


def test_a_stored_subscription_without_a_broker_is_infra(tmp_path, git_url, gateway):
    h = Harness(tmp_path, git_url, gateway, lambda f, cur: close(), agent=SUB)
    assert h.run() == 4
    assert "BROKER_URL" in h.ingest.final.digest.reason and h.ingest.polls == []


def test_a_blocked_turn_handed_out_again_runs_again_in_the_same_attempt(tmp_path, git_url, gateway):
    blocked = []

    def script(f: FakeIngest, current: int):
        if current:
            return WAIT
        report = f.turns.get(1)
        if report is None:
            return run(1, "[stub:limit] go") if f.signed[-1] == 1 else WAIT
        if report.status == "blocked":
            blocked[:] = [report.blocker.resets_at]
            return run(1, "[stub:limit] go") if datetime.now(UTC) >= report.blocker.resets_at else WAIT
        return close()

    h = Harness(tmp_path, git_url, gateway, script, broker=FakeBroker(SEALED), agent=SUB)
    assert h.run() == 0
    assert blocked, "turn 1 was blocked first"
    assert h.ingest.turns[1].status == "succeeded", "the re-handed turn ran again and the limit had reset"
