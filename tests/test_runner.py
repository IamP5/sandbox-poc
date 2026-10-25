import asyncio
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from aidlc.contracts import AgentKind, FinalReport, RunnerEvent, RunnerInput, TurnReport
from aidlc.grant import AttemptGrant, new_keypair, sign
from aidlc.runner import daemon as daemon_mod
from aidlc.runner.daemon import Config, daemon
from aidlc.runner.state import runner_state, take_lock, write_state

PRIV, _PUB = new_keypair()
TASK_ID = "01JBX3ORDERS"
GRANT = sign(AttemptGrant(task_id=TASK_ID, attempt_no=1, sandbox_id="sb-1", tenant="acme", agent=AgentKind.STUB,
                          max_budget_usd=5, exp=int(time.time()) + 3600), PRIV)
BASE = f"/internal/v1/attempts/{TASK_ID}/1"
WAIT = {"kind": "wait"}
GONE = object()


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


class FakeIngest(Server):
    """Ingest as the control plane drives it: `script(self, current)` picks each poll's directive."""

    def __init__(self, inp: dict, script: Callable) -> None:
        self.inp = inp
        self.script = script
        self.requests = 0
        self.polls: list[tuple[int, int]] = []
        self.events: dict[int, RunnerEvent] = {}
        self.turns: dict[int, TurnReport] = {}
        self.final: FinalReport | None = None
        self.bad_auth = 0
        self.workspace: Path | None = None
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, code: int, body: object = None) -> None:
                data = json.dumps(body).encode() if body is not None else b""
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _route(self) -> str:
                fake.requests += 1
                if self.headers.get("authorization") != f"Bearer {GRANT}":
                    fake.bad_auth += 1
                path = urlparse(self.path).path
                assert path.startswith(BASE), path
                return path.removeprefix(BASE)

            def _body(self) -> dict:
                return json.loads(self.rfile.read(int(self.headers["content-length"])))

            def do_GET(self):
                path = self._route()
                if path == "/input":
                    return self._reply(200, fake.inp)
                assert path == "/inbox", path
                q = parse_qs(urlparse(self.path).query)
                current, ready = int(q["current"][0]), int(q["ready"][0])
                fake.polls.append((current, ready))
                directive = fake.script(fake, current)
                if directive is GONE:
                    return self._reply(410)
                if directive == WAIT:
                    time.sleep(0.05)
                self._reply(200, directive)

            def do_POST(self):
                assert self._route() == "/events"
                for e in self._body()["events"]:
                    fake.events[e["seq"]] = RunnerEvent.model_validate(e)
                self._reply(200, {})

            def do_PUT(self):
                path, body = self._route(), self._body()
                if path == "/report":
                    assert fake.final is None, "FinalReport is sent once"
                    fake.final = FinalReport.model_validate(body)
                else:
                    report = TurnReport.model_validate(body)
                    assert path == f"/turns/{report.turn_no}/report"
                    fake.turns[report.turn_no] = report
                self._reply(200, {})

        super().__init__(Handler)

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


def runner_input(repo: str = "demo", verify: tuple[str, ...] = (VERIFY,), stub_sleep_s: int = 0) -> dict:
    return RunnerInput(
        task_id=TASK_ID, attempt_no=1, repo={"name": repo}, start_sha=None,
        context=[{"path": "construction/orders/spec.md", "content": "# spec\n"}],
        verify_commands=verify, agent={"kind": "stub", "stub_sleep_s": stub_sleep_s},
    ).model_dump(mode="json")


class Harness:
    def __init__(self, tmp_path: Path, git_url: str, gateway: FakeGateway, script: Callable, **inp) -> None:
        self.ingest = FakeIngest(runner_input(**inp), script)
        self.cfg = Config(
            grant=GRANT, ingest_url=self.ingest.url, gateway_url=gateway.url, git_url=git_url, egress_proxy_url=None,
            home=tmp_path / "home", workspace=tmp_path / "repo", runner_dir=tmp_path / "runner",
            path=os.environ["PATH"], lang="C.UTF-8", gateway_wait_s=5, ingest_retry_s=3,
        )
        self.ingest.workspace = self.cfg.workspace

    def run(self, timeout: float = 60) -> int:
        try:
            return asyncio.run(asyncio.wait_for(daemon(self.cfg), timeout))
        finally:
            self.ingest.stop()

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
    assert (1, 1) in ing.polls, "polling continued while turn 1 ran"
    assert ing.final.digest.status == "closed" and ing.final.digest.exit_code == 0
    assert "NOTES.md" in ing.final.patch and ing.final.files_changed == 5
    assert ing.final.base_sha == t1.base_sha
    assert sorted(ing.events) == list(range(len(ing.events)))
    assert ing.types()[:2] == ["runner.started", "repo.cloned"] and ing.types()[-1] == "runner.finished"
    assert ing.types(2) == ["turn.started", "agent.message", "agent.tool_use", "agent.tool_use", "agent.usage",
                            "verify.finished", "verify.finished", "turn.finished"]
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
        "AIDLC_RUNNER_DIR": str(runner_dir),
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
