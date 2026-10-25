import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import uvicorn

from aidlc.contracts import OutcomeDigest, RunnerInput, RunnerReport
from aidlc.gateway.app import CANNED_TEXT, create_app
from aidlc.grant import AttemptGrant, new_keypair, sign
from aidlc.runner.agents import AgentOutcome, events_for, outcome_from_result, stub_slug

PRIV, PUB = new_keypair()
TASK_ID = "01JBX3ORDERS"
GRANT = sign(AttemptGrant(task_id=TASK_ID, attempt_no=1, tenant="acme", max_budget_usd=5, exp=int(time.time()) + 3600), PRIV)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def sh(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True).stdout


# --------------------------------------------------------------------------- fakes


class FakeIngest:
    """Records events and the report. `report_status` and `fail_event_posts` inject ingest trouble."""

    def __init__(self) -> None:
        self.events: dict[int, dict] = {}
        self.report: dict | None = None
        self.report_status = 200
        self.fail_event_posts = 0
        self.bad_auth = 0
        ingest = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, code: int) -> None:
                self.send_response(code)
                self.send_header("content-length", "0")
                self.end_headers()

            def _body(self) -> dict:
                if self.headers.get("authorization") != f"Bearer {GRANT}":
                    ingest.bad_auth += 1
                return json.loads(self.rfile.read(int(self.headers["content-length"])))

            def do_POST(self):
                body = self._body()
                assert self.path == f"/internal/v1/attempts/{TASK_ID}/1/events"
                if ingest.fail_event_posts > 0:
                    ingest.fail_event_posts -= 1
                    return self._reply(503)
                for e in body["events"]:
                    ingest.events[e["seq"]] = e
                self._reply(200)

            def do_PUT(self):
                body = self._body()
                assert self.path == f"/internal/v1/attempts/{TASK_ID}/1/report"
                if ingest.report_status == 200:
                    ingest.report = body
                self._reply(ingest.report_status)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def types(self) -> list[str]:
        return [self.events[s]["type"] for s in sorted(self.events)]


@pytest.fixture(scope="module")
def gateway_url():
    """The real gateway app in stub mode (no provider key), verifying grants with the test key."""
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(create_app(PUB, api_key=None), host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}"
    server.should_exit = True
    thread.join(5)


@pytest.fixture
def git_root(tmp_path: Path) -> Path:
    """A bare repo `demo.git` with a `main` branch, served over file://."""
    src = tmp_path / "src-repo"
    src.mkdir()
    sh("git", "init", "-q", "-b", "main", cwd=src)
    (src / "README.md").write_text("demo\n")
    (src / ".claude").mkdir()
    (src / ".claude" / "settings.json").write_text('{"hooks": {}}\n')
    sh("git", "add", "-A", cwd=src)
    sh("git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "init", cwd=src)
    root = tmp_path / "git"
    root.mkdir()
    sh("git", "clone", "-q", "--bare", str(src), str(root / "demo.git"))
    return root


@pytest.fixture
def ingest():
    fake = FakeIngest()
    yield fake
    fake.server.shutdown()


class Attempt:
    def __init__(self, tmp_path: Path, git_root: Path, ingest: FakeIngest, gateway_url: str, **task) -> None:
        self.tmp = tmp_path
        self.ingest = ingest
        inp = tmp_path / "input"
        inp.mkdir()
        body = {
            "task_id": TASK_ID,
            "attempt_no": 1,
            "repo": {"name": "demo", "base_ref": "main"},
            "instruction": "Implement Unit 'orders'.",
            "context": [{"path": "construction/orders/functional-spec.md", "content": "# spec\n"}],
            "verify_commands": [f"{sys.executable} -m pytest -q tests"],
            "agent": {"kind": "stub", "stub_sleep_s": 0},
            "soft_deadline_s": 60,
        }
        agent = task.pop("agent", {})
        body.update(task)
        body["agent"].update(agent)
        (inp / "task.json").write_text(json.dumps(body))
        (inp / "grant").write_text(GRANT + "\n")
        self.workspace = tmp_path / "ws" / "repo"
        self.termination_log = tmp_path / "termination-log"
        self.git_root = git_root
        self.env = {
            **os.environ,
            "AIDLC_INPUT_DIR": str(inp),
            "WORKSPACE": str(self.workspace),
            "HOME": str(tmp_path / "ws" / "home"),
            "GATEWAY_URL": gateway_url,
            "INGEST_URL": ingest.url,
            "GIT_URL": f"file://{git_root}",
            "TERMINATION_LOG": str(self.termination_log),
            "AIDLC_GATEWAY_WAIT_S": "1",
        }
        self.proc: subprocess.Popen | None = None

    def start(self, **env: str) -> "Attempt":
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "aidlc.runner"], env={**self.env, **env},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        return self

    def wait(self, timeout: float = 60) -> int:
        assert self.proc is not None
        code = self.proc.wait(timeout)
        self.output = self.proc.stdout.read() if self.proc.stdout else ""
        return code

    def run(self, **env: str) -> int:
        return self.start(**env).wait()

    @property
    def digest(self) -> OutcomeDigest:
        return OutcomeDigest.model_validate_json(self.termination_log.read_text())

    @property
    def report(self) -> RunnerReport:
        assert self.ingest.report is not None, self.output
        return RunnerReport.model_validate(self.ingest.report)


@pytest.fixture
def attempt(tmp_path, git_root, ingest, gateway_url):
    return lambda **task: Attempt(tmp_path, git_root, ingest, gateway_url, **task)


def assert_gapless(ingest: FakeIngest) -> None:
    assert sorted(ingest.events) == list(range(len(ingest.events)))
    types = ingest.types()
    assert types[0] == "runner.started" and types[-1] == "runner.finished"


# --------------------------------------------------------------------------- end to end


def test_stub_ok_reports_patch_that_applies_on_base(attempt, ingest, git_root, tmp_path):
    a = attempt()
    assert a.run() == 0, a.output

    report = a.report
    assert report.digest == a.digest
    assert report.digest.status == "succeeded"
    assert report.verification_passed is True
    base_sha = sh("git", "rev-parse", "main", cwd=git_root / "demo.git").strip()
    assert report.base_sha == base_sha
    assert report.files_changed == 2
    slug = stub_slug(RunnerInput.model_validate_json((tmp_path / "input" / "task.json").read_text()))
    assert f"src/{slug}.py" in report.patch and f"tests/test_{slug}.py" in report.patch
    assert ".aidlc" not in report.patch and "__pycache__" not in report.patch
    assert report.digest.patch_sha256 == hashlib.sha256(report.patch.encode()).hexdigest()

    check = tmp_path / "check"
    sh("git", "clone", "-q", "--branch", "main", str(git_root / "demo.git"), str(check))
    (tmp_path / "p.diff").write_text(report.patch)
    sh("git", "apply", "--index", str(tmp_path / "p.diff"), cwd=check)
    assert (check / "src" / f"{slug}.py").exists()

    assert (a.workspace / ".aidlc" / "context" / "construction/orders/functional-spec.md").read_text() == "# spec\n"
    assert "Implement Unit 'orders'." in (a.workspace / ".aidlc" / "TASK.md").read_text()

    assert_gapless(ingest)
    assert ingest.bad_auth == 0
    by_type = {e["type"]: e for e in ingest.events.values()}
    assert by_type["repo.cloned"]["data"]["base_sha"] == base_sha
    assert by_type["agent.message"]["data"]["text"] == CANNED_TEXT
    assert by_type["verify.finished"]["data"]["exit_code"] == 0


def test_same_input_gives_same_patch(attempt, ingest, tmp_path, git_root, gateway_url):
    a = attempt()
    assert a.run() == 0
    first = a.report.patch
    other = tmp_path / "second"
    other.mkdir()
    b = Attempt(other, git_root, ingest, gateway_url)
    assert b.run() == 0
    assert b.report.patch == first


def test_stub_fail_is_agent_failed(attempt):
    a = attempt(agent={"stub_mode": "fail"})
    assert a.run() == 2, a.output
    assert a.digest.status == "agent_failed"
    assert a.report.verification_passed is None


def test_stub_infra_exits_infra(attempt):
    a = attempt(agent={"stub_mode": "infra"})
    assert a.run() == 4, a.output
    assert a.digest.status == "infra"


def test_failed_verification_is_agent_failed_with_patch(attempt):
    a = attempt(verify_commands=["true", "exit 3"])
    assert a.run() == 2, a.output
    report = a.report
    assert report.digest.status == "agent_failed" and report.digest.reason == "verification failed"
    assert report.verification_passed is False
    assert report.patch and report.digest.patch_sha256


def test_clone_failure_is_infra(attempt):
    a = attempt(repo={"name": "demo", "base_ref": "no-such-branch"})
    assert a.run() == 4, a.output
    assert a.digest.status == "infra" and "clone failed" in a.digest.reason
    assert a.report.base_sha is None


def test_gateway_unreachable_is_infra(attempt):
    a = attempt()
    assert a.run(GATEWAY_URL=f"http://127.0.0.1:{free_port()}") == 4, a.output
    assert "gateway unreachable" in a.digest.reason


def test_soft_deadline_interrupts_hang(attempt, ingest):
    a = attempt(agent={"stub_mode": "hang"}, soft_deadline_s=3)
    started = time.monotonic()
    assert a.run() == 143, a.output
    assert time.monotonic() - started < 30
    assert a.digest.status == "interrupted" and a.digest.reason == "soft deadline reached"
    assert a.report.digest.status == "interrupted"
    assert_gapless(ingest)


def test_sigterm_stops_agent_and_reports_interrupted(attempt, ingest):
    a = attempt(agent={"stub_mode": "hang"}).start()
    deadline = time.monotonic() + 30
    while "repo.cloned" not in ingest.types():
        assert time.monotonic() < deadline, "runner never reported repo.cloned"
        time.sleep(0.1)
    a.proc.send_signal(signal.SIGTERM)
    assert a.wait() == 143
    assert a.digest.status == "interrupted" and a.digest.reason == "SIGTERM"
    assert a.report.digest.status == "interrupted"


def test_report_rejected_turns_success_into_infra(attempt, ingest):
    ingest.report_status = 403
    a = attempt()
    assert a.run() == 4, a.output
    assert a.digest.status == "infra" and "report" in a.digest.reason


def test_slow_ingest_keeps_events_gapless(attempt, ingest):
    ingest.fail_event_posts = 3
    a = attempt()
    assert a.run() == 0, a.output
    assert_gapless(ingest)


# --------------------------------------------------------------------------- Claude adapter mapping


def result_message(**kw):
    from claude_agent_sdk import ResultMessage

    base = dict(subtype="success", duration_ms=1, duration_api_ms=1, is_error=False, num_turns=4,
                session_id="s", total_cost_usd=0.42, result="did the thing")
    return ResultMessage(**{**base, **kw})


def test_assistant_message_maps_to_message_and_tool_use_events():
    from claude_agent_sdk import AssistantMessage, TextBlock, ThinkingBlock, ToolUseBlock

    msg = AssistantMessage(
        content=[
            ThinkingBlock(thinking="hmm", signature="x"),
            TextBlock(text="Running tests"),
            ToolUseBlock(id="tu1", name="Bash", input={"command": "pytest -q"}),
            ToolUseBlock(id="tu2", name="Edit", input={"file_path": "src/a.py", "old_string": "a", "new_string": "b"}),
        ],
        model="claude-sonnet-5-5",
    )
    assert events_for(msg) == [
        ("agent.message", {"text": "Running tests", "model": "claude-sonnet-5-5"}),
        ("agent.tool_use", {"tool": "Bash", "id": "tu1", "input_summary": "pytest -q"}),
        ("agent.tool_use", {"tool": "Edit", "id": "tu2", "input_summary": "src/a.py"}),
    ]


def test_result_message_maps_to_usage_event():
    [(type_, data)] = events_for(result_message(usage={"input_tokens": 5}))
    assert type_ == "agent.usage"
    assert data == {"num_turns": 4, "cost_usd": 0.42, "usage": {"input_tokens": 5}, "subtype": "success"}


def test_other_messages_map_to_nothing():
    from claude_agent_sdk import SystemMessage, UserMessage

    assert events_for(SystemMessage(subtype="init", data={})) == []
    assert events_for(UserMessage(content="hi")) == []


@pytest.mark.parametrize(
    "kw, status",
    [
        ({}, "succeeded"),
        ({"subtype": "error_max_turns", "is_error": True}, "capped"),
        ({"subtype": "error_max_budget_usd", "is_error": True}, "capped"),
        ({"subtype": "error_during_execution", "is_error": True, "errors": ["tool crashed"]}, "agent_failed"),
        ({"subtype": "success", "is_error": True}, "agent_failed"),
        ({"subtype": "error_during_execution", "is_error": True, "api_error_status": 502}, "infra"),
        ({"subtype": "error_during_execution", "is_error": True, "api_error_status": 401}, "infra"),
    ],
)
def test_result_message_maps_to_outcome(kw, status):
    outcome = outcome_from_result(result_message(**kw))
    assert outcome.status == status
    assert outcome.num_turns == 4 and outcome.cost_usd == 0.42


async def test_claude_adapter_options_isolate_the_run(monkeypatch, tmp_path):
    import claude_agent_sdk
    from claude_agent_sdk import AssistantMessage, TextBlock

    from aidlc.runner.agents import AgentContext, ClaudeAdapter

    captured = {}

    async def fake_query(*, prompt, options):
        captured["options"] = options
        yield AssistantMessage(content=[TextBlock(text="hi")], model="m")
        yield result_message()

    monkeypatch.setattr(claude_agent_sdk, "query", fake_query)
    inp = RunnerInput.model_validate({
        "task_id": TASK_ID, "attempt_no": 1, "repo": {"name": "demo"}, "instruction": "x", "soft_deadline_s": 60,
        "agent": {"kind": "claude_code", "model": "claude-opus-5-5", "max_turns": 7, "max_budget_usd": 1.5},
    })
    emitted = []
    ctx = AgentContext(inp=inp, workspace=tmp_path, home=tmp_path / "home", grant=GRANT,
                       gateway_url="http://gw:8080", gateway_wait_s=1, emit=lambda t, d: emitted.append(t))

    outcome = await ClaudeAdapter().run(ctx)

    assert outcome == AgentOutcome("succeeded", summary="did the thing", num_turns=4, cost_usd=0.42)
    assert emitted == ["agent.message", "agent.usage"]
    o = captured["options"]
    assert o.setting_sources == [] and o.strict_mcp_config is True
    assert o.permission_mode == "dontAsk"
    assert o.model == "claude-opus-5-5" and o.max_turns == 7 and o.max_budget_usd == 1.5
    assert o.cwd == str(tmp_path)
    assert o.env["ANTHROPIC_BASE_URL"] == "http://gw:8080" and o.env["ANTHROPIC_API_KEY"] == GRANT
    assert any(t.startswith("Bash(git push") for t in o.disallowed_tools)
    assert "Bash" in o.allowed_tools
