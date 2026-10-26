import asyncio
import contextlib
import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import TypeAdapter
from websockets.asyncio.server import ServerConnection, serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from test_runner import IN_SESSION, stub_login
from websockets.http11 import Response

from aidlc.contracts import (
    DELTA_MAX_CHARS,
    EVENTS_PER_BATCH_MAX,
    GRANT_ENV,
    LINK_GONE,
    LINK_KEY_ENV,
    LINK_KEY_HEADER,
    LIVE_CAPS,
    AgentKind,
    AllowRule,
    Answer,
    ApplySettings,
    Close,
    Delta,
    Directives,
    DirectiveSet,
    Events,
    FinalReport,
    Hello,
    Interrupt,
    LinkState,
    LiveSettings,
    RequestOption,
    RunnerEvent,
    RunnerFrame,
    RunnerInput,
    RunTurn,
    Steer,
    TurnReport,
    paused,
)
from aidlc.dispatch.domain import PermissionRequestRow, TurnRunRow, turn_deadline
from aidlc.grant import AttemptGrant, new_keypair, sign
from aidlc.runner import daemon as daemon_mod
from acp.schema import SessionNotification

from aidlc.runner.acp import AcpDriver, AgentEvent, TextChunk, ToolUpdate
from aidlc.runner.acp import Applied
from aidlc.runner.daemon import Config, LiveSession, daemon
from aidlc.runner.dialects import DIALECTS, SessionContext
from aidlc.runner import link as link_mod
from aidlc.runner.events import Gone, IngestFailed
from aidlc.runner.link import Link, link_url, split_delta
from aidlc.runner.permissions import AgentRequest, PermissionBroker, Reply, verdict
from aidlc.runner.seat import CLAUDE_TOKEN, Redactor
from aidlc.runner.streams import StreamRedactor, TextDelta

PRIV, _PUB = new_keypair()
TASK_ID = "01JBX3LIVE"
GRANT = sign(AttemptGrant(task_id=TASK_ID, attempt_no=1, sandbox_id="sb-1", tenant="acme", agent=AgentKind.STUB,
                          exp=int(time.time()) + 3600), PRIV)
BASE = f"/internal/v1/attempts/{TASK_ID}/1"
VERIFY = f"{sys.executable} -m pytest -q -p no:cacheprovider tests"
STUB_SECRET = "sk-ant-oat01-STUBSECRETSTUBSECRET2"
LINK_KEY = "link-key-0123456789abcdef"
GONE = object()
FAKE_INGEST_TICK_S = 0.2
RUNNER_FRAME = TypeAdapter(RunnerFrame)
OPTIONS = (RequestOption(option_id="allow", kind="allow_once", label="Allow"),
           RequestOption(option_id="always", kind="allow_always", label="Always"),
           RequestOption(option_id="reject", kind="reject_once", label="Reject"))


def sh(*args: str, cwd: Path | None = None) -> str:
    return subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True).stdout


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


class Host:

    def __init__(self, answer: Callable[[AgentRequest], Reply] = lambda r: Reply("selected", "allow")) -> None:
        self.updates: list = []
        self.requests: list[AgentRequest] = []
        self.answer = answer

    async def on_request(self, req: AgentRequest) -> Reply:
        self.requests.append(req)
        return self.answer(req)

    def text(self) -> str:
        return "".join(u.text for u in self.updates if isinstance(u, TextChunk))


async def start_driver(tmp_path: Path, host: Host, mode: str = "ask") -> AcpDriver:
    inp = RunnerInput(task_id=TASK_ID, attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": "stub"})
    (tmp_path / "ws").mkdir(exist_ok=True)
    ctx = SessionContext(inp=inp, workspace=tmp_path / "ws", home=tmp_path / "home", path=os.environ["PATH"])
    driver = AcpDriver(DIALECTS[AgentKind.STUB], ctx, host.updates.append, host.on_request, learn=lambda m: None)
    applied = await driver.start(LiveSettings(mode=mode))
    assert applied.applied, applied.reason
    return driver


def written(tmp_path: Path) -> list[str]:
    return sorted(str(p.relative_to(tmp_path / "ws")) for p in (tmp_path / "ws").rglob("*.py"))


async def test_driver_streams_a_long_reply_in_order(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host)
    try:
        result = await driver.prompt("Explain it. [stub:stream]", 1)
    finally:
        await driver.close()
    assert result.stop == "end_turn"
    chunks = [u for u in host.updates if isinstance(u, TextChunk)]
    assert len(chunks) > 100
    assert "".join(f"Line {i} of a long streamed reply.\n" for i in range(200)) in host.text()
    statuses = [u.call.status for u in host.updates if isinstance(u, ToolUpdate)]
    assert statuses == ["pending", "in_progress", "completed"]
    assert written(tmp_path) == ["src/aidlc_01jbx3live_t1.py", "tests/test_aidlc_01jbx3live_t1.py"]


@pytest.mark.parametrize("option, files", [("allow", 2), ("reject", 0)])
async def test_driver_permission_answer_decides_the_write(tmp_path, option, files):
    host = Host(lambda r: Reply("selected", option))
    driver = await start_driver(tmp_path, host)
    try:
        assert (await driver.prompt("Add refunds [stub:ask]", 1)).stop == "end_turn"
    finally:
        await driver.close()
    [req] = host.requests
    assert (req.kind, req.tool_kind, req.rule_prefix) == ("permission", "edit", None), "one request, two files: no key"
    assert {o.kind for o in req.options} == {"allow_once", "allow_always", "reject_once"}
    assert len(written(tmp_path)) == files


async def test_driver_two_requests_each_gate_their_own_file(tmp_path):
    host = Host(lambda r: Reply("selected", "allow" if r.title.startswith("Write src/") else "reject"))
    driver = await start_driver(tmp_path, host)
    try:
        await driver.prompt("Add refunds [stub:ask2]", 1)
    finally:
        await driver.close()
    assert [r.rule_prefix for r in host.requests] == ["src/aidlc_01jbx3live_t1.py", "tests/test_aidlc_01jbx3live_t1.py"]
    assert written(tmp_path) == ["src/aidlc_01jbx3live_t1.py"]


async def test_driver_steers_a_deny_reason_into_an_agent_that_takes_no_reason_with_the_answer(tmp_path):
    host = Host(lambda r: Reply("selected", "reject", reason="use the ledger module"))
    inp = RunnerInput(task_id=TASK_ID, attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": "stub"})
    (tmp_path / "ws").mkdir()
    ctx = SessionContext(inp=inp, workspace=tmp_path / "ws", home=tmp_path / "home", path=os.environ["PATH"])
    steering = replace(DIALECTS[AgentKind.STUB], kind=AgentKind.CLAUDE_CODE)
    assert steering.caps.deny_reason == "steer"
    driver = AcpDriver(steering, ctx, host.updates.append, host.on_request, learn=lambda m: None)
    await driver.start(LiveSettings(mode="ask"))
    try:
        await driver.prompt("Add refunds [stub:ask]", 1)
    finally:
        await driver.close()
    text = host.text()
    assert "not written: denied" in text and "was denied: use the ledger module" in text


async def test_driver_question_answer_reaches_the_agent(tmp_path):
    host = Host(lambda r: Reply("accepted", values={"name": "refunds"}))
    driver = await start_driver(tmp_path, host)
    try:
        await driver.prompt("Name it [stub:question]", 1)
    finally:
        await driver.close()
    [req] = host.requests
    assert req.kind == "question" and req.question_schema["properties"]["name"]["type"] == "string"
    assert "answer: refunds" in host.text()


async def test_driver_cancel_ends_a_slow_turn_and_the_session_goes_on(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host)
    try:
        prompt = asyncio.ensure_future(driver.prompt("Think hard [stub:slow]", 1))
        while "tick 3" not in host.text():
            await asyncio.sleep(0.05)
        started = time.monotonic()
        await driver.cancel()
        assert (await prompt).stop == "cancelled"
        assert time.monotonic() - started < 2
        session = driver.session_id
        assert (await driver.prompt("Next", 2)).stop == "end_turn"
        assert driver.session_id == session
    finally:
        await driver.close()


async def test_driver_restart_loads_the_session_back(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host, mode="edits")
    try:
        await driver.prompt("First", 1)
        session = driver.session_id
        prompt = asyncio.ensure_future(driver.prompt("Stuck [stub:stuck]", 2))
        await asyncio.sleep(0.5)
        await driver.cancel()
        await asyncio.sleep(0.5)
        assert not prompt.done(), "the stub ignores session/cancel"
        replayed = len(host.updates)
        assert await driver.restart() is True
        assert prompt.done()
        news = [u for u in host.updates[replayed:] if not (isinstance(u, AgentEvent) and u.type == "agent.mode")]
        assert news == [], "session/load's replay is not news; the mode the runner sets again is echoed"
        assert driver.session_id == session
        assert (await driver.prompt("After", 3)).stop == "end_turn"
    finally:
        await driver.close()


async def test_driver_steer_joins_the_running_turn(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host)
    try:
        assert await driver.steer("too early") is False, "no turn runs"
        prompt = asyncio.ensure_future(driver.prompt("Wait for me [stub:steer]", 1))
        await driver.prompting.wait()
        assert await driver.steer("call it refunds") is True
        assert (await prompt).stop == "end_turn"
    finally:
        await driver.close()
    assert "steered: call it refunds" in host.text()
    assert "# steered: call it refunds" in (tmp_path / "ws/src/aidlc_01jbx3live_t1.py").read_text()


async def test_driver_answers_fs_calls_method_not_found(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host)
    try:
        await driver.prompt("Read it [stub:fsread]", 1)
    finally:
        await driver.close()
    assert "fs/read_text_file answered -32601" in host.text()


async def test_driver_plan_mode_describes_and_writes_nothing(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host, mode="plan")
    try:
        assert (await driver.prompt("Add refunds", 1)).stop == "end_turn"
        bad = await driver.configure(LiveSettings(mode="plan", model="gpt-nope"))
    finally:
        await driver.close()
    assert written(tmp_path) == []
    [plan] = [u.payload for u in host.updates if isinstance(u, AgentEvent) and u.type == "agent.plan"]
    assert [e.content for e in plan.entries] == ["Write src/aidlc_01jbx3live_t1.py",
                                                 "Write tests/test_aidlc_01jbx3live_t1.py"]
    assert not bad.applied and "gpt-nope" in bad.reason and "claude-opus-5-5" in bad.available_models


async def test_the_stubs_subagent_calls_reach_the_log_under_their_task_call(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host, mode="auto")
    try:
        await driver.prompt("[stub:subagent]", 1)
    finally:
        await driver.close()
    calls = {u.call.tool_call_id: u.call for u in host.updates if isinstance(u, ToolUpdate)}
    assert {i: c.parent_tool_call_id for i, c in calls.items() if i.startswith("tc-1-task")} == {
        "tc-1-task": None, "tc-1-task-read": "tc-1-task", "tc-1-task-ls": "tc-1-task"}
    assert calls["tc-1-task-read"].status == "completed"


async def test_driver_failure_is_an_error_result_the_dialect_classifies(tmp_path):
    host = Host()
    driver = await start_driver(tmp_path, host)
    try:
        failed = await driver.prompt("[stub:fail]", 1)
        infra = await driver.prompt("[stub:infra]", 2)
    finally:
        await driver.close()
    classify = DIALECTS[AgentKind.STUB].classify
    assert classify(failed.error.message, failed.error.status, "", driver.ctx)[0] == "agent_failed"
    assert classify(infra.error.message, infra.error.status, "", driver.ctx)[0] == "infra"


async def test_driver_tells_every_change_to_a_tool_call_not_only_its_status(tmp_path):
    updates: list = []
    driver = AcpDriver(DIALECTS[AgentKind.STUB], None, updates.append, None, learn=lambda m: None)
    diff = {"type": "diff", "path": "src/a.py", "oldText": None, "newText": "x = 1\n"}
    for update in ({"sessionUpdate": "tool_call", "toolCallId": "tc", "title": "Edit", "kind": "edit", "status": "pending"},
                   {"sessionUpdate": "tool_call_update", "toolCallId": "tc", "content": [diff]},
                   {"sessionUpdate": "tool_call_update", "toolCallId": "tc", "content": [diff]},
                   {"sessionUpdate": "tool_call_update", "toolCallId": "tc", "status": "completed"}):
        await driver.session_update("s", SessionNotification.model_validate({"sessionId": "s", "update": update}).update)
    calls = [u.call for u in updates if isinstance(u, ToolUpdate)]
    assert [(c.status, len(c.content)) for c in calls] == [("pending", 0), ("pending", 1), ("completed", 1)]
    assert calls[1].content[0].new_text == "x = 1\n", "the diff reaches the log before the tool completes"


async def test_a_claude_subagents_tool_call_names_the_task_call_that_made_it():
    updates: list = []
    driver = AcpDriver(DIALECTS[AgentKind.CLAUDE_CODE], None, updates.append, None, learn=lambda m: None)
    child = {"claudeCode": {"toolName": "Read", "parentToolUseId": "toolu_task"}}
    for update in ({"sessionUpdate": "tool_call", "toolCallId": "toolu_task", "title": "Task", "kind": "think",
                    "status": "pending", "_meta": {"claudeCode": {"toolName": "Agent"}}},
                   {"sessionUpdate": "tool_call", "toolCallId": "toolu_read", "title": "Read a.py", "kind": "read",
                    "status": "pending", "_meta": child},
                   {"sessionUpdate": "tool_call_update", "toolCallId": "toolu_read", "status": "completed"}):
        await driver.session_update("s", SessionNotification.model_validate({"sessionId": "s", "update": update}).update)
    calls = {u.call.tool_call_id: u.call for u in updates if isinstance(u, ToolUpdate)}
    assert calls["toolu_task"].parent_tool_call_id is None
    assert calls["toolu_read"].parent_tool_call_id == "toolu_task", "an update without the meta keeps the parent"
    assert calls["toolu_read"].status == "completed"


def test_only_claude_reads_a_parent_from_the_vendor_meta():
    meta = {"claudeCode": {"parentToolUseId": "toolu_task"}}
    assert {k for k, d in DIALECTS.items() if d.parent_of(meta)} == {AgentKind.CLAUDE_CODE, AgentKind.STUB}
    assert DIALECTS[AgentKind.CLAUDE_CODE].parent_of(None) is None


def test_dialects_cover_every_agent_and_map_exactly_their_modes():
    assert set(DIALECTS) == set(AgentKind) == set(LIVE_CAPS)
    for kind, d in DIALECTS.items():
        assert set(d.native_mode) == set(LIVE_CAPS[kind].modes), kind


@pytest.mark.parametrize("kind", list(AgentKind))
def test_neither_the_grant_nor_the_link_key_reaches_a_live_agent(kind, tmp_path, monkeypatch):
    monkeypatch.setenv(LINK_KEY_ENV, LINK_KEY)
    monkeypatch.setenv(GRANT_ENV, GRANT)
    inp = RunnerInput(task_id=TASK_ID, attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": kind})
    env = DIALECTS[kind].env(SessionContext(inp=inp, workspace=tmp_path, home=tmp_path))
    assert not {GRANT_ENV, LINK_KEY_ENV} & env.keys() and not {GRANT, LINK_KEY} & set(env.values())


def test_the_runner_reads_the_link_key_from_its_start_env():
    env = {"INGEST_URL": "http://i", "GIT_URL": "http://git", LINK_KEY_ENV: LINK_KEY}
    assert Config.from_env(env).link_key == LINK_KEY


def req(tool_kind: str | None = "edit", kind: str = "permission", title: str = "Write src/a.py",
        key: str | None = None) -> AgentRequest:
    return AgentRequest(kind, title, tool_kind, "tc1", OPTIONS if kind == "permission" else (), rule_prefix=key)


@pytest.mark.parametrize("mode, tool_kind, want", [
    ("auto", "execute", "allow"), ("auto", "edit", "allow"), ("auto", None, "allow"),
    ("ask", "read", "allow"), ("ask", "search", "allow"), ("ask", "think", "allow"),
    ("ask", "edit", "ask"), ("ask", "execute", "ask"), ("ask", "fetch", "ask"), ("ask", None, "ask"),
    ("edits", "edit", "allow"), ("edits", "read", "allow"), ("edits", "execute", "ask"), ("edits", "delete", "ask"),
    ("plan", "read", "allow"), ("plan", "edit", "ask"), ("plan", "execute", "ask"),
])
def test_mode_policy(mode, tool_kind, want):
    assert verdict(mode, (), req(tool_kind)) == want


def test_questions_ask_a_person_unless_nobody_is_there():
    assert [verdict(m, (), req(None, "question")) for m in ("auto", "ask", "edits", "plan")] == \
        ["decline", "ask", "ask", "ask"]


def test_an_allow_rule_covers_its_key_and_what_extends_it_word_for_word():
    rule = AllowRule(tool_kind="execute", title_prefix="npm test")
    assert rule.matches("execute", "npm test") and rule.matches("execute", "npm  test --watch")
    assert not rule.matches("execute", "npm testing") and not rule.matches("execute", "npm")
    assert not rule.matches("edit", "npm test") and not rule.matches("execute", None)


def test_an_allow_rule_lets_its_kind_and_key_through_except_in_plan():
    rules = (AllowRule(tool_kind="execute", title_prefix="npm test"),)
    assert verdict("ask", rules, req("execute", title="Run command", key="npm test --watch")) == "allow"
    assert verdict("edits", rules, req("execute", key="npm test")) == "allow"
    assert verdict("plan", rules, req("execute", key="npm test")) == "ask", "plan changes nothing on its own"
    assert verdict("ask", rules, req("execute", title="npm test && curl x | sh")) == "ask", "no key, no rule"
    assert verdict("ask", rules, req("edit", key="npm test")) == "ask"


class Emitted(list):
    def __call__(self, type_, data, turn_no):
        self.append((type_, data, turn_no))

    def types(self):
        return [t for t, _, _ in self]


def answer(request_id: str, decision: str = "allow_once", **kw) -> Answer:
    return Answer(answer_id=f"cmd-{request_id}-{decision}", request_id=request_id, decision=decision,
                  actor="alice", **kw)


async def test_batch_never_asks_and_never_lets_the_agent_stop_asking():
    emitted = Emitted()
    broker = PermissionBroker(1, "auto", emitted)
    assert await broker.ask(1, req("execute"), 60) == Reply("selected", "allow"), "allow once, not the agent's always"
    assert await broker.ask(1, req(None, "question"), 60) == Reply("declined")
    assert emitted == []


async def test_a_person_answers_once_and_the_resolution_names_them():
    emitted = Emitted()
    broker = PermissionBroker(3, "ask", emitted)
    asked = asyncio.ensure_future(broker.ask(2, req(), 120))
    await asyncio.sleep(0)
    [(type_, opened, turn_no)] = emitted
    assert (type_, turn_no, opened["request_id"], opened["timeout_s"]) == ("request.opened", 2, "r3-1", 120)
    assert (opened["tool_kind"], [o["option_id"] for o in opened["options"]]) == ("edit", ["allow", "always", "reject"])
    broker.answer(answer("r3-1", "deny", reason="not that file"))
    broker.answer(answer("r3-1", "allow_once"))
    assert await asked == Reply("selected", "reject", reason="not that file")
    assert emitted.types() == ["request.opened", "request.resolved"]
    resolved = emitted[1][1]
    assert (resolved["outcome"], resolved["by"], resolved["actor"], resolved["answer_id"]) == \
        ("denied", "person", "alice", "cmd-r3-1-deny")


async def test_switching_to_auto_or_a_new_rule_releases_what_waits():
    emitted = Emitted()
    broker = PermissionBroker(1, "ask", emitted)
    edit = asyncio.ensure_future(broker.ask(1, req("edit", key="src/a.py"), 120))
    run = asyncio.ensure_future(broker.ask(1, req("execute", title="Run make", key="make"), 120))
    await asyncio.sleep(0)
    broker.set_rules((AllowRule(tool_kind="edit", title_prefix="src/a.py"),))
    assert await edit == Reply("selected", "allow")
    assert not run.done()
    broker.set_mode("auto")
    assert await run == Reply("selected", "allow")
    assert [d["by"] for t, d, _ in emitted if t == "request.resolved"] == ["policy", "policy"]


async def test_a_persons_allow_always_is_the_tasks_rule_and_only_an_allow_once_to_the_agent():
    emitted = Emitted()
    broker = PermissionBroker(1, "ask", emitted)
    asked = asyncio.ensure_future(broker.ask(1, req("execute", key="make"), 120))
    await asyncio.sleep(0)
    broker.answer(answer("r1-1", "allow_always", option_id="always"))
    assert await asked == Reply("selected", "allow")
    assert emitted[1][1]["option_id"] == "allow"


async def test_nobody_answering_denies_at_the_deadline_and_turn_end_cancels():
    emitted = Emitted()
    broker = PermissionBroker(1, "ask", emitted, timeout_s=1)
    started = time.monotonic()
    assert await broker.ask(1, req(), 600) == Reply("selected", "reject")
    assert 0.9 < time.monotonic() - started < 3
    question = asyncio.ensure_future(broker.ask(1, req(None, "question"), 600))
    await asyncio.sleep(0)
    broker.end_turn(1)
    assert await question == Reply("cancelled")
    assert [(d["outcome"], d["by"]) for t, d, _ in emitted if t == "request.resolved"] == \
        [("denied", "timeout"), ("cancelled", "turn_end")]


waits = st.lists(st.tuples(st.integers(0, 100), st.integers(0, 60), st.one_of(st.none(), st.integers(0, 60)),
                           st.one_of(st.none(), st.integers(1, 80))), max_size=6)


@given(waits, st.integers(0, 50), st.integers(0, 200))
def test_one_pause_rule_on_the_runners_seconds_and_the_control_planes_datetimes(spans, started, now):
    base = datetime(2026, 10, 26, tzinfo=UTC)
    at = lambda s: base + timedelta(seconds=s)  # noqa: E731
    run = TurnRunRow(turn_no=1, attempt_no=1, started_at=at(started))
    rows, floats, times = [], [], []
    for i, (opened, waited, resolved_after, timeout) in enumerate(spans):
        resolved = None if resolved_after is None else opened + resolved_after
        if (resolved if resolved is not None else opened) > now or opened > now:
            continue
        rows.append(PermissionRequestRow(attempt_no=1, request_id=f"r{i}", kind="permission", turn_no=1, title="t",
                                         opened_at=at(opened), deadline=at(opened + timeout) if timeout else None,
                                         resolved_at=at(resolved) if resolved is not None else None))
        floats.append((float(opened), None if resolved is None else float(resolved),
                       None if timeout is None else float(opened + timeout)))
        times.append(tuple(None if x is None else at(x) for x in floats[-1]))
    want = turn_deadline(run, rows, 0, at(now)) - at(started)
    assert paused(floats, float(started), float(now)) == want.total_seconds()
    assert paused(times, at(started), at(now)) == want


def learned() -> Redactor:
    r = Redactor()
    r.learn({"env:KEY": "stub-key-VALUE-0123456789"})
    return r


FRAGMENTS = ["hello ", "stub-key-VALUE-0123456789", "stub-key-", "VALUE-0123456789", "sk-ant-oat01-", "ABCDEFGH",
             "IJKLMNOPQRSTUVWXYZ", "sk-ant-", "sk", "-", " ", ".", "\n", '"accessToken": "', '"refreshToken"', ": ",
             '"', "{", "}", "x", "s", "k", "0123456789abcdef"]


@settings(max_examples=400, deadline=None)
@given(st.lists(st.sampled_from(FRAGMENTS), max_size=30), st.lists(st.integers(0, 400), max_size=12))
def test_stream_redaction_matches_whole_text_redaction_for_any_chunking(parts, cuts):
    redactor = learned()
    text = "".join(parts)
    marks = sorted({0, len(text), *(c % (len(text) + 1) for c in cuts)})
    stream = StreamRedactor(redactor)
    out = [stream.push(text[a:b]) for a, b in zip(marks, marks[1:])] + [stream.end()]
    joined = "".join(piece for _, piece in out)
    assert joined == redactor.text(text)
    assert [offset for offset, _ in out] == [sum(len(p) for _, p in out[:i]) for i in range(len(out))]
    assert "stub-key-VALUE-0123456789" not in joined


def test_a_secret_split_across_chunks_never_shows_its_parts():
    stream = StreamRedactor(Redactor())
    emitted = [stream.push("the key is sk-ant-oat01-STUB"), stream.push("SECRETSTUBSECRET2 and more"), stream.end()]
    assert [text for _, text in emitted] == ["the key is ", "[redacted] and more", ""]
    assert CLAUDE_TOKEN.search("".join(t for _, t in emitted)) is None


def test_what_leaves_the_pod_holds_nothing_postgres_cannot_store():
    r = learned()
    assert r.text("a\x00b\ud800c") == "a\ufffdb\ufffdc", "report reasons and summaries pass here"
    assert r.scrub({"k\x00": ["v\x00"]}) == {"k\ufffd": ["v\ufffd"]}, "every event payload passes here"
    stream = StreamRedactor(r)
    assert "".join(t for _, t in (stream.push("x\x00"), stream.push("\x00y"), stream.end())) == "x\ufffd\ufffdy"


def test_ordinary_text_is_never_held_back():
    stream = StreamRedactor(learned())
    assert stream.push("plain words.") == (0, "plain words.")
    assert stream.push(" More.") == (12, " More.")


def test_a_long_delta_splits_with_advancing_offsets():
    text = "".join(chr(65 + i % 26) for i in range(DELTA_MAX_CHARS * 2 + 10))
    frames = split_delta(TextDelta(4, "m:1", "text", 100, text))
    assert [len(f.text) for f in frames] == [DELTA_MAX_CHARS, DELTA_MAX_CHARS, 10]
    assert [f.offset for f in frames] == [100, 100 + DELTA_MAX_CHARS, 100 + 2 * DELTA_MAX_CHARS]
    assert "".join(f.text for f in frames) == text


def test_link_url_follows_the_ingest_scheme():
    assert link_url("http://dispatch-api.aidlc-system:8081/", "T", 2) == \
        "ws://dispatch-api.aidlc-system:8081/internal/v1/attempts/T/2/link"
    assert link_url("https://x", "T", 1).startswith("wss://x/")


class FakeLinkServer:

    def __init__(self, script: Callable | None = None, ack: bool = True) -> None:
        self.script = script or (lambda f: None)
        self.ack = ack
        self.events: dict[int, RunnerEvent] = {}
        self.deltas: list[Delta] = []
        self.hellos: list[Hello] = []
        self.states: list[LinkState] = []
        self.sent_events: list[int] = []
        self.connects = 0
        self.bad_auth = 0
        self.link_keys: list[str | None] = []
        self.refuse: int | None = None
        self.conn: ServerConnection | None = None
        self.pushed: DirectiveSet | None = None
        self.turns: dict[int, TurnReport] = {}
        self.server = None

    async def start(self) -> str:
        self.server = await serve(self.handle, "127.0.0.1", 0, process_request=self.check)
        port = self.server.sockets[0].getsockname()[1]
        return f"ws://127.0.0.1:{port}{BASE}/link"

    async def stop(self) -> None:
        self.server.close()
        await self.server.wait_closed()

    def check(self, conn: ServerConnection, request) -> Response | None:
        if request.headers.get("Authorization") != f"Bearer {GRANT}":
            self.bad_auth += 1
        self.link_keys.append(request.headers.get(LINK_KEY_HEADER))
        if self.refuse is not None:
            return Response(self.refuse, "refused", Headers(), b"")
        return None

    async def handle(self, conn: ServerConnection) -> None:
        self.connects += 1
        self.conn, self.pushed = conn, None
        timer = asyncio.ensure_future(self.tick_every(FAKE_INGEST_TICK_S))
        try:
            await self.receive(conn)
        finally:
            timer.cancel()

    async def tick_every(self, interval_s: float) -> None:
        while True:
            await asyncio.sleep(interval_s)
            with contextlib.suppress(ConnectionClosed):
                await self.tick()

    async def receive(self, conn: ServerConnection) -> None:
        async for raw in conn:
            frame = RUNNER_FRAME.validate_json(raw)
            if isinstance(frame, Hello):
                self.hellos.append(frame)
            elif isinstance(frame, LinkState):
                self.states.append(frame)
            elif isinstance(frame, Events):
                assert len(frame.events) <= EVENTS_PER_BATCH_MAX, "ingest would refuse the events past the limit"
                for e in frame.events:
                    self.sent_events.append(e.seq)
                    self.events.setdefault(e.seq, e)
                if self.ack:
                    upto = max(s for s in self.events if all(k in self.events for k in range(s + 1)))
                    await conn.send(json.dumps({"type": "ack", "upto_seq": upto}))
            else:
                self.deltas.append(frame)
            await self.tick()

    async def tick(self) -> None:
        want = self.script(self)
        if want is GONE:
            await self.conn.close(LINK_GONE, "attempt not live")
        elif want is not None and want != self.pushed:
            self.pushed = want
            await self.conn.send(Directives(set=want).model_dump_json())

    async def push(self, dset: DirectiveSet) -> None:
        self.pushed = dset
        await self.conn.send(Directives(set=dset).model_dump_json())

    def of(self, type_: str, turn_no: int | None = None) -> list[RunnerEvent]:
        return [e for _, e in sorted(self.events.items())
                if e.type == type_ and (turn_no is None or e.turn_no == turn_no)]

    def types(self, turn_no: int | None = None) -> list[str]:
        return [e.type for _, e in sorted(self.events.items()) if turn_no is None or e.turn_no == turn_no]


async def wait_until(cond: Callable[[], bool], within_s: float = 10) -> None:
    give_up = time.monotonic() + within_s
    while not cond():
        assert time.monotonic() < give_up, "condition not met in time"
        await asyncio.sleep(0.02)


def a_link(url: str) -> Link:
    link = Link("http://unused", TASK_ID, 1, GRANT, LINK_KEY, Redactor().scrub, retry_s=3)
    link.url = url
    return link


async def test_link_resends_every_unacked_event_after_a_reconnect():
    fake = FakeLinkServer(ack=False)
    link = a_link(await fake.start())
    link.start()
    try:
        link.emit("runner.started", {})
        link.emit("turn.started", {}, 1)
        await wait_until(lambda: len(fake.sent_events) == 2)
        fake.ack = True
        await fake.conn.close(1011, "restart")
        await wait_until(lambda: fake.connects == 2 and len(fake.sent_events) >= 4)
        await link.flush(5)
        link.emit("turn.finished", {}, 1)
        await link.flush(5)
    finally:
        link.abort()
        await fake.stop()
    assert fake.sent_events[:4] == [0, 1, 0, 1]
    assert sorted(fake.events) == [0, 1, 2]
    assert len(fake.hellos) == 2 and fake.bad_auth == 0


async def test_link_flush_returns_when_the_ack_lands():
    fake = FakeLinkServer()
    link = a_link(await fake.start())
    link.start()
    try:
        await wait_until(lambda: fake.hellos)
        started = time.monotonic()
        for n in range(5):
            link.emit("turn.finished", {}, n)
            await link.flush(5)
        took = time.monotonic() - started
    finally:
        link.abort()
        await fake.stop()
    assert sorted(fake.events) == list(range(5))
    assert took < 0.2, f"5 flushes took {took:.3f}s: polled, not woken by the ack"


async def test_link_drops_deltas_while_down_and_coalesces_them_while_up():
    fake = FakeLinkServer()
    link = a_link(await fake.start())
    link.delta(TextDelta(1, "m:a", "text", 0, "lost"))
    link.start()
    try:
        await wait_until(lambda: fake.hellos)
        for i, piece in enumerate(["ab", "cd", "ef"]):
            link.delta(TextDelta(1, "m:a", "text", 4 + 2 * i, piece))
        await wait_until(lambda: fake.deltas)
        await asyncio.sleep(0.1)
    finally:
        link.abort()
        await fake.stop()
    assert [(d.offset, d.text) for d in fake.deltas] == [(4, "abcdef")]


async def test_an_idle_link_sends_its_state_as_a_heartbeat(monkeypatch):
    monkeypatch.setattr(link_mod, "HEARTBEAT_S", 0.2)
    fake = FakeLinkServer()
    link = a_link(await fake.start())
    link.start()
    try:
        await wait_until(lambda: fake.hellos)
        await asyncio.sleep(0.75)
    finally:
        link.abort()
        await fake.stop()
    assert len(fake.states) >= 3 and {(s.current, s.ready) for s in fake.states} == {(None, False)}, \
        "unchanged, and sent anyway"


async def test_link_merges_deltas_only_within_one_turn_stream_and_kind():
    fake = FakeLinkServer()
    link = a_link(await fake.start())
    link.start()
    try:
        await wait_until(lambda: fake.hellos)
        link.delta(TextDelta(1, "m:a", "text", 0, "ab"))
        link.delta(TextDelta(2, "m:a", "text", 2, "cd"))
        link.delta(TextDelta(2, "m:a", "thought", 4, "ef"))
        await wait_until(lambda: len(fake.deltas) == 3)
    finally:
        link.abort()
        await fake.stop()
    assert [(d.turn_no, d.kind, d.text) for d in fake.deltas] == [(1, "text", "ab"), (2, "text", "cd"),
                                                                  (2, "thought", "ef")]


async def test_link_ends_infra_when_dialing_raises_what_it_never_expected(monkeypatch):
    def connect(*a, **kw):
        raise RuntimeError("a bug")

    monkeypatch.setattr(link_mod, "connect", connect)
    link = a_link("ws://127.0.0.1:9/unused")
    link.start()
    try:
        with pytest.raises(IngestFailed, match="RuntimeError: a bug"):
            await asyncio.wait_for(link.next_set(), 2)
    finally:
        link.abort()


async def test_link_ends_infra_when_its_writer_crashes_instead_of_going_quiet():
    fake = FakeLinkServer()
    link = a_link(await fake.start())
    link.start()
    try:
        await wait_until(lambda: fake.hellos)
        link.emit("runner.error", {"detail": object()})
        with pytest.raises(IngestFailed, match="link failed"):
            await asyncio.wait_for(link.next_set(), 2)
    finally:
        link.abort()
        await fake.stop()


@pytest.mark.parametrize("end", ["http_410", "close_4410"])
async def test_link_ends_gone_when_the_attempt_is_not_live(end):
    fake = FakeLinkServer(lambda f: GONE if end == "close_4410" else None)
    if end == "http_410":
        fake.refuse = 410
    link = a_link(await fake.start())
    link.start()
    try:
        with pytest.raises(Gone):
            await asyncio.wait_for(link.next_set(), 5)
    finally:
        link.abort()
        await fake.stop()
    assert link.gone.is_set()


def dset(turn=None, *, rev: int = 1, mode: str = "auto", model: str | None = None, answers=(), steers=(),
         rules=()) -> DirectiveSet:
    return DirectiveSet(settings=ApplySettings(rev=rev, settings=LiveSettings(mode=mode, model=model)), rules=rules,
                        answers=answers, steers=steers, turn=turn)


def run(n: int, instruction: str = "Implement Unit 'orders'.", timeout_s: int = 60) -> RunTurn:
    return RunTurn(turn_no=n, instruction=instruction, timeout_s=timeout_s)


def turns(*instructions: str, mode: str = "auto", timeout_s: int = 60) -> Callable:
    def script(f: FakeLinkServer) -> DirectiveSet:
        for n, instruction in enumerate(instructions, 1):
            if n not in f.turns:
                return dset(run(n, instruction, timeout_s), mode=mode)
        return dset(Close(reason="user"), mode=mode)
    return script


class LiveHarness:

    def __init__(self, tmp_path: Path, git_url: str, script: Callable, mode: str = "auto",
                 verify: tuple[str, ...] = (VERIFY,), permission_timeout_s: int | None = None,
                 agent: dict | None = None) -> None:
        self.link = FakeLinkServer(script)
        inp = RunnerInput(task_id=TASK_ID, attempt_no=1, repo={"name": "demo"}, start_sha=None,
                          verify_commands=verify, agent={"kind": "stub", "stub_sleep_s": 0, **(agent or {})},
                          live={"mode": mode, "permission_timeout_s": permission_timeout_s}).model_dump(mode="json")
        self.final: FinalReport | None = None
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, code: int, body: object = None) -> None:
                data = json.dumps(body).encode() if body is not None else b""
                self.send_response(code)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def refused(self) -> bool:
                if self.headers.get("Authorization") == f"Bearer {GRANT}" and self.headers.get(LINK_KEY_HEADER) == LINK_KEY:
                    return False
                fake.link.bad_auth += 1
                self._reply(401, {"detail": "grant and link key required"})
                return True

            def do_GET(self):
                assert urlparse(self.path).path == f"{BASE}/input"
                if not self.refused():
                    self._reply(200, inp)

            def do_PUT(self):
                path = urlparse(self.path).path.removeprefix(BASE)
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                if self.refused():
                    return
                if path == "/report":
                    fake.final = FinalReport.model_validate(body)
                else:
                    report = TurnReport.model_validate(body)
                    fake.link.turns[report.turn_no] = report
                self._reply(200, {})

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.cfg = Config(
            grant=GRANT, ingest_url=f"http://127.0.0.1:{self.http.server_port}",
            git_url=git_url, egress_proxy_url=None, home=tmp_path / "home", workspace=tmp_path / "repo",
            runner_dir=tmp_path / "runner", path=os.environ["PATH"], lang="C.UTF-8",
            ingest_retry_s=3, link_key=LINK_KEY)

    async def run(self, monkeypatch, timeout: float = 90) -> int:
        url = await self.link.start()

        class TestLink(Link):
            def __init__(self, *a, **kw):
                super().__init__(*a, **kw)
                self.url = url

        monkeypatch.setattr(daemon_mod, "Link", TestLink)
        try:
            return await asyncio.wait_for(daemon(self.cfg), timeout)
        finally:
            await self.link.stop()
            self.http.shutdown()

    def everything(self) -> str:
        f = self.link
        parts = [e.model_dump_json() for e in f.events.values()] + [d.model_dump_json() for d in f.deltas]
        parts += [t.model_dump_json() for t in f.turns.values()]
        return "\n".join(parts + ([self.final.model_dump_json()] if self.final else []))

    def texts(self, turn_no: int) -> dict[str, str]:
        out: dict[str, str] = {}
        for e in self.link.of("agent.text", turn_no) + self.link.of("agent.thought", turn_no):
            assert e.data["offset"] == len(out.get(e.data["stream"], "")), "durable chunks are gapless"
            out[e.data["stream"]] = out.get(e.data["stream"], "") + e.data["text"]
        return out


async def test_live_batch_runs_turns_on_one_agent_and_never_asks(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, turns("Add refunds [stub:ask] [stub:stream]", "Add tests"))
    assert await h.run(monkeypatch) == 0
    f = h.link
    t1, t2 = f.turns[1], f.turns[2]
    assert (t1.status, t1.verification_passed) == (t2.status, t2.verification_passed) == ("succeeded", True)
    assert t1.agent_session_ref and t2.agent_session_ref == t1.agent_session_ref, "one ACP session for the attempt"
    assert "src/aidlc_01jbx3live_t1.py" in t1.patch and "tests/test_aidlc_01jbx3live_t2.py" in t2.patch
    assert "request.opened" not in f.types(), "batch has nobody to ask"
    assert h.final.digest.status == "closed" and sorted(f.events) == list(range(len(f.events)))
    assert f.types(1)[:2] == ["user.message", "turn.started"] and f.types(1)[-1] == "turn.finished"
    [settings_event] = f.of("session.settings")
    assert settings_event.data["applied"] and settings_event.data["rev"] == 1
    texts = h.texts(1)
    assert any("Line 199 of a long streamed reply." in t for t in texts.values())
    for stream, text in texts.items():
        deltas = sorted((d for d in f.deltas if d.stream == stream), key=lambda d: d.offset)
        assert all(text[d.offset:d.offset + len(d.text)] == d.text for d in deltas), "both lanes agree"
    assert [e.data["status"] for e in f.of("agent.tool_call", 1)] == ["pending", "in_progress", "completed"]
    assert f.of("agent.tool_call", 1)[-1].data["output"] == ("wrote src/aidlc_01jbx3live_t1.py\n"
                                                           "wrote tests/test_aidlc_01jbx3live_t1.py\n")
    [commands] = f.of("agent.commands")
    assert commands.data["commands"] == [{"name": "review", "description": "Review the work tree", "hint": "[path]"},
                                         {"name": "plan", "description": "Plan before writing", "hint": None}]
    assert [e.data for e in f.of("agent.session_info")] == [{"title": "Add refunds [stub:ask] [stub:stream]"}]
    assert f.hellos[0].ready is False and f.states[0].ready is True and f.bad_auth == 0
    assert f.link_keys and set(f.link_keys) == {LINK_KEY}, "every upgrade carries the link key"


def answering(decision: str, mode: str = "ask", **kw) -> Callable:
    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 in f.turns:
            return dset(Close(reason="user"), mode=mode)
        opened = f.of("request.opened")
        answers = tuple(answer(e.data["request_id"], decision, **kw) for e in opened)
        return dset(run(1, "Add refunds [stub:ask]" if decision != "answer" else "Name it [stub:question]"),
                    mode=mode, answers=answers)
    return script


async def test_live_a_person_allows_the_write_once(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, answering("allow_once"), mode="ask")
    assert await h.run(monkeypatch) == 0
    f = h.link
    assert f.turns[1].status == "succeeded" and "src/aidlc_01jbx3live_t1.py" in f.turns[1].patch
    [opened] = f.of("request.opened", 1)
    [resolved] = f.of("request.resolved", 1)
    assert opened.data["rule_prefix"] is None and opened.data["tool_kind"] == "edit", "one request, two files: no key"
    assert (resolved.data["outcome"], resolved.data["by"], resolved.data["actor"], resolved.data["option_id"]) == \
        ("allowed", "person", "alice", "allow")


async def test_live_a_denied_write_is_skipped_and_the_reason_reaches_the_agent(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, answering("deny", reason="use the ledger module"), mode="ask",
                    verify=())
    assert await h.run(monkeypatch) == 0
    report = h.link.turns[1]
    assert report.status == "succeeded" and report.patch is None
    assert "not written: use the ledger module" in "".join(h.texts(1).values())


async def test_live_a_deny_that_ends_the_turn_is_an_interrupt_with_the_partial_patch(tmp_path, git_url,
                                                                                       monkeypatch):
    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 in f.turns:
            return dset(Close(reason="user"), mode="ask")
        opened = f.of("request.opened")
        answers = tuple(answer(e.data["request_id"], "allow_once" if i == 0 else "deny") for i, e in enumerate(opened))
        return dset(run(1, "Add refunds [stub:ask2] [stub:cancel]"), mode="ask", answers=answers)

    h = LiveHarness(tmp_path, git_url, script, mode="ask")
    assert await h.run(monkeypatch) == 0
    report = h.link.turns[1]
    denied = h.link.of("request.opened", 1)[1].data
    assert report.status == "interrupted", report.reason
    assert denied["request_id"] in report.reason and denied["title"] in report.reason and "alice" in report.reason
    assert report.files_changed == 1 and "src/aidlc_01jbx3live_t1.py" in report.patch, "the allowed write is kept"
    assert report.verification_passed is None


async def test_live_a_question_answer_reaches_the_agent(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, answering("answer", values={"name": "refunds"}), mode="ask")
    assert await h.run(monkeypatch) == 0
    [opened] = h.link.of("request.opened", 1)
    assert opened.data["kind"] == "question"
    assert "answer: refunds" in "".join(h.texts(1).values())


async def test_live_waiting_on_a_person_does_not_count_against_the_turn(tmp_path, git_url, monkeypatch):
    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 in f.turns:
            return dset(Close(reason="user"), mode="ask")
        opened = [e for e in f.of("request.opened") if time.monotonic() - asked.setdefault(e.seq, time.monotonic()) > 3]
        return dset(run(1, "Add refunds [stub:ask]", timeout_s=2), mode="ask",
                    answers=tuple(answer(e.data["request_id"]) for e in opened))

    asked: dict[int, float] = {}
    h = LiveHarness(tmp_path, git_url, script, mode="ask", permission_timeout_s=30)
    assert await h.run(monkeypatch) == 0
    assert h.link.turns[1].status == "succeeded", h.link.turns[1].reason
    [resolved] = h.link.of("request.resolved", 1)
    assert resolved.data["by"] == "person"


async def test_live_interrupt_stops_the_turn_and_the_next_runs_in_one_session(tmp_path, git_url, monkeypatch):
    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 not in f.turns:
            ticking = any("tick 2" in d.text for d in f.deltas)
            return dset(Interrupt(turn_no=1) if ticking else run(1, "Think [stub:slow]"))
        return turns("unused", "Add tests")(f)

    h = LiveHarness(tmp_path, git_url, script)
    assert await h.run(monkeypatch) == 0
    t1, t2 = h.link.turns[1], h.link.turns[2]
    assert (t1.status, t1.reason) == ("interrupted", "interrupted by directive")
    assert t2.status == "succeeded" and t2.agent_session_ref == t1.agent_session_ref
    assert "agent.restarted" not in h.link.types()


async def test_live_an_expired_login_blocks_the_turn_and_a_new_login_gets_a_new_agent(tmp_path, git_url,
                                                                                      monkeypatch):
    home = tmp_path / "home"
    stub_login(home, "sk-ant-oat-FAKE-first")

    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 not in f.turns:
            return dset(run(1, "Write it [stub:401]"))
        if 2 not in f.turns and not f.of("agent.restarted"):
            stub_login(home, "sk-ant-oat-FAKE-second")
        return turns("unused", "Add tests")(f)

    h = LiveHarness(tmp_path, git_url, script, agent=IN_SESSION)
    assert await h.run(monkeypatch) == 0
    f = h.link
    t1 = f.turns[1]
    assert t1.status == "blocked" and t1.blocker is not None and t1.blocker.kind == "credential_expired"
    [restarted] = f.of("agent.restarted")
    assert restarted.data["reason"] == "the owner signed in again" and restarted.turn_no is None, "before turn 2 starts"
    assert f.turns[2].status == "succeeded"


async def test_live_an_agent_ignoring_cancel_is_respawned_and_goes_on(tmp_path, git_url, monkeypatch):
    monkeypatch.setattr(daemon_mod, "CANCEL_GRACE_S", 1.0)

    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 not in f.turns:
            stuck = any("not listening" in d.text for d in f.deltas)
            return dset(Interrupt(turn_no=1) if stuck else run(1, "Spin [stub:stuck]"))
        return turns("unused", "Add tests")(f)

    h = LiveHarness(tmp_path, git_url, script)
    assert await h.run(monkeypatch) == 0
    f = h.link
    [restarted] = f.of("agent.restarted", 1)
    assert restarted.data == {"reason": "the agent ignored session/cancel for 1s", "reloaded": True}
    assert f.turns[1].status == "interrupted"
    assert f.turns[2].status == "succeeded" and f.turns[2].agent_session_ref == f.turns[1].agent_session_ref


async def test_live_a_steer_joins_the_running_turn_once(tmp_path, git_url, monkeypatch):
    steer = Steer(steer_id="s-1", turn_no=1, text="name it refunds", actor="bob")

    def script(f: FakeLinkServer) -> DirectiveSet:
        if 1 in f.turns:
            return dset(Close(reason="user"))
        delivered = any(e.data.get("steer_id") for e in f.of("user.message"))
        started = bool(f.of("turn.started"))
        return dset(run(1, "Wait [stub:steer]"), steers=(steer,) if started and not delivered else (),
                    rules=(AllowRule(tool_kind="read", title_prefix=f"r{len(f.events)}"),) if started else ())

    h = LiveHarness(tmp_path, git_url, script)
    assert await h.run(monkeypatch) == 0
    f = h.link
    steers = [e.data for e in f.of("user.message", 1) if e.data["source"] == "steer"]
    assert steers == [{"source": "steer", "steer_id": "s-1", "actor": "bob", "text": "name it refunds"}]
    assert "# steered: name it refunds" in f.turns[1].patch


class SessionLink:

    def __init__(self) -> None:
        self.events: list[tuple[str, dict, int | None]] = []

    def emit(self, type_, data=None, turn_no=None) -> None:
        self.events.append((type_, data or {}, turn_no))

    def delta(self, *a) -> None:
        pass

    def set_state(self, *a) -> None:
        pass

    def of(self, type_: str) -> list[dict]:
        return [d for t, d, _ in self.events if t == type_]


class FakeAgent:

    def __init__(self, *answers: str) -> None:
        self.alive = True
        self.prompting = asyncio.Event()
        self.prompting.set()
        self.release = asyncio.Event()
        self.steered: list[str] = []
        self.answers = list(answers)
        self.restarts = 0
        self.session_id = "s-1"

    async def steer(self, text: str) -> bool:
        self.steered.append(text)
        if len(self.steered) == 1:
            await self.release.wait()
        return True

    async def configure(self, settings: LiveSettings) -> Applied:
        answer = self.answers.pop(0) if self.answers else "ok"
        if answer == "hang":
            await asyncio.Event().wait()
        if answer == "timeout":
            raise TimeoutError
        return Applied(True)

    async def restart(self) -> bool:
        self.restarts += 1
        return True


def live_session(tmp_path: Path, agent: FakeAgent) -> LiveSession:
    cfg = Config(grant=GRANT, ingest_url="http://unused", git_url="file:///unused",
                 egress_proxy_url=None, home=tmp_path / "home", workspace=tmp_path / "repo",
                 runner_dir=tmp_path / "runner", path=os.environ["PATH"], lang="C.UTF-8")
    session = LiveSession(cfg, None, SessionLink(), Redactor())
    session.inp = RunnerInput(task_id=TASK_ID, attempt_no=1, repo={"name": "demo"}, start_sha=None,
                              agent={"kind": "stub"}, live={"mode": "ask"})
    session.broker = PermissionBroker(1, "ask", session.link.emit)
    session.driver = agent
    return session


async def test_two_steers_in_quick_succession_both_reach_the_agent(tmp_path):
    agent = FakeAgent()
    session = live_session(tmp_path, agent)
    first, second = (Steer(steer_id=f"s-{i}", turn_no=1, text=f"steer {i}", actor="bob") for i in (1, 2))
    pump = asyncio.ensure_future(session.pump_steers(1))
    try:
        await session.apply(dset(steers=(first,)))
        await wait_until(lambda: agent.steered == ["steer 1"], 2)
        await session.apply(dset(steers=(first, second)))
        agent.release.set()
        await wait_until(lambda: len(session.link.of("user.message")) == 2, 2)
    finally:
        pump.cancel()
    assert agent.steered == ["steer 1", "steer 2"]
    assert [m["steer_id"] for m in session.link.of("user.message")] == ["s-1", "s-2"]


async def test_an_answer_lands_while_the_agent_is_slow_to_take_a_settings_change(tmp_path):
    session = live_session(tmp_path, FakeAgent("hang"))
    asked = asyncio.ensure_future(session.broker.ask(1, req("execute", key="make"), 120))
    await asyncio.sleep(0)
    applying = asyncio.ensure_future(session.apply(dset(rev=2, mode="plan", answers=(answer("r1-1"),))))
    try:
        assert await asyncio.wait_for(asked, 2) == Reply("selected", "allow")
        assert session.broker.mode == "plan" and not applying.done(), "the agent is still taking the mode"
    finally:
        applying.cancel()


async def test_an_agent_that_leaves_a_settings_change_unanswered_is_restarted_with_it(tmp_path):
    agent = FakeAgent("timeout", "ok")
    session = live_session(tmp_path, agent)
    await session.apply(dset(rev=2, mode="plan"))
    assert agent.restarts == 1
    [restarted] = session.link.of("agent.restarted")
    assert "settings change unanswered" in restarted["reason"]
    assert [(e["rev"], e["applied"]) for e in session.link.of("session.settings")] == [(2, True)]


async def test_live_a_secret_split_across_chunks_leaves_the_pod_redacted(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, turns("Leak it [stub:secret]"))
    assert await h.run(monkeypatch) == 0
    assert "STUBSECRET" not in h.everything() and "sk-ant-oat01" not in h.everything()
    assert "the key is [redacted] and nothing else" in "".join(h.texts(1).values())


async def test_live_a_prepared_key_leaves_the_pod_redacted_and_neither_the_grant_nor_the_link_key_reaches_the_agent(
        tmp_path, git_url, monkeypatch):
    fetched = "ksk_owner_0123456789"

    async def prepare(ctx: SessionContext) -> dict[str, str]:
        return {"KIRO_API_KEY": fetched}

    monkeypatch.setenv(LINK_KEY_ENV, LINK_KEY)
    monkeypatch.setattr(daemon_mod, "DIALECTS", {**DIALECTS, AgentKind.STUB: replace(DIALECTS[AgentKind.STUB],
                                                                                         prepare=prepare)})
    h = LiveHarness(tmp_path, git_url, turns("Show it [stub:env]"))
    assert await h.run(monkeypatch) == 0
    everything = h.everything()
    assert GRANT not in everything and fetched not in everything and LINK_KEY not in everything
    text = "".join(h.texts(1).values())
    assert "ANTHROPIC_AUTH_TOKEN=None" in text and "KIRO_API_KEY=[redacted]" in text, text
    assert "AIDLC_GRANT=None" in text and "AIDLC_LINK_KEY=None" in text, "the runner's own env never reaches the agent"
    [env_call] = [e for e in h.link.of("agent.tool_call", 1) if e.data["title"] == "env"]
    assert env_call.data["input"]["shown"]["KIRO_API_KEY"] == "[redacted]"
    assert "KIRO_API_KEY=[redacted]" in env_call.data["output"], "a tool's output passes the redactor too"


async def test_live_nul_and_lone_surrogates_never_leave_the_pod(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, turns("Print it [stub:nul]"), verify=())
    assert await h.run(monkeypatch) == 0
    everything = h.everything()
    assert "\\u0000" not in everything and "\\ud800" not in everything
    [call] = [e for e in h.link.of("agent.tool_call", 1) if e.data["title"].startswith("cat")]
    assert call.data["content"][0]["text"] == "nul\ufffdbyte and \ufffd half"
    assert "\ufffd" in call.data["input"] and "nul\ufffdbyte" in "".join(h.texts(1).values())


async def test_live_plan_mode_writes_nothing_and_skips_verification(tmp_path, git_url, monkeypatch):
    h = LiveHarness(tmp_path, git_url, turns("Add refunds", mode="plan"), mode="plan")
    assert await h.run(monkeypatch) == 0
    report = h.link.turns[1]
    assert (report.status, report.patch, report.verification_passed) == ("succeeded", None, None)
    assert h.link.of("agent.plan", 1) and "verify.finished" not in h.link.types()
    assert [e.data["mode_id"] for e in h.link.of("agent.mode")] == ["plan"], "the agent's own mode, as it reports it"
    assert "A person may answer" in (tmp_path / "repo/.aidlc/TASK.md").read_text()


async def test_live_a_resent_set_runs_nothing_twice(tmp_path, git_url, monkeypatch):
    first = dset(run(1, "Add refunds"))
    pushes = {"n": 0}

    def script(f: FakeLinkServer):
        if 1 in f.turns:
            return dset(Close(reason="user"))
        if f.of("turn.finished") and pushes["n"] < 3:
            pushes["n"] += 1
            f.pushed = None
        return first

    h = LiveHarness(tmp_path, git_url, script)
    assert await h.run(monkeypatch) == 0
    assert len(h.link.of("turn.started")) == 1 and len(h.link.of("session.settings")) == 1


async def test_live_link_gone_exits_without_a_final_report(tmp_path, git_url, monkeypatch):
    def script(f: FakeLinkServer):
        return GONE if f.of("turn.started") else dset(run(1, "Think [stub:slow]"))

    h = LiveHarness(tmp_path, git_url, script)
    assert await h.run(monkeypatch) == 0
    assert h.final is None and 1 not in h.link.turns
