"""End-to-end checks of the session PoC against the live kind cluster (OpenSandbox warm pools, gVisor).

Run: uv run --with websockets python scripts/e2e.py [scenario ...]   (default: all)
Each scenario prints PASS/FAIL lines; the process exits non-zero if any check failed.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import httpx
import websockets

from aidlc.grant import AttemptGrant, sign

ROOT = Path(__file__).resolve().parent.parent
API = "http://localhost:8080"
TOKEN = (ROOT / ".local" / "demo-token").read_text().strip()
OS_KEY = (ROOT / ".local" / "opensandbox-api-key").read_text().strip()
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
TERMINAL = {"succeeded", "failed", "timed_out", "cancelled"}
QUOTA = 4  # tenant demo max_concurrent

failures: list[str] = []


def check(ok: bool, what: str, detail: object = "") -> bool:
    print(f"{'PASS' if ok else 'FAIL'}  {what}" + ("" if ok or detail == "" else f"  ({detail})"), flush=True)
    if not ok:
        failures.append(what)
    return ok


def kubectl(*args: str) -> str:
    return subprocess.run(["kubectl", *args], capture_output=True, text=True, check=True).stdout


def psql(sql: str) -> list[str]:
    out = kubectl("-n", "aidlc-system", "exec", "deploy/postgres", "--", "psql", "-U", "postgres", "-d", "aidlc", "-At", "-c", sql)
    return [line for line in out.splitlines() if line]


@contextlib.contextmanager
def port_forward(target: str, local: int, remote: int, ns: str = "aidlc-system"):
    pf = subprocess.Popen(["kubectl", "-n", ns, "port-forward", target, f"{local}:{remote}"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            with contextlib.suppress(httpx.HTTPError):
                httpx.get(f"http://localhost:{local}/", timeout=1)
                break
            time.sleep(0.2)
        yield f"http://localhost:{local}"
    finally:
        pf.terminate()


@contextlib.contextmanager
def attach_url():
    """kind maps 30082 to localhost:8082 on clusters created from deploy/kind/cluster.yaml; older clusters
    get a port-forward."""
    with contextlib.suppress(httpx.HTTPError):
        if httpx.get("http://localhost:8082/healthz", timeout=2).status_code == 200:
            yield "ws://localhost:8082/v1/terminal"
            return
    with port_forward("svc/dispatch-attach", 58183, 8082) as base:
        yield base.replace("http://", "ws://") + "/v1/terminal"


def task(key: str, instruction: str = "", interactive: bool = False, agent: str = "stub", **limits) -> dict:
    return {
        "key": key,
        "repo": {"name": "demo", "base_ref": "main"},
        "instruction": instruction or f"Implement Unit '{key}' with a function and a unit test.",
        "context": [{"path": f"construction/{key}/functional-spec.md", "content": f"# {key}\nReturn a greeting."}],
        "verify_commands": ["python -m pytest -q"] if agent == "stub" and "[stub:" not in instruction else [],
        "agent": {"kind": agent, "stub_sleep_s": limits.pop("sleep_s", 2)},
        "interactive": interactive,
        "limits": limits,
    }


def post_run(tasks: list[dict], key: str | None = None) -> httpx.Response:
    return httpx.post(f"{API}/v1/runs", headers={**HEADERS, "Idempotency-Key": key or f"e2e-{uuid.uuid4().hex[:10]}"},
                      json={"labels": {"suite": "e2e"}, "tasks": tasks}, timeout=30)


def get_task(task_id: str) -> dict:
    return httpx.get(f"{API}/v1/tasks/{task_id}", headers=HEADERS, timeout=10).json()


def wait_tasks(task_ids: list[str], timeout_s: float, until=lambda t: t["state"] in TERMINAL) -> dict[str, dict]:
    deadline = time.time() + timeout_s
    views: dict[str, dict] = {}
    while time.time() < deadline:
        views = {tid: get_task(tid) for tid in task_ids}
        if all(until(v) for v in views.values()):
            return views
        time.sleep(1)
    return views


def follow_up(task_id: str, text: str, interrupt: bool = False) -> httpx.Response:
    return httpx.post(f"{API}/v1/tasks/{task_id}/turns", headers={**HEADERS, "Idempotency-Key": uuid.uuid4().hex, "X-Actor": "alice"},
                      json={"instruction": text, "interrupt": interrupt}, timeout=10)


def sandboxes_for(task_id: str) -> list[dict]:
    with port_forward("svc/opensandbox-server", 58190, 80, ns="opensandbox-system") as base:
        items = httpx.get(f"{base}/v1/sandboxes?metadata=aidlc.io%2Fmanaged%3Dtrue&pageSize=200",
                          headers={"OPEN-SANDBOX-API-KEY": OS_KEY}, timeout=10).json()["items"]
    return [i for i in items if i["metadata"].get("aidlc.io/attempt", "").startswith(f"t-{task_id}-")
            and i["status"]["state"] not in ("Stopping", "Terminated")]


def no_sandboxes(task_ids: list[str], timeout_s: float = 60) -> bool:
    """Delete returns at once; the sandbox shows Stopping and then leaves the list."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if all(sandboxes_for(t) == [] for t in task_ids):
            return True
        time.sleep(2)
    return False


def branch_log(task_id: str) -> tuple[list[str], set[str]]:
    """(commit subjects newest first, files in the head tree) of aidlc/<task_id>."""
    with port_forward("svc/git-server", 58181, 8080) as base, tempfile.TemporaryDirectory() as d:
        for _ in range(20):
            if subprocess.run(["git", "clone", "-q", "--branch", f"aidlc/{task_id}", f"{base}/demo.git", d], capture_output=True).returncode == 0:
                log = subprocess.run(["git", "log", "--format=%s"], cwd=d, capture_output=True, text=True).stdout.splitlines()
                files = set(subprocess.run(["git", "ls-files"], cwd=d, capture_output=True, text=True).stdout.split())
                return log, files
            time.sleep(0.5)
    return [], set()


def events_of(task_id: str, stop_when, timeout_s: float = 240) -> list[tuple[str, dict, float]]:
    """(event, data, seconds since connect) from the task's SSE stream until stop_when(event, data)."""
    seen = []
    t0 = time.time()
    with httpx.stream("GET", f"{API}/v1/tasks/{task_id}/events", headers=HEADERS, timeout=httpx.Timeout(10, read=timeout_s)) as s:
        event = None
        for line in s.iter_lines():
            if line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:") and event:
                data = json.loads(line[5:])
                seen.append((event, data, time.time() - t0))
                if stop_when(event, data):
                    return seen
    return seen


# --------------------------------------------------------------------------- scenarios


def s_fanout() -> None:
    """5 batch tasks, tenant quota 4: all succeed, never more than 4 live sandboxes, one branch commit each."""
    keys = [f"unit-{i}" for i in range(5)]
    peak = {"live": 0}
    stop = threading.Event()

    def watch() -> None:
        while not stop.is_set():
            live = psql("SELECT count(*) FROM attempt WHERE sandbox_id IS NOT NULL AND outcome IS NULL")
            peak["live"] = max(peak["live"], int(live[0]))
            time.sleep(0.5)

    threading.Thread(target=watch, daemon=True).start()
    t0 = time.time()
    r = post_run([task(k, sleep_s=8) for k in keys])
    check(r.status_code == 201, "fanout: POST /v1/runs -> 201", r.text[:200])
    ids = [t["id"] for t in r.json()["tasks"]]
    views = wait_tasks(ids, 420)
    stop.set()
    check(all(v["state"] == "succeeded" for v in views.values()), "fanout: all 5 tasks succeeded",
          {v["key"]: (v["state"], v["reason"]) for v in views.values()})
    check(0 < peak["live"] <= QUOTA, f"fanout: peak live sandboxes {peak['live']} within tenant quota {QUOTA}")
    sample = next(iter(views.values()))
    log, files = branch_log(sample["id"])
    check(log[:1] == [f"aidlc: {sample['key']} (turn 1)"], "fanout: branch head is the turn 1 checkpoint", log[:2])
    check(any(f.startswith("src/aidlc_") for f in files), "fanout: published branch contains the agent's code", sorted(files)[:5])
    check(all(v["attempt"] == 1 for v in views.values()), "fanout: each task ran exactly one attempt")
    check(no_sandboxes(ids), "fanout: sandboxes deleted after the session closed")
    started = psql("SELECT extract(epoch from (r.runner_started_at - t.created_at)) FROM attempt r JOIN task t ON t.id = r.task_id "
                   f"WHERE t.id IN ({','.join(repr(i) for i in ids)}) ORDER BY 1")
    secs = [float(s) for s in started]
    print(f"INFO  fanout: task created -> runner started, s: {[round(s, 2) for s in secs]} (POST took {time.time() - t0:.0f}s total)")


def s_latency() -> None:
    """Warm-pool start: POST -> first runner event and -> turn.started, measured on the SSE stream, 5 serial tasks."""
    to_runner, to_turn = [], []
    for i in range(5):
        r = post_run([task(f"lat-{i}", sleep_s=0)])
        tid = r.json()["tasks"][0]["id"]
        t_post = time.time()
        seen = events_of(tid, lambda e, d: e == "turn.started", timeout_s=120)
        first_runner = next((t for e, _, t in seen if e == "runner.started"), None)
        turn = next((t for e, _, t in seen if e == "turn.started"), None)
        if first_runner is not None and turn is not None:
            lag = time.time() - t_post - seen[-1][2]
            to_runner.append(first_runner + lag)
            to_turn.append(turn + lag)
        wait_tasks([tid], 120)
        time.sleep(4)  # let the pool refill so each sample measures a warm claim
    ok = len(to_turn) == 5
    check(ok, "latency: 5 warm starts measured", len(to_turn))
    if ok:
        print(f"INFO  latency: POST -> runner.started  p50 {statistics.median(to_runner):.2f}s  max {max(to_runner):.2f}s")
        print(f"INFO  latency: POST -> turn.started    p50 {statistics.median(to_turn):.2f}s  max {max(to_turn):.2f}s")
        check(statistics.median(to_turn) < 10, "latency: median POST -> agent turn started under 10 s")


def s_idempotency() -> None:
    key = f"e2e-idem-{uuid.uuid4().hex[:8]}"
    body = [task("idem")]
    a, b = post_run(body, key), post_run(body, key)
    check(a.status_code == 201 and b.status_code == 200, "idempotency: first 201, replay 200", (a.status_code, b.status_code))
    check(a.json()["id"] == b.json()["id"], "idempotency: replay returns the same run id")
    c = post_run([task("idem", sleep_s=3)], key)
    check(c.status_code == 422, "idempotency: same key with a different body -> 422", c.status_code)
    tid = a.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 300)[tid]
    check(v["state"] == "succeeded" and v["attempt"] == 1, "idempotency: the one task ran once and succeeded", (v["state"], v["attempt"]))


async def ws_connect(url: str, ticket: str):
    ws = await websockets.connect(url)
    await ws.send(json.dumps({"type": "auth", "ticket": ticket}))
    return ws


async def read_until(ws, needle: str, timeout: float = 15) -> str:
    buf = ""
    async with asyncio.timeout(timeout):
        async for frame in ws:
            if isinstance(frame, bytes) and frame[:1] in (b"\x01", b"\x02", b"\x03"):
                buf += (frame[9:] if frame[:1] == b"\x03" else frame[1:]).decode(errors="replace")
            if needle in buf:
                return buf
    return buf


async def close_code(ws, timeout: float = 10) -> int | None:
    with contextlib.suppress(TimeoutError, websockets.ConnectionClosed):
        async with asyncio.timeout(timeout):
            async for _ in ws:
                pass
    return ws.close_code


async def _terminal_checks(task_id: str, url: str) -> None:

    def ticket(mode: str, takeover: bool = False) -> str:
        r = httpx.post(f"{API}/v1/tasks/{task_id}/terminal", headers={**HEADERS, "X-Actor": f"{mode}-person"},
                       json={"mode": mode, "takeover": takeover}, timeout=10)
        assert r.status_code == 201, r.text
        return r.json()["ticket"]

    async def connect(t: str):
        return await ws_connect(url, t)

    ctl_ticket = ticket("control")
    ctl = await connect(ctl_ticket)
    viewer = await connect(ticket("view"))
    await ctl.send(json.dumps({"type": "stdin", "data": "echo typed-by-human > HUMAN.md && echo marker-$((6*7))\n"}))
    got_ctl = await read_until(ctl, "marker-42")
    got_view = await read_until(viewer, "marker-42")
    check("marker-42" in got_ctl, "terminal: controller's command ran in the sandbox shell")
    check("marker-42" in got_view, "terminal: viewer sees the controller's output")
    await viewer.send(json.dumps({"type": "stdin", "data": "echo viewer-should-not-run-$((1+1))\n"}))
    await asyncio.sleep(2)
    await ctl.send(json.dumps({"type": "stdin", "data": "echo check-$((2+3))\n"}))
    after = await read_until(ctl, "check-5")
    check("viewer-should-not-run-2" not in after, "terminal: viewer input is dropped")
    reused = await connect(ctl_ticket)
    check(await close_code(reused) == 4401, "terminal: a used ticket is refused (4401)")
    second = await connect(ticket("control"))
    check(await close_code(second) == 4409, "terminal: a second controller is refused while the lease is held (4409)")
    taker = await connect(ticket("control", takeover=True))
    check(await close_code(ctl) == 4410, "terminal: takeover evicts the first controller (4410)")
    await taker.send(json.dumps({"type": "stdin", "data": "echo taken-$((3*3))\n"}))
    check("taken-9" in await read_until(taker, "taken-9"), "terminal: the new controller has the same shell")
    await taker.send(json.dumps({"type": "stdin", "data": "echo keys-$(env | grep -c -E 'OPEN.SANDBOX|API_KEY|AIDLC_GRANT|sk-ant')-$((40+2))\n"}))
    env_dump = await read_until(taker, "-42")
    check("keys-0-42" in env_dump, "terminal: no grant, provider or OpenSandbox key in the shell env", env_dump[-120:])
    for ws in (taker, viewer):
        await ws.close()
    await asyncio.sleep(1)
    actions = psql(f"SELECT action FROM terminal_audit WHERE task_id = '{task_id}' ORDER BY id")
    check({"attached", "denied", "took_over", "evicted", "detached"} <= set(actions), "terminal: attach, deny, takeover, evict and detach audited",
          actions)
    stored = psql(f"SELECT count(*) FROM terminal_audit WHERE task_id = '{task_id}' AND detail::text LIKE '%typed-by-human%'")
    check(stored == ["0"], "terminal: audit holds byte counts, never keystrokes")


def s_interactive() -> None:
    """Start a session, follow it live, send a follow-up, use the terminal, close: one commit per checkpoint."""
    r = post_run([task("session", interactive=True, idle_timeout_s=600)])
    tid = r.json()["tasks"][0]["id"]
    seen = events_of(tid, lambda e, d: e == "state" and d["state"] == "idle", timeout_s=180)
    kinds = [e for e, _, _ in seen]
    check(kinds[:1] == ["state"], "interactive: stream starts with a state snapshot")
    check({"runner.started", "repo.cloned", "turn.started", "agent.message", "agent.tool_use", "verify.finished", "turn.finished"} <= set(kinds),
          "interactive: live progress events for turn 1", sorted(set(kinds)))
    v = get_task(tid)
    check(v["state"] == "idle" and v["caps"] == {"follow_up": True, "terminal": True}, "interactive: idle after turn 1, follow-up and terminal offered",
          (v["state"], v["caps"]))
    t0 = time.time()
    fu = follow_up(tid, "Also add a refunds helper.")
    check(fu.status_code == 202 and fu.json()["turn_no"] == 2, "interactive: follow-up accepted as turn 2", fu.text[:200])
    seen2 = events_of(tid, lambda e, d: e == "turn.started" and d.get("turn_no") == 2, timeout_s=60)
    started = next((t for e, d, t in seen2 if e == "turn.started" and d.get("turn_no") == 2), None)
    if check(started is not None, "interactive: turn 2 started"):
        print(f"INFO  interactive: follow-up POST -> turn.started {time.time() - t0 - (seen2[-1][2] - started):.2f}s")
    v = wait_tasks([tid], 120, until=lambda t: t["state"] == "idle" and len(t["turns"]) == 2 and t["turns"][1]["state"] == "succeeded")[tid]
    check([t["state"] for t in v["turns"]] == ["succeeded", "succeeded"], "interactive: both turns succeeded", v["turns"])
    with attach_url() as url:
        asyncio.run(_terminal_checks(tid, url))
    close = httpx.post(f"{API}/v1/tasks/{tid}/close", headers=HEADERS, timeout=10)
    check(close.status_code == 202, "interactive: close -> 202")
    v = wait_tasks([tid], 120)[tid]
    check(v["state"] == "succeeded" and v["reason"] == "closed: user", "interactive: session closes succeeded", (v["state"], v["reason"]))
    log, files = branch_log(tid)
    check(log[:3] == ["aidlc: session (final)", "aidlc: session (turn 2)", "aidlc: session (turn 1)"], "interactive: one commit per checkpoint", log[:4])
    check("HUMAN.md" in files, "interactive: the person's terminal edit is in the final commit")
    late = follow_up(tid, "too late")
    check(late.status_code == 409, "interactive: follow-up after close -> 409", late.status_code)


def s_interrupt() -> None:
    r = post_run([task("interrupt", "[stub:hang] spin", interactive=True)])
    tid = r.json()["tasks"][0]["id"]
    wait_tasks([tid], 120, until=lambda t: t["turns"] and t["turns"][0]["state"] == "running")
    follow_up(tid, "Stop that and write the module instead.", interrupt=True)
    v = wait_tasks([tid], 120, until=lambda t: len(t["turns"]) == 2 and t["turns"][1]["state"] in {"succeeded", "agent_failed", "infra"})[tid]
    check([t["state"] for t in v["turns"]] == ["interrupted", "succeeded"], "interrupt: turn 1 interrupted, turn 2 ran next", v["turns"])
    httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)


def s_cancel() -> None:
    r = post_run([task("cancel-me", "[stub:hang] spin", interactive=True)])
    tid = r.json()["tasks"][0]["id"]
    wait_tasks([tid], 120, until=lambda t: t["state"] == "working")
    c = httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)
    check(c.status_code == 202, "cancel: working session -> 202", c.status_code)
    v = wait_tasks([tid], 60)[tid]
    check(v["state"] == "cancelled" and v["branch"] is None, "cancel: ends cancelled, nothing published", (v["state"], v["branch"]))
    check(no_sandboxes([tid]), "cancel: sandbox deleted")
    again = httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)
    check(again.status_code == 200 and again.json()["state"] == "cancelled", "cancel: cancelling a terminal task is a no-op")


def s_timeout() -> None:
    r = post_run([task("slowpoke", "[stub:hang] spin", turn_timeout_s=30)])
    tid = r.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 180)[tid]
    check(v["state"] == "timed_out", "timeout: a hanging batch turn with turn_timeout_s=30 ends timed_out", (v["state"], v["reason"]))


def s_failures() -> None:
    r = post_run([task("agent-fails", "[stub:fail] go"), task("infra-flaky", "[stub:infra] go")])
    ids = {t["key"]: t["id"] for t in r.json()["tasks"]}
    views = wait_tasks(list(ids.values()), 300)
    fail, infra = views[ids["agent-fails"]], views[ids["infra-flaky"]]
    check(fail["state"] == "failed" and fail["attempt"] == 1 and fail["branch"] is None, "failures: agent failure is terminal, unpublished",
          (fail["state"], fail["attempt"], fail["reason"]))
    check(infra["state"] == "failed" and infra["attempt"] == 2, "failures: infra failure retried once in a new sandbox, then failed",
          (infra["state"], infra["attempt"], infra["reason"]))


def s_crash() -> None:
    """Kill the reconciler mid-run; every task still converges, with no duplicate sandboxes."""
    r = post_run([task(f"crash-{i}", sleep_s=10) for i in range(3)])
    ids = [t["id"] for t in r.json()["tasks"]]
    wait_tasks(ids, 120, until=lambda t: t["state"] in {"working", *TERMINAL})
    kubectl("-n", "aidlc-system", "delete", "pod", "-l", "app=dispatch-reconciler", "--wait=false")
    views = wait_tasks(ids, 300)
    check(all(v["state"] == "succeeded" for v in views.values()), "crash: all tasks succeeded across a reconciler restart",
          {v["key"]: v["state"] for v in views.values()})
    check(all(v["attempt"] == 1 for v in views.values()), "crash: no task needed a second sandbox")


def s_lost() -> None:
    """Delete the sandbox under a running session: attempt 2 resumes from the published head."""
    r = post_run([task("lost", interactive=True, idle_timeout_s=600)])
    tid = r.json()["tasks"][0]["id"]
    wait_tasks([tid], 120, until=lambda t: t["state"] == "idle")
    follow_up(tid, "[stub:hang] keep going")
    wait_tasks([tid], 60, until=lambda t: len(t["turns"]) == 2 and t["turns"][1]["state"] == "running")
    [box] = sandboxes_for(tid)
    with port_forward("svc/opensandbox-server", 58191, 80, ns="opensandbox-system") as base:
        httpx.delete(f"{base}/v1/sandboxes/{box['id']}", headers={"OPEN-SANDBOX-API-KEY": OS_KEY}, timeout=10)
    v = wait_tasks([tid], 120, until=lambda t: t["attempt"] == 2 and t["turns"][1]["state"] == "running")[tid]
    check(v["attempt"] == 2 and v["turns"][0]["state"] == "succeeded", "lost: a new sandbox took over, turn 1 kept", (v["attempt"], v["turns"]))
    check(v["branch"] is not None, "lost: turn 1 was published before the retry")
    httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)


def s_agents() -> None:
    """The real Claude Code, Copilot and Codex CLIs run in the sandbox against the gateway's canned answers."""
    r = post_run([task(f"real-{a.replace('_', '-')}", "Reply with one short sentence.", agent=a) for a in ("claude_code", "copilot", "codex")])
    check(r.status_code == 201, "agents: claude_code, copilot and codex accepted", r.text[:300])
    if r.status_code != 201:
        return
    ids = {t["key"]: t["id"] for t in r.json()["tasks"]}
    views = wait_tasks(list(ids.values()), 300)
    for key, tid in ids.items():
        v = views[tid]
        check(v["state"] == "succeeded" and v["turns"][0]["state"] == "succeeded", f"agents: {key} CLI finished a turn in the sandbox",
              (v["state"], v["reason"], v["turns"]))
        msgs = psql(f"SELECT count(*) FROM event WHERE task_id = '{tid}' AND type = 'agent.message'")
        check(msgs != ["0"], f"agents: {key} streamed its messages", msgs)


def s_kiro_gate() -> None:
    r = post_run([task("needs-kiro", agent="kiro")])
    check(r.status_code == 422 and "kiro" in r.text, "kiro gate: no tenant opt-in and no key -> 422", (r.status_code, r.text[:200]))


def s_gateway_idle() -> None:
    deadline = time.time() + 240
    replicas = lambda: int(kubectl("-n", "aidlc-system", "get", "deploy", "llm-gateway", "-o", "jsonpath={.spec.replicas}") or 0)  # noqa: E731
    while time.time() < deadline and replicas() != 0:
        time.sleep(5)
    check(replicas() == 0, "keda: llm-gateway scaled back to 0 when no session is live")


# --------------------------------------------------------------------------- subscriptions (the stub profiles)

OWNER = f"dev-{uuid.uuid4().hex[:6]}"  # a fresh person per suite run, so the seat starts empty
MATE = "teammate"
CLAUDE_FAKE = "sk-ant-oat-FAKE-1234"  # the in-session (Claude-shaped) sign-in; must reach nothing of ours
ENROLL_FAKE = "stub-rt-FAKE-1234"  # the enrolled (Codex-shaped) sign-in; stored only sealed


def actor(who: str, admin: bool = False) -> dict:
    return {**HEADERS, "X-Actor": who, **({"X-Actor-Admin": "true"} if admin else {})}


def sub_task(key: str, instruction: str, in_session: bool = False, **limits) -> dict:
    return {"key": key, "repo": {"name": "demo", "base_ref": "main"}, "instruction": instruction, "interactive": True,
            "agent": {"kind": "stub", "auth": "subscription", "stub_sleep_s": 1, "stub_in_session": in_session},
            "limits": {"idle_timeout_s": 600, **limits}}


def post_sub(task_body: dict, who: str = OWNER) -> httpx.Response:
    return httpx.post(f"{API}/v1/runs", headers={**actor(who), "Idempotency-Key": uuid.uuid4().hex},
                      json={"labels": {"suite": "e2e"}, "tasks": [task_body]}, timeout=30)


def seat_card(who: str = OWNER) -> dict:
    cards = httpx.get(f"{API}/v1/subscriptions", headers=actor(who), timeout=10).json()["subscriptions"]
    return next(c for c in cards if c["agent"] == "stub")


def seat_audit(who: str = OWNER) -> list[dict]:
    return httpx.get(f"{API}/v1/subscriptions/stub/audit", headers=actor(who), timeout=10).json()["audit"]


def owner_turn(task_id: str, text: str, who: str = OWNER) -> httpx.Response:
    return httpx.post(f"{API}/v1/tasks/{task_id}/turns", headers={**actor(who), "Idempotency-Key": uuid.uuid4().hex},
                      json={"instruction": text}, timeout=10)


def terminal_ticket(task_id: str, who: str = OWNER) -> httpx.Response:
    return httpx.post(f"{API}/v1/tasks/{task_id}/terminal", headers=actor(who), json={"mode": "control"}, timeout=10)


def at_terminal(task_id: str, line: str, marker: str, who: str = OWNER) -> str:
    """Types one line in the session terminal as `who` and returns the output up to `marker`."""
    async def go(url: str) -> str:
        ws = await ws_connect(url, terminal_ticket(task_id, who).json()["ticket"])
        try:
            await ws.send(json.dumps({"type": "stdin", "data": line + "\n"}))
            return await read_until(ws, marker, timeout=30)
        finally:
            await ws.close()

    with attach_url() as url:
        return asyncio.run(go(url))


def ensure_stub_seat() -> None:
    """A connected seat for the owner, for scenarios run on their own."""
    if seat_card()["state"] != "connected":
        s_sub_enroll()


def s_sub_enroll() -> None:
    """Admin enables the stub, the owner consents, enrolls at the terminal, and the seat is connected and sealed."""
    off = httpx.put(f"{API}/v1/admin/subscriptions/stub", headers=actor(OWNER), json={"enabled": True}, timeout=10)
    check(off.status_code == 403, "sub enroll: only a tenant admin switches a vendor on", off.status_code)
    on = httpx.put(f"{API}/v1/admin/subscriptions/stub", headers=actor("admin", admin=True), json={"enabled": True}, timeout=10)
    check(on.status_code == 200 and on.json()["enabled"], "sub enroll: admin enables the stub subscription", on.text[:200])
    early = httpx.post(f"{API}/v1/subscriptions/stub/enroll", headers={**actor(OWNER), "Idempotency-Key": uuid.uuid4().hex},
                       timeout=10)
    check(early.status_code == 409 and early.json().get("error") == "consent_required",
          "sub enroll: enrolling before consent is refused (409 consent_required)", (early.status_code, early.text[:120]))
    version = httpx.get(f"{API}/v1/subscriptions/stub/disclosure", headers=actor(OWNER), timeout=10).json()["version"]
    agreed = httpx.put(f"{API}/v1/subscriptions/stub/consent", headers=actor(OWNER), json={"version": version}, timeout=10)
    check(agreed.status_code == 200 and agreed.json()["consented"], "sub enroll: owner consents to the disclosure", agreed.text[:200])
    r = httpx.post(f"{API}/v1/subscriptions/stub/enroll", headers={**actor(OWNER), "Idempotency-Key": uuid.uuid4().hex}, timeout=10)
    check(r.status_code == 201, "sub enroll: enrollment session created", r.text[:200])
    tid = r.json()["id"]
    v = wait_tasks([tid], 180, until=lambda t: t["state"] in {"awaiting_credential", *TERMINAL})[tid]
    check(v["state"] == "awaiting_credential", "sub enroll: the session waits for the owner's sign-in", (v["state"], v["reason"]))
    shell = at_terminal(tid, "echo home=$HOME claude=$CLAUDE_CONFIG_DIR codex=$CODEX_HOME proxy=${HTTPS_PROXY:-none}-$((6*7))",
                        "-42")
    check("home=/workspace/home claude=/workspace/home/.claude codex=/workspace/home/.codex proxy=none-42" in shell,
          "sub enroll: the terminal shell has the runner's HOME and CLI dirs, and the stub pool has no proxy", shell[-160:])
    out = at_terminal(tid, f"echo {ENROLL_FAKE} | aidlc-stub-login --enroll && echo enrolled-$((40+2))", "enrolled-42")
    check("enrolled-42" in out, "sub enroll: aidlc-stub-login --enroll ran at the terminal", out[-160:])
    v = wait_tasks([tid], 120)[tid]
    check(v["state"] == "succeeded", "sub enroll: the enrollment ends itself once the broker sealed the capture", (v["state"], v["reason"]))
    card = seat_card()
    check(card["state"] == "connected" and card["generation"] >= 1, "sub enroll: GET /v1/subscriptions shows the seat connected",
          (card["state"], card["generation"]))
    check("enrolled" in [a["action"] for a in seat_audit()], "sub enroll: the broker audited the enrollment",
          [a["action"] for a in seat_audit()])
    sealed = psql(f"SELECT state, sealed IS NOT NULL FROM seat_credential WHERE owner = '{OWNER}' AND agent = 'stub'")
    check(sealed == ["connected|t"], "sub enroll: the credential is stored sealed", sealed)


def s_sub_work() -> None:
    """A work session on the sealed stub: checkout, a rotation checked in, a limit waited out, a 401 signed in again."""
    ensure_stub_seat()
    gen0 = seat_card()["generation"]
    r = post_sub(sub_task("sub-work", "[stub:rotate] write the module"))
    check(r.status_code == 201, "sub work: POST /v1/runs on the owner's subscription -> 201", r.text[:200])
    tid = r.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 180, until=lambda t: t["state"] in {"idle", *TERMINAL})[tid]
    check(v["state"] == "idle" and v["turns"][0]["state"] == "succeeded", "sub work: turn 1 ran on the checked-out seat",
          (v["state"], v["reason"], v["turns"]))
    deadline = time.time() + 30
    while time.time() < deadline and seat_card()["generation"] <= gen0:
        time.sleep(1)
    actions = [a["action"] for a in seat_audit()]
    check("checked_out" in actions, "sub work: the broker audited the checkout", actions)
    check(seat_card()["generation"] > gen0 and "checked_in" in actions,
          "sub work: [stub:rotate] was checked in and the generation went up", (gen0, seat_card()["generation"], actions))

    owner_only(tid)

    owner_turn(tid, "[stub:limit] spend the plan")
    v = wait_tasks([tid], 120, until=lambda t: len(t["turns"]) == 2 and t["turns"][1]["state"] in {"succeeded", "agent_failed", "infra"})[tid]
    tries = psql(f"SELECT tries FROM turn_run WHERE task_id = '{tid}' AND turn_no = 2")
    blocked = psql(f"SELECT count(*) FROM event WHERE task_id = '{tid}' AND type = 'turn.finished' AND data->>'status' = 'blocked'")
    check(v["turns"][1]["state"] == "succeeded" and blocked != ["0"] and tries and int(tries[0]) >= 2,
          "sub work: [stub:limit] blocked turn 2, which re-ran after resets_at and succeeded", (v["turns"][1], blocked, tries))
    check(v["attempt"] == 1, "sub work: the limit cost no new attempt", v["attempt"])

    owner_turn(tid, "[stub:401] the vendor refuses the sign-in")
    v = wait_tasks([tid], 120, until=lambda t: (t.get("blocker") or {}).get("kind") == "credential_expired")[tid]
    check((v.get("blocker") or {}).get("kind") == "credential_expired", "sub work: [stub:401] blocks turn 3 credential_expired",
          (v["state"], v.get("blocker")))
    deadline = time.time() + 30
    while time.time() < deadline and seat_card()["state"] != "expired":
        time.sleep(1)
    check(seat_card()["state"] == "expired", "sub work: the seat shows expired", seat_card()["state"])
    out = at_terminal(tid, "echo stub-rt-FAKE-5678 | aidlc-stub-login --enroll && echo again-$((40+2))", "again-42")
    check("again-42" in out, "sub work: the owner signs in again at the session terminal", out[-120:])
    deadline = time.time() + 60
    while time.time() < deadline and seat_card()["state"] != "connected":
        time.sleep(1)
    check(seat_card()["state"] == "connected", "sub work: the new sign-in is checked in and the seat reconnects", seat_card()["state"])
    resumed = httpx.post(f"{API}/v1/tasks/{tid}/resume", headers=actor(OWNER), timeout=10)
    check(resumed.status_code == 202, "sub work: the owner's resume is accepted", (resumed.status_code, resumed.text[:120]))
    v = wait_tasks([tid], 120, until=lambda t: len(t["turns"]) == 3 and t["turns"][2]["state"] in {"succeeded", "agent_failed", "infra"})[tid]
    check(v["turns"][2]["state"] == "succeeded" and v["attempt"] == 1, "sub work: turn 3 re-ran after resume, same attempt",
          (v["turns"][2], v["attempt"]))
    httpx.post(f"{API}/v1/tasks/{tid}/close", headers=actor(OWNER), timeout=10)
    v = wait_tasks([tid], 120)[tid]
    check(v["state"] == "succeeded", "sub work: the owner closes the session", (v["state"], v["reason"]))


def owner_only(tid: str) -> None:
    """A teammate reads the task but cannot drive it, resume it or open its terminal; attach refuses a ticket in their name."""
    check(httpx.get(f"{API}/v1/tasks/{tid}", headers=actor(MATE), timeout=10).status_code == 200,
          "sub owner: a teammate may read the task")
    turn = owner_turn(tid, "do something else", who=MATE)
    check(turn.status_code == 403, "sub owner: a teammate's turn -> 403", (turn.status_code, turn.text[:120]))
    resume = httpx.post(f"{API}/v1/tasks/{tid}/resume", headers=actor(MATE), timeout=10)
    check(resume.status_code == 403, "sub owner: a teammate's resume -> 403", resume.status_code)
    ticket = terminal_ticket(tid, who=MATE)
    check(ticket.status_code == 403, "sub owner: a teammate's terminal ticket -> 403", ticket.status_code)
    # A ticket naming the teammate, written past the API as a stolen or forged one would be: attach re-runs authorize.
    planted = uuid.uuid4().hex
    digest = hashlib.sha256(planted.encode()).hexdigest()
    psql(f"INSERT INTO attach_ticket (ticket_sha256, task_id, tenant_id, actor, mode, expires_at) "
         f"VALUES ('{digest}', '{tid}', 'demo', '{MATE}', 'control', now() + interval '60 seconds') RETURNING 1")

    async def redeem(url: str) -> int | None:
        return await close_code(await ws_connect(url, planted))

    with attach_url() as url:
        code = asyncio.run(redeem(url))
    check(code == 4403, "sub owner: attach refuses at redeem a ticket naming a teammate (4403)", code)
    denied = psql(f"SELECT count(*) FROM terminal_audit WHERE task_id = '{tid}' AND actor = '{MATE}' AND action = 'denied'")
    check(denied != ["0"], "sub owner: the refused redeem is audited", denied)


def s_sub_in_session() -> None:
    """The Claude-shaped stub in the anthropic pool: it waits for the owner's terminal sign-in, which reaches nothing of ours."""
    ensure_stub_seat()
    r = post_sub(sub_task("sub-claude", "write the module", in_session=True))
    check(r.status_code == 201, "sub in-session: POST /v1/runs -> 201", r.text[:200])
    tid = r.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 180, until=lambda t: t["state"] in {"awaiting_credential", *TERMINAL})[tid]
    check(v["state"] == "awaiting_credential" and v["turns"][0]["state"] == "pending",
          "sub in-session: turn 1 waits awaiting_credential", (v["state"], v["turns"]))
    time.sleep(5)
    check(get_task(tid)["state"] == "awaiting_credential", "sub in-session: still waiting while nobody signs in")
    probe = ("python3 -c \"import socket; socket.create_connection(('credential-broker.aidlc-system', 8083), 3)\" "
             "2>/dev/null && echo broker-open-$((40+2)) || echo broker-closed-$((40+2)); echo proxy=$HTTPS_PROXY-$((7*7))")
    shell = at_terminal(tid, probe, "-49")
    check("broker-closed-42" in shell, "sub in-session: from inside its sandbox the broker is unreachable", shell[-200:])
    check("proxy=http://egress-proxy.aidlc-system:3129-49" in shell, "sub in-session: it runs in the anthropic pool (proxy :3129)",
          shell[-200:])
    out = at_terminal(tid, f"echo {CLAUDE_FAKE} | aidlc-stub-login && echo signed-$((40+2))", "signed-42")
    check("signed-42" in out, "sub in-session: the owner signs in at the terminal", out[-120:])
    v = wait_tasks([tid], 120, until=lambda t: t["turns"][0]["state"] in {"succeeded", "agent_failed", "infra"})[tid]
    check(v["turns"][0]["state"] == "succeeded", "sub in-session: the turn runs once the owner signed in", v["turns"])
    httpx.post(f"{API}/v1/tasks/{tid}/close", headers=actor(OWNER), timeout=10)
    v = wait_tasks([tid], 120)[tid]
    check(v["state"] == "succeeded", "sub in-session: the session closes", (v["state"], v["reason"]))
    leaks(tid)


def leaks(tid: str) -> None:
    """The fake sign-ins appear in no event, report, patch, log or database dump. The owner's id is the positive control."""
    dump = kubectl("-n", "aidlc-system", "exec", "deploy/postgres", "--", "pg_dump", "-U", "postgres", "aidlc")
    logs = ""
    for app in ("dispatch-api", "dispatch-reconciler", "dispatch-attach", "credential-broker", "llm-gateway", "egress-proxy"):
        with contextlib.suppress(subprocess.CalledProcessError):
            logs += kubectl("-n", "aidlc-system", "logs", "-l", f"app={app}", "--tail=-1", "--prefix")
    patch = httpx.get(f"{API}/v1/tasks/{tid}/patch", headers=HEADERS, timeout=10).text
    events = "\n".join(psql(f"SELECT data::text FROM event WHERE task_id = '{tid}'"))
    check(OWNER in dump and "credential-broker" in logs and events, "sub leaks: the dump, logs and events were read (positive control)")
    for name, text in (("events", events), ("patch", patch), ("pg_dump", dump), ("kubectl logs", logs)):
        check("sk-ant-oat-FAKE" not in text, f"sub leaks: sk-ant-oat-FAKE appears in no {name}")
        check("stub-rt-FAKE" not in text, f"sub leaks: the enrolled stub-rt-FAKE appears in no {name}")
    print(f"INFO  sub leaks: grep -c sk-ant-oat-FAKE  pg_dump={dump.count('sk-ant-oat-FAKE')} logs={logs.count('sk-ant-oat-FAKE')} "
          f"events={events.count('sk-ant-oat-FAKE')} patch={patch.count('sk-ant-oat-FAKE')} "
          f"(pg_dump {len(dump)} bytes, logs {len(logs)} bytes)")


def s_sub_revoke() -> None:
    """Revoking during a live session cancels it and shreds the sealed row; the next checkout is refused 409."""
    ensure_stub_seat()
    r = post_sub(sub_task("sub-revoke", "write the module"))
    tid = r.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 180, until=lambda t: t["state"] in {"idle", *TERMINAL})[tid]
    check(v["state"] == "idle", "sub revoke: a live session on the seat", (v["state"], v["reason"]))
    gone = httpx.delete(f"{API}/v1/subscriptions/stub", headers=actor(OWNER), timeout=10)
    check(gone.status_code == 202 and gone.json()["cancelled"] >= 1 and gone.json()["shredded"],
          "sub revoke: DELETE /v1/subscriptions/stub shreds and cancels the live session", gone.text[:200])
    v = wait_tasks([tid], 120)[tid]
    check(v["state"] == "cancelled", "sub revoke: the live session ends cancelled", (v["state"], v["reason"]))
    row = psql(f"SELECT state, sealed IS NULL, wrapped_dek IS NULL FROM seat_credential WHERE owner = '{OWNER}' AND agent = 'stub'")
    check(row == ["revoked|t|t"], "sub revoke: the sealed row is shredded", row)
    check(no_sandboxes([tid]), "sub revoke: its sandbox is deleted")
    r = post_sub(sub_task("sub-after-revoke", "write the module"))
    check(r.status_code == 409 and r.json().get("error") == "seat_not_connected",
          "sub revoke: the next work session is refused at the API (409 seat_not_connected)", (r.status_code, r.text[:120]))
    # The broker's own refusal: a work grant, signed with the cluster's grant key, for a live attempt on the revoked
    # seat. The only live attempt a revoked seat can have is an enrollment (the API refuses work), so name that one.
    e = httpx.post(f"{API}/v1/subscriptions/stub/enroll", headers={**actor(OWNER), "Idempotency-Key": uuid.uuid4().hex}, timeout=10)
    eid = e.json()["id"]
    wait_tasks([eid], 180, until=lambda t: t["state"] in {"awaiting_credential", *TERMINAL})
    [bound] = psql(f"SELECT attempt_no || '|' || sandbox_id FROM attempt WHERE task_id = '{eid}' AND outcome IS NULL")
    attempt_no, sandbox_id = bound.split("|")
    grant = sign(AttemptGrant(task_id=eid, attempt_no=int(attempt_no), sandbox_id=sandbox_id, tenant="demo", owner=OWNER,
                              agent="stub", auth="subscription", purpose="work", storage="sealed", max_budget_usd=5,
                              exp=int(time.time()) + 300), (ROOT / ".local" / "grant-signing.pem").read_bytes())
    with broker_url() as base:
        out = httpx.post(f"{base}/v1/seat/checkout", headers={"Authorization": f"Bearer {grant}"},
                         verify=str(ROOT / ".local" / "broker-ca.pem"), timeout=10)
    check(out.status_code == 409 and out.json() == {"error": "seat_revoked"},
          "sub revoke: the next checkout of the revoked seat is 409 seat_revoked at the broker", (out.status_code, out.text[:120]))
    audited = [a for a in seat_audit() if a["task_id"] == eid and a["detail"].get("code") == "seat_revoked"]
    check(bool(audited), "sub revoke: the refused checkout is audited denied", audited)
    httpx.post(f"{API}/v1/tasks/{eid}/cancel", headers=actor(OWNER), timeout=10)
    check(wait_tasks([eid], 60)[eid]["state"] == "cancelled", "sub revoke: the owner cancels the enrollment")


@contextlib.contextmanager
def broker_url():
    """The browser's door to credential-broker on kind: a port-forward (production puts an ingress there)."""
    pf = subprocess.Popen(["kubectl", "-n", "aidlc-system", "port-forward", "svc/credential-broker", "58184:8083"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            with contextlib.suppress(httpx.HTTPError, OSError):
                httpx.get("https://localhost:58184/healthz", verify=False, timeout=1)
                break
            time.sleep(0.2)
        yield "https://localhost:58184"
    finally:
        pf.terminate()


def s_broker_tls() -> None:
    """The browser's deposit door: credential-broker serves TLS from the CA up.sh made (on kind, via a port-forward)."""
    ca = str(ROOT / ".local" / "broker-ca.pem")
    with broker_url() as base:
        ok = httpx.get(f"{base}/healthz", verify=ca, timeout=5)
        check(ok.status_code == 200, "broker: serves TLS verified against the up.sh CA", ok.status_code)
        bad = httpx.post(f"{base}/v1/deposit", verify=ca, json={"ticket": "nope", "value": "x"}, timeout=5)
        check(bad.status_code == 401, "broker: an unknown deposit ticket -> 401", bad.status_code)


SCENARIOS = {
    "fanout": s_fanout, "latency": s_latency, "idempotency": s_idempotency, "interactive": s_interactive,
    "interrupt": s_interrupt, "cancel": s_cancel, "timeout": s_timeout, "failures": s_failures, "crash": s_crash,
    "lost": s_lost, "agents": s_agents, "kiro_gate": s_kiro_gate, "broker_tls": s_broker_tls, "sub_enroll": s_sub_enroll,
    "sub_work": s_sub_work, "sub_in_session": s_sub_in_session, "sub_revoke": s_sub_revoke, "gateway_idle": s_gateway_idle,
}

if __name__ == "__main__":
    for name in sys.argv[1:] or SCENARIOS:
        print(f"--- {name}", flush=True)
        try:
            SCENARIOS[name]()
        except Exception as exc:  # a crashed scenario is a failure, keep running the others
            check(False, f"{name}: scenario raised", repr(exc))
    print(f"\n{len(failures)} failed" if failures else "\nall checks passed")
    sys.exit(1 if failures else 0)
