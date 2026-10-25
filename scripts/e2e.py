"""End-to-end checks of the session PoC against the live kind cluster (OpenSandbox warm pools, gVisor).

Run: uv run --with websockets python scripts/e2e.py [scenario ...]   (default: all)
Each scenario prints PASS/FAIL lines; the process exits non-zero if any check failed.
"""
from __future__ import annotations

import asyncio
import contextlib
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


async def _terminal_checks(task_id: str, url: str) -> None:

    def ticket(mode: str, takeover: bool = False) -> str:
        r = httpx.post(f"{API}/v1/tasks/{task_id}/terminal", headers={**HEADERS, "X-Actor": f"{mode}-person"},
                       json={"mode": mode, "takeover": takeover}, timeout=10)
        assert r.status_code == 201, r.text
        return r.json()["ticket"]

    async def connect(t: str):
        ws = await websockets.connect(url)
        await ws.send(json.dumps({"type": "auth", "ticket": t}))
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


SCENARIOS = {
    "fanout": s_fanout, "latency": s_latency, "idempotency": s_idempotency, "interactive": s_interactive,
    "interrupt": s_interrupt, "cancel": s_cancel, "timeout": s_timeout, "failures": s_failures, "crash": s_crash,
    "lost": s_lost, "agents": s_agents, "kiro_gate": s_kiro_gate, "gateway_idle": s_gateway_idle,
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
