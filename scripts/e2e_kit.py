"""What every e2e scenario shares: the cluster's coordinates, the PASS/FAIL ledger (check), and small clients for the
API, kubectl, psql, port-forwards and the terminal socket. scripts/e2e.py runs the scenarios."""
from __future__ import annotations

import asyncio
import contextlib
import json
import subprocess
import tempfile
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


def actor(who: str, admin: bool = False) -> dict:
    return {**HEADERS, "X-Actor": who, **({"X-Actor-Admin": "true"} if admin else {})}
