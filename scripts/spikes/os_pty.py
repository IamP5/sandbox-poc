"""Open an execd PTY session through the OpenSandbox server proxy: one controller types, one viewer watches."""
import asyncio
import json
from pathlib import Path

import httpx
import websockets

BASE = "http://localhost:18090/v1"
H = {"OPEN-SANDBOX-API-KEY": Path(".local/opensandbox-api-key").read_text().strip()}


async def collect(ws, until: str, label: str, seen: list):
    buf = ""
    async for raw in ws:
        if isinstance(raw, bytes):
            kind = {1: "stdout", 2: "stderr", 3: "replay"}.get(raw[0], "?")
            data = (raw[9:] if raw[0] == 3 else raw[1:]).decode(errors="replace")
        else:
            frame = json.loads(raw)
            kind, data = frame.get("type"), frame.get("data") or frame.get("error") or ""
        seen.append((label, kind, data[:80]))
        buf += data
        if until in buf.replace("$(id -u)", ""):
            return


async def main():
    async with httpx.AsyncClient(timeout=30) as http:
        sid = (await http.post(f"{BASE}/sandboxes", headers=H, json={"timeout": 300, "extensions": {"poolRef": "spike-gvisor"}})).json()["id"]
        proxy = f"{BASE}/sandboxes/{sid}/proxy/44772"
        for _ in range(100):
            r = await http.post(f"{proxy}/pty", headers=H, json={"cwd": "/workspace"})
            if r.status_code == 200:
                break
            await asyncio.sleep(0.1)
        pty = r.json()["session_id"]
        ws_url = proxy.replace("http://", "ws://") + f"/pty/{pty}/ws"
        seen: list = []
        async with websockets.connect(ws_url, additional_headers=H) as ctl:
            async with websockets.connect(ws_url + "?mode=viewer", additional_headers=H) as viewer:
                await ctl.send(json.dumps({"type": "stdin", "data": "echo hello-from-$(id -u)\n"}))
                await asyncio.wait_for(asyncio.gather(collect(ctl, "hello-from-10001", "controller", seen), collect(viewer, "hello-from-10001", "viewer", seen)), 15)
                await viewer.send(json.dumps({"type": "stdin", "data": "echo viewer-typed\n"}))
                await asyncio.sleep(1)
        try:
            async with websockets.connect(ws_url, additional_headers=H) as c2, websockets.connect(ws_url, additional_headers=H) as c3:
                second = "second controller admitted"
        except websockets.InvalidStatus as exc:
            second = f"second controller refused: {exc.response.status_code}"
        await http.delete(f"{BASE}/sandboxes/{sid}", headers=H)
    for row in seen:
        print(row)
    print("viewer input echoed:", any("viewer-typed" in d and t == "stdout" for _, t, d in seen))
    print(second)


asyncio.run(main())
