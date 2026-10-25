"""Claim sandboxes from a warm Pool and time claim -> Running -> first exec. Prints one JSON line per sample."""
import asyncio
import json
import sys
import time
from pathlib import Path

import httpx

BASE = "http://localhost:18090/v1"
KEY = Path(".local/opensandbox-api-key").read_text().strip()
H = {"OPEN-SANDBOX-API-KEY": KEY}


async def sample(http: httpx.AsyncClient, pool: str) -> dict:
    t0 = time.perf_counter()
    r = await http.post(f"{BASE}/sandboxes", headers=H, json={
        "timeout": 600, "metadata": {"aidlc.io/spike": "1"}, "extensions": {"poolRef": pool}})
    if r.status_code >= 300:
        return {"error": r.status_code, "body": r.text[:300]}
    sid = r.json()["id"]
    t_created = time.perf_counter()
    while True:
        s = (await http.get(f"{BASE}/sandboxes/{sid}", headers=H)).json()
        state = s.get("status", {}).get("state")
        if state == "Running":
            break
        if state in ("Failed", "Terminated"):
            return {"id": sid, "error": state, "status": s.get("status")}
        await asyncio.sleep(0.05)
    t_running = time.perf_counter()
    proxy = f"{BASE}/sandboxes/{sid}/proxy/44772"
    out = ""
    while True:
        try:
            async with http.stream("POST", f"{proxy}/command", headers=H, json={"command": "id; uname -m; git --version", "timeout": 10000}) as resp:
                if resp.status_code == 200:
                    async for line in resp.aiter_lines():
                        if line.startswith("data:") or line.startswith("{"):
                            out += line + "\n"
                    break
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.05)
    t_exec = time.perf_counter()
    await http.delete(f"{BASE}/sandboxes/{sid}", headers=H)
    return {"id": sid, "create_ms": round((t_created - t0) * 1000), "running_ms": round((t_running - t0) * 1000),
            "first_exec_ms": round((t_exec - t0) * 1000), "out": out[-400:]}


async def main(pool: str, n: int, conc: int, gap: float):
    async with httpx.AsyncClient(timeout=60) as http:
        for i in range(0, n, conc):
            res = await asyncio.gather(*(sample(http, pool) for _ in range(min(conc, n - i))))
            for r in res:
                r.pop("out", None)
                print(json.dumps(r), flush=True)
            await asyncio.sleep(gap)


asyncio.run(main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else 1, float(sys.argv[4]) if len(sys.argv) > 4 else 0))
