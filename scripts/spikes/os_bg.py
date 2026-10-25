"""Does a background execd command started through the server proxy return at once and keep running?"""
import asyncio
import time
from pathlib import Path

import httpx

BASE = "http://localhost:18090/v1"
H = {"OPEN-SANDBOX-API-KEY": Path(".local/opensandbox-api-key").read_text().strip()}


async def main():
    async with httpx.AsyncClient(timeout=30) as http:
        sid = (await http.post(f"{BASE}/sandboxes", headers=H, json={"timeout": 300, "extensions": {"poolRef": "spike-gvisor"}})).json()["id"]
        proxy = f"{BASE}/sandboxes/{sid}/proxy/44772"
        body = {"command": "for i in 1 2 3 4 5 6; do date +%s >> /tmp/beat; sleep 2; done", "background": True,
                "envs": {"AIDLC_SECRET_PROBE": "only-in-this-process"}}
        for _ in range(100):
            t0 = time.perf_counter()
            r = await http.post(f"{proxy}/command", headers=H, json=body)
            if r.status_code == 200:
                break
            await asyncio.sleep(0.1)
        print("start returned in", round((time.perf_counter() - t0) * 1000), "ms:", r.text[:300].replace("\n", " | "))
        await asyncio.sleep(8)
        out = (await http.post(f"{proxy}/command", headers=H, json={"command": "wc -l < /tmp/beat; ps -eo pid,args | grep -c 'sleep 2'; cat /proc/*/environ 2>/dev/null | tr '\\0' '\\n' | grep -c AIDLC_SECRET_PROBE"})).text
        print("after 8s:", [l for l in out.splitlines() if "stdout" in l])
        await http.delete(f"{BASE}/sandboxes/{sid}", headers=H)


asyncio.run(main())
