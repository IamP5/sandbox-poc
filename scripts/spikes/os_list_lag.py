"""How long after create returns does list-by-metadata show the sandbox? And what does a list row look like?"""
import asyncio
import json
import time
import uuid
from pathlib import Path
from urllib.parse import quote

import httpx

BASE = "http://localhost:18090/v1"
H = {"OPEN-SANDBOX-API-KEY": Path(".local/opensandbox-api-key").read_text().strip()}


async def main():
    async with httpx.AsyncClient(timeout=60) as http:
        for _ in range(5):
            tag = uuid.uuid4().hex[:12]
            r = await http.post(f"{BASE}/sandboxes", headers=H, json={"timeout": 120, "metadata": {"aidlc.io/attempt": tag}, "extensions": {"poolRef": "spike-gvisor"}})
            sid, t0, polls = r.json()["id"], time.perf_counter(), 0
            q = quote(quote(f"aidlc.io/attempt={tag}", safe=""), safe="%")
            while True:
                polls += 1
                items = (await http.get(f"{BASE}/sandboxes?metadata={quote(f'aidlc.io/attempt={tag}', safe='')}", headers=H)).json().get("items", [])
                if any(i["id"] == sid for i in items):
                    break
            print(json.dumps({"lag_ms": round((time.perf_counter() - t0) * 1000), "polls": polls}))
            await http.delete(f"{BASE}/sandboxes/{sid}", headers=H)
        print(json.dumps(items[0])[:600])


asyncio.run(main())
