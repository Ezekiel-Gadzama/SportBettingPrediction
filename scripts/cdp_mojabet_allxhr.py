"""Capture ALL XHR/fetch URLs (full, with query) on the Mojabet event page after reload."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
_id = [0]


def send(method, params=None):
    _id[0] += 1
    ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))


send("Network.enable")
send("Page.enable")
send("Page.reload", {"ignoreCache": False})
t0 = time.time()
ws.settimeout(1.0)
rows = []
while time.time() - t0 < 25:
    try:
        raw = ws.recv()
    except Exception:
        continue
    try:
        m = json.loads(raw)
    except Exception:
        continue
    if m.get("method") == "Network.requestWillBeSent":
        pr = m["params"]
        u = pr.get("request", {}).get("url", "")
        rt = pr.get("type", "")
        if rt in ("XHR", "Fetch") or "json" in u:
            rows.append((rt, u))
ws.close()

seen = list(dict.fromkeys(rows))
print("XHR/fetch/json requests:", len(seen))
for rt, u in seen[:80]:
    print(f"  [{rt}] {u[:260]}")
json.dump([list(x) for x in seen], open("logs/mojabet_event_allxhr.json", "w", encoding="utf-8"))
