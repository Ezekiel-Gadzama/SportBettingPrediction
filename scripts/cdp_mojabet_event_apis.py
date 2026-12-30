"""Capture FULL apg request URLs on the Mojabet event page (after reload)."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
print("tab:", p.get("url", "")[:140])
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
seen = []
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
        u = m["params"].get("request", {}).get("url", "")
        if "apg" in u or "q-data" in u:
            seen.append(u)
ws.close()

uniq = list(dict.fromkeys(seen))
print("apg urls:", len(uniq))
for u in uniq:
    print("  ", u[:300])
json.dump(uniq, open("logs/mojabet_event_apg_urls.json", "w", encoding="utf-8"))
