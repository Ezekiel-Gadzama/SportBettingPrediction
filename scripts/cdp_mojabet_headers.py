"""Capture request headers for Mojabet /apg requests to find the API key."""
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
shown = 0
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
        req = m["params"].get("request", {})
        u = req.get("url", "")
        if "apg" in u:
            h = req.get("headers", {})
            print("\nURL:", u[:180])
            for k, v in h.items():
                print(f"   {k}: {str(v)[:90]}")
            shown += 1
            if shown >= 3:
                break
ws.close()
print("shown", shown)
