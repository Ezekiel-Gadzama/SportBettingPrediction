"""Open about:blank tab in CDP Chrome, attach Network, navigate to bc.game/sports, capture SPT API calls."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
bws = websocket.create_connection(ver["webSocketDebuggerUrl"], timeout=20)
bws.send(json.dumps({"id": 1, "method": "Target.createTarget", "params": {"url": "about:blank"}}))
while True:
    m = json.loads(bws.recv())
    if m.get("id") == 1:
        tid = m["result"]["targetId"]
        break
bws.close()

time.sleep(1)
pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
p = next(x for x in pages if x.get("id") == tid)
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
_id = [0]


def send(method, params=None):
    _id[0] += 1
    ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))


send("Network.enable")
send("Page.enable")
send("Page.navigate", {"url": "https://bc.game/sports"})
t0 = time.time()
ws.settimeout(1.0)
reqs = {}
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
        u = m["params"]["request"]["url"]
        if "sptpub.com" in u:
            reqs.setdefault(u.split("?")[0], 0)
            reqs[u.split("?")[0]] += 1
ws.close()

print("SPT endpoints called on /sports:")
for u, n in sorted(reqs.items(), key=lambda x: -x[1]):
    print(f"  x{n} {u[:200]}")
