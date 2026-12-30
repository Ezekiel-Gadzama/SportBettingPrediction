"""Navigate Mojabet tab to live football and capture XHR/fetch/WS."""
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
send("Page.navigate", {"url": "https://mojabet.ng/en/sports/football/live"})
t0 = time.time()
ws.settimeout(1.0)
reqs = {}
wsurls = set()
while time.time() - t0 < 25:
    try:
        raw = ws.recv()
    except Exception:
        continue
    try:
        m = json.loads(raw)
    except Exception:
        continue
    meth = m.get("method")
    pr = m.get("params", {})
    if meth == "Network.requestWillBeSent":
        u = pr.get("request", {}).get("url", "")
        rt = pr.get("type", "")
        if rt in ("XHR", "Fetch") or "apg" in u:
            reqs[u.split("?")[0]] = reqs.get(u.split("?")[0], 0) + 1
    elif meth == "Network.webSocketCreated":
        wsurls.add(pr.get("url", ""))
ws.close()

print("WS:", sorted(wsurls) or "NONE")
print("API requests:")
for u, n in sorted(reqs.items(), key=lambda x: -x[1])[:40]:
    print(f"   x{n} {u[:200]}")
json.dump({"apis": list(reqs), "ws": sorted(wsurls)}, open("logs/mojabet_live_capture.json", "w", encoding="utf-8"))
