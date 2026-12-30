"""Open BetGr8 live page in a new CDP tab; capture all requests + WS frames."""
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
send("Page.navigate", {"url": "https://betgr8.com/ng/live"})
t0 = time.time()
ws.settimeout(1.0)
apis = {}
frames = []
wsurls = set()
while time.time() - t0 < 28:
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
        if "api.betgr8.com" in u or "push.betgr8.com" in u:
            apis[u.split("?")[0]] = apis.get(u.split("?")[0], 0) + 1
    elif meth == "Network.webSocketCreated":
        wsurls.add(pr.get("url", ""))
    elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        frames.append(["S" if "Sent" in meth else "R", pr.get("response", {}).get("payloadData", "")[:300]])
ws.close()

print("WS:", wsurls)
print("API calls:")
for u, n in sorted(apis.items(), key=lambda x: -x[1]):
    print(f"   x{n} {u[:180]}")
print("frames:", len(frames))
for d, pd in frames[:25]:
    print("   ", d, pd[:220])
json.dump({"apis": list(apis), "frames": frames[:200]}, open("logs/betgr8_live_capture.json", "w", encoding="utf-8"))
