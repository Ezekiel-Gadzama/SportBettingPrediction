"""Open Mojabet in a new CDP tab and capture network (XHR/fetch + WS)."""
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
send("Page.navigate", {"url": "https://mojabet.ng/"})
t0 = time.time()
ws.settimeout(1.0)
apis = {}
wsurls = set()
frames = []
while time.time() - t0 < 30:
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
        if rt in ("XHR", "Fetch") or any(k in u for k in ("api", "sport", "odds", "event", "feed", "socket")):
            apis[u.split("?")[0]] = apis.get(u.split("?")[0], 0) + 1
    elif meth == "Network.webSocketCreated":
        wsurls.add(pr.get("url", ""))
    elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        frames.append(["S" if "Sent" in meth else "R", pr.get("response", {}).get("payloadData", "")[:200]])
ws.close()

print("WS:", sorted(wsurls) or "NONE")
print("APIs:")
for u, n in sorted(apis.items(), key=lambda x: -x[1])[:60]:
    print(f"   x{n} {u[:200]}")
print("frames:", len(frames))
for d, pd in frames[:12]:
    print("   ", d, pd[:150])
json.dump({"apis": list(apis), "ws": sorted(wsurls), "frames": frames[:100]},
          open("logs/mojabet_capture.json", "w", encoding="utf-8"))
