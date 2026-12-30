"""Attach to the SureBet247 sports iframe target, reload, capture WS/API."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
p = next(x for x in pages if "serhjs" in x.get("url", ""))
print("iframe:", p.get("url", "")[:160])
print("keys:", list(p.keys())[:20])
wsurl = p.get("webSocketDebuggerUrl") or f"ws://127.0.0.1:9222/devtools/page/{p['id']}"
ws = websocket.create_connection(wsurl, timeout=30)
_id = [0]


def send(method, params=None):
    _id[0] += 1
    ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))


send("Network.enable")
send("Page.enable")
send("Runtime.enable")
time.sleep(0.3)
send("Page.reload", {"ignoreCache": False})
t0 = time.time()
ws.settimeout(1.0)
ws_urls = set()
frames = []
apis = set()
while time.time() - t0 < 22:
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
    if meth == "Network.webSocketCreated":
        ws_urls.add(pr.get("url", ""))
    elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        d = "S" if "Sent" in meth else "R"
        frames.append([d, pr.get("response", {}).get("payloadData", "")[:300]])
    elif meth == "Network.requestWillBeSent":
        apis.add(pr.get("request", {}).get("url", "").split("?")[0])
ws.close()

print("\nWS:", sorted(ws_urls) or "NONE")
print("API urls (non-static):")
for a in sorted(apis):
    if any(k in a.lower() for k in ("api", "odds", "sport", "event", "match", "feed", "socket", "ws")):
        print("   ", a[:180])
print("frames:", len(frames))
for d, pd in frames[:20]:
    print("   ", d, pd[:200])
json.dump({"ws": sorted(ws_urls), "apis": sorted(apis), "frames": frames[:300]},
          open("logs/surebet247_iframe_capture.json", "w", encoding="utf-8"))
