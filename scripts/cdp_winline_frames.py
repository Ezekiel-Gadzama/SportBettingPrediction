"""Capture Winline WS frames via CDP (reload the winline tab), print first frames."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
p = next((x for x in pages if x.get("type") == "page" and "winline" in x.get("url", "")), None)
print("winline tab:", bool(p), (p or {}).get("url", "")[:100])
if not p:
    raise SystemExit(1)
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
frames = []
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
    if meth == "Network.webSocketCreated":
        wsurls.add(pr.get("url", ""))
    elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        d = "S" if "Sent" in meth else "R"
        pd = pr.get("response", {}).get("payloadData", "")
        frames.append([d, pd[:300]])
ws.close()

print("WS:", sorted(wsurls) or "NONE")
print("frames:", len(frames))
for d, pd in frames[:20]:
    print("  ", d, pd[:220])
json.dump({"ws": sorted(wsurls), "frames": frames[:200]}, open("logs/winline_ws_frames.json", "w", encoding="utf-8"))
