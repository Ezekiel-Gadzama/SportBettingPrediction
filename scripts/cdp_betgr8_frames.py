"""Longer WS capture on the BetGr8 tab — print all SENT frames + received frame types."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8" in p.get("url", "")), None)
print("page:", page.get("url", "")[:120])
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)
_id = [0]


def send(method, params=None):
    _id[0] += 1
    ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))


send("Network.enable")
send("Page.enable")
time.sleep(0.3)
send("Page.reload", {"ignoreCache": False})
t0 = time.time()
ws.settimeout(1.0)
sent = []
recv_kinds = {}
frames = []
while time.time() - t0 < 40:
    try:
        raw = ws.recv()
    except Exception:
        continue
    try:
        m = json.loads(raw)
    except Exception:
        continue
    meth = m.get("method")
    p = m.get("params", {})
    if meth == "Network.webSocketCreated":
        print("WS created:", p.get("url", "")[:140])
    elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        d = "S" if "Sent" in meth else "R"
        pd = p.get("response", {}).get("payloadData", "")
        if d == "S":
            sent.append(pd[:500])
        else:
            head = pd[:60]
            recv_kinds[head] = recv_kinds.get(head, 0) + 1
        frames.append([d, pd[:200]])
ws.close()

print("\nSENT frames:", len(sent))
for s in sent[:60]:
    print("  S:", s[:300])
print("\nReceived frame heads:")
for k, n in sorted(recv_kinds.items(), key=lambda x: -x[1])[:25]:
    print(f"  x{n} {k[:220]}")
json.dump({"sent": sent, "frames": frames[:400]}, open("logs/betgr8_ws_frames.json", "w", encoding="utf-8"))
