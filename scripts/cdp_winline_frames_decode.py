"""Capture Winline WS frames (full) and try base64+gzip decoding."""
from __future__ import annotations

import base64
import gzip
import json
import zlib
import time
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
p = next((x for x in pages if x.get("type") == "page" and "winline" in x.get("url", "")), None)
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
while time.time() - t0 < 20 and len(frames) < 120:
    try:
        raw = ws.recv()
    except Exception:
        continue
    try:
        m = json.loads(raw)
    except Exception:
        continue
    meth = m.get("method")
    if meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
        pr = m.get("params", {})
        pd = pr.get("response", {}).get("payloadData", "")
        frames.append(["S" if "Sent" in meth else "R", pd])
ws.close()
print("frames:", len(frames))

import re
for i, (d, pd) in enumerate(frames[:0]):
    pass

shown = 0
for d, pd in frames:
    if d == "S":
        continue
    try:
        b = base64.b64decode(pd)
        try:
            raw = gzip.decompress(b)
        except Exception:
            raw = zlib.decompress(b, -15)
        txt = raw.decode("utf-8", "replace")
        ok = True
    except Exception:
        ok = False
    if ok and shown < 8:
        shown += 1
        print(f"\n[{d}] decoded len {len(txt)}: {txt[:500]}")
print("decoded shown:", shown)
