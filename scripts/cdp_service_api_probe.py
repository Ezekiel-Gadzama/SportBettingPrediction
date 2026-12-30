"""Attach to one live tab, reload, capture service-api requests (with query) + response sizes."""
from __future__ import annotations

import json
import sys
import time
from urllib.request import urlopen

import websocket

TARGET = sys.argv[1] if len(sys.argv) > 1 else "betwinner.ng"
pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and TARGET in p.get("url", "")), None)
if not page:
    print("no page for", TARGET)
    raise SystemExit(1)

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
reqs = {}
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
    p = m.get("params", {})
    if meth == "Network.requestWillBeSent":
        u = p.get("request", {}).get("url", "")
        if "service-api" in u:
            reqs[p.get("requestId")] = {"url": u, "method": p.get("request", {}).get("method"),
                                        "postData": (p.get("request", {}).get("postData") or "")[:300]}
    elif meth == "Network.responseReceived":
        rid = p.get("requestId")
        if rid in reqs:
            reqs[rid]["status"] = p.get("response", {}).get("status")
            reqs[rid]["mime"] = p.get("response", {}).get("mimeType")
    elif meth == "Network.loadingFinished":
        rid = p.get("requestId")
        if rid in reqs:
            reqs[rid]["size"] = p.get("encodedDataLength")
ws.close()

print(f"=== {TARGET}: {len(reqs)} service-api requests ===")
for rid, r in reqs.items():
    print(f"\n{r.get('status')} {r.get('method')} {r['url'][:220]}")
    if r.get("postData"):
        print("   body:", r["postData"][:200])
    print(f"   size={r.get('size')} mime={r.get('mime')}")
