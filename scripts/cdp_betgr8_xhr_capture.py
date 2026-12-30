"""BetGr8: capture all XHR/fetch/document requests on reload; also inspect for embedded odds."""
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
time.sleep(0.2)
send("Page.reload", {"ignoreCache": False})
t0 = time.time()
ws.settimeout(1.0)
reqs = []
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
        pr = m["params"]
        rt = pr.get("type", "")
        u = pr.get("request", {}).get("url", "")
        if rt in ("XHR", "Fetch") or "api" in u.lower():
            reqs.append((rt, u[:220]))
ws.close()

print("XHR/fetch/api requests:")
for rt, u in reqs:
    print(f"   [{rt}] {u}")

# check for embedded odds data
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq
r = creq.get(page["url"], impersonate="chrome", timeout=25)
print("\nHTML len:", len(r.content), "status", r.status_code)
for pat in ("odds", "markets", "Newcastle", "5497176"):
    print(pat, r.text.count(pat))
