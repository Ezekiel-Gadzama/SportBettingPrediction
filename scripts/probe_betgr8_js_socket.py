"""Grep BetGr8 JS bundles for socket.io usage / subscription event names."""
from __future__ import annotations

import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8" in p.get("url", "")), None)
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name).filter(n=>/\\.js(\\?|$)/.test(n)))",
                               "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        urls = json.loads(m["result"]["result"]["value"])
        break
ws.close()
print("js files:", len(urls))

from curl_cffi import requests as creq
hits = []
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25)
        if r.status_code != 200:
            continue
        t = r.text
        if '"SPORT"' in t or "'SPORT'" in t or "SPORT" in t:
            hits.append((u, t))
    except Exception:
        pass
print("chunks containing SPORT:", len(hits))
for u, t in hits[:8]:
    print("\n---", u.rsplit("/", 1)[-1][:80], "len", len(t))
    for m2 in list(re.finditer("SPORT", t))[:6]:
        s = max(0, m2.start() - 300)
        print("   ...", t[s:m2.start() + 300].replace("\n", " ")[:480])
