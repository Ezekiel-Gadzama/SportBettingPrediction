"""Search all BetGr8 JS chunks for /api/ paths; test key endpoints via curl_cffi."""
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
allpaths = set()
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=20)
        if r.status_code == 200:
            for p in re.findall(r"/api/[A-Za-z0-9_/\-{}.]+", r.text):
                allpaths.add(p.split("/")[1:5] and p)
    except Exception:
        pass
paths = sorted(allpaths)
print("api paths:", len(paths))
for p in paths:
    print("   ", p[:160])
json.dump(paths, open("logs/betgr8_api_paths.json", "w", encoding="utf-8"))
