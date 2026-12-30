"""Grab start9 JS chunk URLs from (or via CDP) the bc.game/sports tab; fetch them and grep for API paths."""
from __future__ import annotations

import json
import re
import sys
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "bc.game/sports" in p.get("url", "")), None)
if not page:
    print("no bc.game/sports tab")
    raise SystemExit(1)

ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name).filter(n=>n.includes('start9.sptpub.com/static/js')))",
                               "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        urls = json.loads(m["result"]["result"]["value"])
        break
ws.close()
print("start9 JS chunks:", len(urls))

from curl_cffi import requests as creq

hits = {}
pat = re.compile(r"api/v\d+/[A-Za-z0-9_\-/{}.]+")
for u in urls[:120]:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25)
        if r.status_code != 200:
            continue
        txt = r.text
        for m2 in pat.finditer(txt):
            p = m2.group(0)
            if any(k in p for k in ("live", "event", "fixture", "sport", "search", "list", "top")):
                hits.setdefault(p, u)
    except Exception:
        pass

print("API path candidates found in JS:")
for p, u in sorted(hits.items()):
    print("  ", p[:160])
