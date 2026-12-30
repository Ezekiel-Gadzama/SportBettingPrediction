"""Grep BC.Game/Betby JS chunks for list/search/event endpoint strings."""
from __future__ import annotations

import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "bc.game/sports" in p.get("url", "")), None)
print("page?", bool(page), page.get("url", "")[:80] if page else "")
if not page:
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
print("js chunks:", len(urls))

from curl_cffi import requests as creq

needles = ["top/events", "search", "/api/v", "live/brand", "events/by", "eventIds", "event_ids"]
found = {}
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25)
        if r.status_code != 200:
            continue
        t = r.text
        for n in needles:
            if n in t:
                found.setdefault(n, []).append(u.rsplit("/", 1)[-1])
    except Exception:
        pass
for n in needles:
    print(n, "->", len(found.get(n, [])), "chunks", found.get(n, [])[:6])
