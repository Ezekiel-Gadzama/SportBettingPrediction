"""Open Betgr8 / SureBet247 / BC.Game as new tabs in the running CDP Chrome."""
from __future__ import annotations

import json
from urllib.request import urlopen

import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
ws = websocket.create_connection(ver["webSocketDebuggerUrl"], timeout=20)

urls = [
    "https://www.betgr8.com/",
    "https://surebet247.com/",
    "https://bc.game/sports",
]

ids = []
for i, u in enumerate(urls, 1):
    ws.send(json.dumps({"id": i, "method": "Target.createTarget", "params": {"url": u}}))
    while True:
        m = json.loads(ws.recv())
        if m.get("id") == i:
            print("opened", u, "->", m.get("result", {}).get("targetId"))
            ids.append(m.get("result", {}).get("targetId"))
            break
ws.close()

print("\ntabs now:")
for p in json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5)):
    if p.get("type") == "page":
        print("  ", p.get("url", "")[:120])
