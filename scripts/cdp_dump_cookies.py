"""Dump all cookies + UA from the running Chrome via CDP."""
from __future__ import annotations

import json
from urllib.request import urlopen

import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
ws = websocket.create_connection(ver["webSocketDebuggerUrl"], timeout=20)


def call(method, params=None, _id=[0]):
    _id[0] += 1
    ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))
    while True:
        m = json.loads(ws.recv())
        if m.get("id") == _id[0]:
            return m


c = call("Storage.getCookies").get("result", {}).get("cookies", [])
v = call("Browser.getVersion").get("result", {})
ua = v.get("userAgent")
print("UA:", ua)
json.dump({"cookies": c, "ua": ua}, open("logs/chrome_cookies.json", "w", encoding="utf-8"))
print("saved", len(c), "cookies -> logs/chrome_cookies.json")
ws.close()
