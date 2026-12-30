import json
import re
from urllib.request import urlopen

import websocket

from curl_cffi import requests as creq

H = {"Accept": "application/json", "Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/"}
for u in ("https://ng.api.betgr8.com/api/sb/pal/live/sport/en/1/1",
          "https://ng.api.betgr8.com/api/sb/pal/live/sport/en/1/0"):
    try:
        r = creq.get(u, impersonate="chrome", timeout=30, headers=H)
        print("\n", r.status_code, len(r.content), u[-40:])
        j = r.json()
        print("keys:", list(j.keys())[:20])
        for k in ("E", "O", "MKT", "C", "T"):
            v = j.get(k)
            print("  ", k, type(v).__name__, (len(v) if hasattr(v, "__len__") else ""))
        if j.get("E"):
            print("  E[0]:", json.dumps(j["E"][0])[:400])
        if j.get("O"):
            k0 = next(iter(j["O"]))
            print("  O sample:", k0, json.dumps(j["O"][k0])[:200])
    except Exception as e:
        print("FAIL", str(e)[:120])

# scan live-page JS for /api/sb/ paths
pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8.com/ng/live" in p.get("url", "")), None)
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

paths = set()
for u in urls:
    try:
        t = creq.get(u, impersonate="chrome", timeout=20).text
        for p in re.findall(r"/api/sb/[A-Za-z0-9_/\-{}.]+", t):
            paths.add(p)
    except Exception:
        pass
print("\nall /api/sb paths from live-page JS:")
for p in sorted(paths):
    print("   ", p[:160])
