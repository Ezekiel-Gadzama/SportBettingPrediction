import json
import re
from urllib.request import urlopen

import websocket
from curl_cffi import requests as creq

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8" in p.get("url", "") and "live" not in p.get("url", "")), None)
print("event tab:", page.get("url", "")[:120] if page else None)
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

found = False
for u in urls:
    try:
        t = creq.get(u, impersonate="chrome", timeout=20).text
        if "pal/sports/en/" in t:
            i = t.find("pal/sports/en/")
            print("FILE", u.rsplit("/", 1)[-1][:80])
            print(t[max(0, i - 500):i + 500].replace("\n", " ")[:900])
            found = True
    except Exception:
        pass
print("found:", found)
