import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8.com/ng/live" in p.get("url", "")), None)
print("live page tab:", bool(page), (page or {}).get("url", "")[:100])
if not page:
    # fallback: any betgr8 page after the live one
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
hits = 0
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=20)
        t = r.text
        if "GROUPMKT" in t:
            hits += 1
            print("HIT", u.rsplit("/", 1)[-1][:80])
            for m2 in list(re.finditer("GROUPMKT", t))[:4]:
                print("...", t[max(0, m2.start() - 400):m2.start() + 400].replace("\n", " ")[:700])
    except Exception:
        pass
print("hits:", hits)
