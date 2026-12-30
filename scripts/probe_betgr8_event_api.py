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

from curl_cffi import requests as creq
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=20)
        t = r.text
        if "/api/sb/pal/event/en/" in t:
            i = t.find("/api/sb/pal/event/en/")
            print("FILE", u.rsplit("/", 1)[-1][:60])
            print(t[max(0, i - 400):i + 500].replace("\n", " ")[:900])
            break
    except Exception:
        pass

H = {"Accept": "application/json", "Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/"}
for u in ("https://ng.api.betgr8.com/api/sb/pal/event/en/5497176",
          "https://ng.api.betgr8.com/api/sb/pal/event/en/5497176?lang=en"):
    try:
        r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
        print("\n", r.status_code, len(r.content), u)
        print(r.text[:300].replace("\n", " "))
    except Exception as e:
        print("FAIL", str(e)[:100])
