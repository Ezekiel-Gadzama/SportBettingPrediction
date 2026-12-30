import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "betgr8.com/ng/live" in p.get("url", "")), None)
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name).filter(n=>n.includes('subscribeLiveEvents')))",
                               "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        urls = json.loads(m["result"]["result"]["value"])
        break
ws.close()
print(urls)

from curl_cffi import requests as creq
t = creq.get(urls[0], impersonate="chrome", timeout=25).text
print("len", len(t))
# print start
print(t[:2500])
# find api path pieces
for pat in ("/api/sb/", "sport/en", "/live/", "pal/"):
    for m2 in list(re.finditer(re.escape(pat), t))[:6]:
        print("CTX", t[max(0, m2.start() - 200):m2.start() + 200].replace("\n", " ")[:400])
