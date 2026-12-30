import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and "bc.game/sports" in p.get("url", "")), None)
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name).filter(n=>n.includes('App.')&&n.includes('start9')))",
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

for pat in ["top/events", "api/v", "search", "eventIds", "prematch", "live"]:
    print("\n=====", pat, "occurrences:", t.count(pat))
    for m in list(re.finditer(re.escape(pat), t))[:4]:
        s = max(0, m.start() - 200)
        print("  ...", t[s:m.start() + 200].replace("\n", " ")[:400])
