import json
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
expr = ("JSON.stringify({sw: !!navigator.serviceWorker, "
        "controller: navigator.serviceWorker && navigator.serviceWorker.controller ? navigator.serviceWorker.controller.scriptURL : null, "
        "regs: (navigator.serviceWorker ? 1 : 0)})")
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": expr, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        print(str(m.get("result", {}).get("result", {}).get("value")))
        break
ws.close()

# list targets (any service worker / other)
for t in json.load(urlopen("http://127.0.0.1:9222/json/list")):
    if t.get("type") not in ("page",):
        print("target:", t.get("type"), t.get("url", "")[:120])
