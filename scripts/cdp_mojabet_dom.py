import json
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
print("tab:", p.get("url", "")[:140])
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
expr = ("JSON.stringify({len: document.body.innerText.length, "
        "hasOver: /Over\\s*\\d/.test(document.body.innerText), "
        "sample: document.body.innerText.slice(0, 1500)})")
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": expr, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        print(str(m.get("result", {}).get("result", {}).get("value"))[:2000])
        break
ws.close()
