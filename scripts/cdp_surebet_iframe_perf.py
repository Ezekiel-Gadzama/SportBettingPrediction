import json
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
p = next((x for x in pages if "serhjs" in x.get("url", "")), None)
print("iframe target:", bool(p), (p or {}).get("url", "")[:120])
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name))",
                               "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        res = m.get("result", {})
        v = res.get("result", {}).get("value")
        print("value:", str(v)[:2000])
        break
ws.close()
