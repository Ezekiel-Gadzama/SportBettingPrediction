import json
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
expr = ("JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name)"
        ".filter(n=>/apg|q-data/.test(n)).slice(-30))")
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": expr, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        v = m.get("result", {}).get("result", {}).get("value")
        urls = json.loads(v) if v else []
        break
ws.close()
print("urls:", len(urls))
for u in urls:
    print("  ", u[:400])
json.dump(urls, open("logs/mojabet_live_urls.json", "w", encoding="utf-8"))
