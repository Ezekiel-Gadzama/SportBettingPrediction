import json
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
js = ("JSON.stringify(Array.from(document.querySelectorAll('a')).map(a=>[a.textContent.trim().slice(0,40),"
      "a.getAttribute('href')]).filter(x=>/sport|football|live/i.test((x[0]||'')+(x[1]||''))).slice(0,20))")
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": js, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        print(str(m.get("result", {}).get("result", {}).get("value"))[:1200])
        break
ws.close()
