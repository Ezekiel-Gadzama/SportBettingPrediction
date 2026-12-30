import json
import re
from urllib.request import urlopen

import websocket

pages = json.load(urlopen("http://127.0.0.1:9222/json/list"))
p = next(x for x in pages if x.get("type") == "page" and "mojabet.ng" in x.get("url", ""))
ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
expr = "JSON.stringify(performance.getEntriesByType('resource').map(e=>e.name).filter(n=>/\\.js(\\?|$)/.test(n)))"
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": expr, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        v = m.get("result", {}).get("result", {}).get("value")
        urls = json.loads(v) if v else []
        break
ws.close()
print("js files:", len(urls))

from curl_cffi import requests as creq
paths = set()
for u in urls[:120]:
    try:
        r = creq.get(u, impersonate="chrome", timeout=20)
        t = r.text
        for s in re.findall(r"/?apg/[A-Za-z0-9_/\-{}.]+", t):
            paths.add(s if s.startswith("/") else "/" + s)
    except Exception:
        pass
print("apg paths:", len(paths))
for x in sorted(paths):
    print("   ", x[:160])
json.dump(sorted(paths), open("logs/mojabet_apg_paths.json", "w", encoding="utf-8"))
