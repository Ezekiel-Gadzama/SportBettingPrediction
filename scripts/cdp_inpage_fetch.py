"""Run fetch() inside a page via CDP (uses the browser's cookies / Cloudflare context)."""
from __future__ import annotations

import json
import sys
from urllib.request import urlopen

import websocket

TARGET = sys.argv[1] if len(sys.argv) > 1 else "melbet.ng"
URL = sys.argv[2] if len(sys.argv) > 2 else (
    "https://melbet.ng/service-api/main-live-feed/v3/gameEvents"
    "?cfView=3&countEvents=250&fcountry=132&gameId=783627874&gr=412&grMode=4&lng=en&marketType=1&ref=159"
)

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and TARGET in p.get("url", "")), None)
if not page:
    print("no page for", TARGET)
    raise SystemExit(1)
print("page:", page["url"][:120])

ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=40)
expr = (
    "(async()=>{try{"
    f"const r=await fetch({json.dumps(URL)},{{headers:{{'Accept':'application/json, text/plain, */*'}},credentials:'include'}});"
    "const t=await r.text();"
    "return JSON.stringify({status:r.status,len:t.length,head:t.slice(0,400)});"
    "}catch(e){return 'ERR '+String(e)}})()"
)
ws.send(json.dumps({"id": 1, "method": "Runtime.evaluate",
                    "params": {"expression": expr, "awaitPromise": True, "returnByValue": True}}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        res = m.get("result", {}).get("result", {})
        print("value:", str(res.get("value"))[:800])
        if "exceptionDetails" in m.get("result", {}):
            print("exc:", str(m["result"]["exceptionDetails"])[:400])
        break
ws.close()
