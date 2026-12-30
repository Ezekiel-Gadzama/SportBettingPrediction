"""Find Mojabet service worker target via browser CDP Target.getTargets."""
from urllib.request import urlopen
import json
import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
ws = websocket.create_connection(ver["webSocketDebuggerUrl"], timeout=20)
ws.send(json.dumps({"id": 1, "method": "Target.getTargets"}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 1:
        infos = m["result"]["targetInfos"]
        break
for t in infos:
    if "mojabet" in (t.get("url", "") or "") or t.get("type") in ("service_worker",):
        print(t.get("type"), "|", t.get("url", "")[:120], "|", t.get("targetId", "")[:20])
ws.close()
