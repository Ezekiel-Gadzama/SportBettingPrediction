"""Mojabet: attach to page + auto-attach SW sessions, reload, capture all session requests."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
ws = websocket.create_connection(ver["webSocketDebuggerUrl"], timeout=30)
_id = [0]


def send(method, params=None, session=None):
    _id[0] += 1
    m = {"id": _id[0], "method": method, "params": params or {}}
    if session:
        m["sessionId"] = session
    ws.send(json.dumps(m))
    return _id[0]


tid = None
ws.send(json.dumps({"id": 999, "method": "Target.getTargets"}))
while True:
    m = json.loads(ws.recv())
    if m.get("id") == 999:
        for t in m["result"]["targetInfos"]:
            if t.get("type") == "page" and "mojabet.ng" in (t.get("url") or ""):
                tid = t["targetId"]
        break
print("page target:", tid)

send("Target.setAutoAttach", {"autoAttach": True, "waitForDebuggerOnStart": False, "flatten": True})
attach_id = send("Target.attachToTarget", {"targetId": tid, "flatten": True})

page_session = None
attached = {}
req_by_sid = {}
t0 = time.time()
reloaded = False
ws.settimeout(1.0)
while time.time() - t0 < 35:
    try:
        raw = ws.recv()
    except Exception:
        continue
    try:
        m = json.loads(raw)
    except Exception:
        continue
    meth = m.get("method")
    sid = m.get("sessionId")
    if m.get("id") == attach_id:
        page_session = m.get("result", {}).get("sessionId")
        print("page session:", page_session[:16] if page_session else None)
        send("Network.enable", session=page_session)
        send("Page.enable", session=page_session)
        send("Page.reload", {"ignoreCache": False}, session=page_session)
        reloaded = True
    elif meth == "Target.attachedToTarget":
        ti = m["params"].get("targetInfo", {})
        attached[sid] = ti
        print("auto-attached:", ti.get("type"), "|", (ti.get("url") or "")[:110])
        try:
            send("Network.enable", session=sid)
        except Exception:
            pass
    elif meth == "Network.requestWillBeSent":
        u = m["params"].get("request", {}).get("url", "")
        req_by_sid.setdefault(sid or "", []).append(u)
ws.close()

print("\nsessions:", len(req_by_sid))
for sid, urls in req_by_sid.items():
    ti = attached.get(sid, {})
    print(" session", (sid or "PAGE")[:12], ti.get("type"), "n=", len(urls))
    for u in list(dict.fromkeys(urls))[:15]:
        print("     ", u[:180])
json.dump({k: list(dict.fromkeys(v)) for k, v in req_by_sid.items()},
          open("logs/mojabet_sw_requests.json", "w", encoding="utf-8"))
