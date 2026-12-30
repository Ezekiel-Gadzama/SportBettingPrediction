"""Attach to each open match tab via CDP, reload, capture WebSocket frames + API calls."""
from __future__ import annotations

import json
import time
from urllib.request import urlopen

import websocket

TARGETS = ["melbet.ng", "1xbet.ng", "22bet.ng", "betwinner.ng", "paripesa.ng",
           "betano.ng", "betpawa.ng"]

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
out = {}

for p in pages:
    if p.get("type") != "page":
        continue
    url = p.get("url", "")
    name = next((t for t in TARGETS if t in url), None)
    if not name:
        continue
    print(f"\n=== {name}: {url[:130]} ===", flush=True)
    try:
        ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
    except Exception as e:
        print("  CDP connect FAIL", str(e)[:100])
        continue

    def send(method, params=None, _id=[0]):
        _id[0] += 1
        ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))
        return _id[0]

    send("Network.enable")
    send("Page.enable")
    time.sleep(0.5)
    send("Page.reload", {"ignoreCache": False})
    t0 = time.time()
    ws.settimeout(1.0)
    ws_urls = set()
    frames = []
    apis = set()
    while time.time() - t0 < 22:
        try:
            raw = ws.recv()
        except Exception:
            continue
        try:
            m = json.loads(raw)
        except Exception:
            continue
        meth = m.get("method")
        params = m.get("params", {})
        if meth == "Network.webSocketCreated":
            ws_urls.add(params.get("url", ""))
        elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
            d = "S" if "Sent" in meth else "R"
            pd = params.get("response", {}).get("payloadData", "")
            frames.append([d, pd[:300]])
        elif meth == "Network.requestWillBeSent":
            u = params.get("request", {}).get("url", "")
            if any(k in u for k in ("/api/", "odds", "market", "feed", "ws", "socket", "linefeed", "GetGame", "sport")):
                apis.add(u.split("?")[0])
    ws.close()

    print(f"  WS: {sorted(ws_urls) or 'NONE'}")
    print(f"  API: {sorted(apis)[:10]}")
    print(f"  frames: {len(frames)}")
    for d, pd in frames[:12]:
        print(f"    {d}: {pd[:180]}")
    out[name] = {"page_url": url, "ws": sorted(ws_urls), "apis": sorted(apis), "frames": frames[:200]}

with open("logs/hard_books_push_capture.json", "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2, ensure_ascii=False)
print("\nsaved -> logs/hard_books_push_capture.json")
