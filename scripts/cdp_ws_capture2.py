"""Generic CDP capture for the 3 new hard-book tabs: reload + record WS frames + API URLs."""
from __future__ import annotations

import json
import sys
import time
from urllib.request import urlopen

import websocket

WANT = ["betgr8", "surebet247", "bc.game"]
pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
out = {}

for p in pages:
    if p.get("type") != "page":
        continue
    url = p.get("url", "")
    name = next((w for w in WANT if w in url), None)
    if not name:
        continue
    print(f"\n=== {name}: {url[:130]} ===", flush=True)
    try:
        ws = websocket.create_connection(p["webSocketDebuggerUrl"], timeout=30)
    except Exception as e:
        print("  connect FAIL", str(e)[:100])
        continue
    _id = [0]

    def send(method, params=None):
        _id[0] += 1
        ws.send(json.dumps({"id": _id[0], "method": method, "params": params or {}}))

    send("Network.enable")
    send("Page.enable")
    time.sleep(0.3)
    send("Page.reload", {"ignoreCache": False})
    t0 = time.time()
    ws.settimeout(1.0)
    ws_urls = set()
    frames = []
    apis = set()
    while time.time() - t0 < 24:
        try:
            raw = ws.recv()
        except Exception:
            continue
        try:
            m = json.loads(raw)
        except Exception:
            continue
        meth = m.get("method")
        pr = m.get("params", {})
        if meth == "Network.webSocketCreated":
            ws_urls.add(pr.get("url", ""))
        elif meth in ("Network.webSocketFrameSent", "Network.webSocketFrameReceived"):
            d = "S" if "Sent" in meth else "R"
            pd = pr.get("response", {}).get("payloadData", "")
            frames.append([d, pd[:300]])
        elif meth == "Network.requestWillBeSent":
            u = pr.get("request", {}).get("url", "")
            low = u.lower()
            if any(k in low for k in ("/api/", "odds", "market", "feed", "event", "sport", "match", "socket")):
                apis.add(u.split("?")[0])
    ws.close()
    print(f"  WS: {sorted(ws_urls) or 'NONE'}")
    print(f"  API ({len(apis)}):")
    for a in sorted(apis)[:25]:
        print("     ", a[:160])
    print(f"  frames: {len(frames)}")
    for d, pd in frames[:15]:
        print(f"    {d}: {pd[:180]}")
    out[name] = {"page_url": url, "ws": sorted(ws_urls), "apis": sorted(apis), "frames": frames[:200]}

with open("logs/hard_books_push_capture2.json", "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2, ensure_ascii=False)
print("\nsaved -> logs/hard_books_push_capture2.json")
