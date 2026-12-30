"""Get all cookies from running Chrome via CDP (Storage.getCookies on browser target)."""
from __future__ import annotations

import json
from urllib.request import urlopen

import websocket

ver = json.load(urlopen("http://127.0.0.1:9222/json/version", timeout=5))
ws_url = ver.get("webSocketDebuggerUrl")
print("browser ws:", ws_url)

ws = websocket.create_connection(ws_url, timeout=20)
ws.send(json.dumps({"id": 1, "method": "Storage.getCookies"}))
resp = None
for _ in range(30):
    raw = ws.recv()
    try:
        msg = json.loads(raw)
    except Exception:
        continue
    if msg.get("id") == 1:
        resp = msg
        break
ws.close()

cookies = (resp.get("result") or {}).get("cookies") or []
print("total cookies:", len(cookies))

domains = ["cvio-digi.com", "melbet.ng", "1xbet.ng", "betano.ng", "betpawa.ng",
           "22bet.ng", "betwinner.ng", "paripesa.ng"]
for d in domains:
    rows = [c for c in cookies if d in c.get("domain", "")]
    if rows:
        print(f"\n--- {d} ({len(rows)} cookies) ---")
        for c in rows:
            v = str(c.get("value", ""))
            print(f"    {c['domain']:36s} {c['name']:30s} len={len(v)}  value={v[:40]!r}")
    else:
        print(f"\n--- {d}: NO COOKIES ---")

# also count cloudflare clearance cookies
cf = [c for c in cookies if "cf_clearance" in c.get("name", "") or "cf_bm" in c.get("name", "")]
print("\nCloudflare cookies:", len(cf))
for c in cf[:10]:
    print("   ", c["domain"], c["name"], "len", len(str(c.get("value", ""))))
