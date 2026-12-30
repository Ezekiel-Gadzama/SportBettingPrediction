"""Use CDP Runtime.evaluate on a live page tab to inspect the service-api live-feed calls."""
from __future__ import annotations

import json
import sys
import time
from urllib.request import urlopen

import websocket

TARGET = sys.argv[1] if len(sys.argv) > 1 else "betwinner.ng"

pages = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
page = next((p for p in pages if p.get("type") == "page" and TARGET in p.get("url", "")), None)
if not page:
    print("no page found for", TARGET)
    raise SystemExit(1)

print("page:", page["url"][:140])
ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=30)


def call(method, params=None):
    global _ID
    _ID += 1
    ws.send(json.dumps({"id": _ID, "method": method, "params": params or {}}))
    while True:
        raw = ws.recv()
        try:
            m = json.loads(raw)
        except Exception:
            continue
        if m.get("id") == _ID:
            return m


_ID = 0
call("Runtime.enable")

expr = """(() => {
  var urls = performance.getEntriesByType('resource').map(function(e){return e.name;})
    .filter(function(n){return /service-api|sportfeed|line-feed|live-feed|odds/i.test(n);});
  return JSON.stringify([...new Set(urls)].slice(-40));
})()"""
r = call("Runtime.evaluate", {"expression": expr, "returnByValue": True})
try:
    urls = json.loads(r["result"]["result"]["value"])
except Exception:
    urls = []
    print("eval resp:", str(r)[:300])

print(f"\n{len(urls)} feed URLs:")
for u in urls:
    print("   ", u[:220])

# look for global config keys that identify the feed (systemRID etc.)
expr2 = """(() => {
  var out = {};
  try { out.window_keys = Object.keys(window).filter(k => /feed|sport|rid|brand|config/i.test(k)).slice(0,60); } catch(e){}
  try { var nuxt = window.__NUXT__; out.nuxt = nuxt ? Object.keys(nuxt).slice(0,20) : null; } catch(e){}
  var html = document.documentElement.innerHTML;
  var m = html.match(/systemRID["':\\s]+([a-f0-9-]{36})/i);
  out.systemRID = m ? m[1] : null;
  out.title = document.title;
  return JSON.stringify(out);
})()"""
r2 = call("Runtime.evaluate", {"expression": expr2, "returnByValue": True})
print("\npage config:", str(r2.get("result", {}).get("result", {}).get("value"))[:600])
ws.close()
