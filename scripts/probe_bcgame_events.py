import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
event = "2749337527222579225"
u = f"https://api-k-c7818b61-623.sptpub.com/api/v4/live/brand/{brand}/event/en/{event}"
r = creq.get(u, impersonate="chrome", timeout=25,
             headers={"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"})
print("status", r.status_code)
j = r.json()
ev = j.get("events")
print("events type:", type(ev), "len:", len(ev) if hasattr(ev, "__len__") else None)
if isinstance(ev, dict):
    print("events keys:", list(ev.keys())[:5])
    ev = list(ev.values())
if ev:
    e0 = ev[0]
    print("event keys:", list(e0.keys())[:40])
    print(json.dumps(e0, ensure_ascii=False)[:3000])
