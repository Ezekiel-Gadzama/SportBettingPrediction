import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
u = f"https://api-k-c7818b61-623.sptpub.com/api/v5/live/brand/{brand}/en/0"
r = creq.get(u, impersonate="chrome", timeout=25,
             headers={"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"})
print("status", r.status_code, len(r.content))
j = r.json()
print("keys:", list(j.keys())[:40])
for k, v in j.items():
    if k in ("status", "strict_providers", "epoch", "version", "generated"):
        print(k, str(v)[:100])
        continue
    print(k, type(v), (len(v) if hasattr(v, "__len__") else ""))
    print("   ", str(v)[:500])
