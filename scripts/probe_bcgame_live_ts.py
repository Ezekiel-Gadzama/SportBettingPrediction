import json
import sys
import time
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
H = {"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"}
ts = int(time.time() * 1000)
for label, u in [
    ("live ts", f"https://api-k-c7818b61-623.sptpub.com/api/v5/live/brand/{brand}/en/{ts}"),
    ("live 0", f"https://api-k-c7818b61-623.sptpub.com/api/v5/live/brand/{brand}/en/0"),
]:
    r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
    print("\n", label, r.status_code, len(r.content))
    j = r.json()
    print("keys:", list(j.keys())[:20])
    for k, v in j.items():
        if k in ("status", "epoch", "version", "generated"):
            print("  ", k, str(v)[:120])
        else:
            print("  ", k, type(v), (len(v) if hasattr(v, "__len__") else ""), str(v)[:300])
