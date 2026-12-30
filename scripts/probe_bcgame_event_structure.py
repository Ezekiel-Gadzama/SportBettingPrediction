import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
event = "2749337527222579225"
u = f"https://api-k-c7818b61-623.sptpub.com/api/v4/live/brand/{brand}/event/en/{event}"
r = creq.get(u, impersonate="chrome", timeout=25,
             headers={"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"})
j = r.json()

def walk(o, depth=0, path=""):
    if depth > 3:
        return
    if isinstance(o, dict):
        print("  " * depth, path, "dict keys:", list(o.keys())[:20])
        for k, v in list(o.items())[:6]:
            walk(v, depth + 1, k)
    elif isinstance(o, list):
        print("  " * depth, path, "list len", len(o))
        if o:
            walk(o[0], depth + 1, path + "[0]")
    else:
        print("  " * depth, path, "=", str(o)[:80])

walk(j, 0, "root")
