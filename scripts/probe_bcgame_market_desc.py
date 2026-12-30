import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
u = f"https://api-k-c7818b61-623.sptpub.com/api/v3/descriptions/brand/{brand}/markets/en"
r = creq.get(u, impersonate="chrome", timeout=30,
             headers={"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"})
print("status", r.status_code, len(r.content))
d = r.json()
print("type", type(d), "len", len(d))
json.dump(d, open("logs/bcgame_markets_desc.json", "w", encoding="utf-8"))

ids = ["1", "10", "18", "16", "11", "8", "20", "29", "28", "560", "561", "167", "168", "19", "35", "166", "37", "27"]
for mid in ids:
    v = d.get(mid)
    if not v:
        print(mid, "MISSING")
        continue
    print(f"\n=== market {mid}: {v.get('name')} ===")
    print("keys:", list(v.keys())[:10])
    variants = v.get("variants")
    if isinstance(variants, dict):
        for spec, vv in list(variants.items())[:6]:
            try:
                outs = vv[0].get("outcomes") if isinstance(vv, list) else None
            except Exception:
                outs = None
            print("   variant", repr(spec)[:50], "->", str(outs)[:200])
    else:
        print("   variants:", str(variants)[:300])
