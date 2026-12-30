import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json", "Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/"}

r = creq.get("https://ng.api.betgr8.com/api/sb/pal/sports/en/3", impersonate="chrome", timeout=30, headers=H)
print("sports tree:", r.status_code, len(r.content))
if r.status_code == 200:
    j = r.json()
    print("keys:", list(j.keys())[:20])
    for k in j:
        v = j[k]
        print("  ", k, type(v).__name__, len(v) if hasattr(v, "__len__") else "")

r = creq.get("https://ng.api.betgr8.com/api/sb/pal/event/en/5497176", impersonate="chrome", timeout=30, headers=H)
j = r.json()
mkt = j["MKT"]
print("\ndetail MKT count:", len(mkt))
names = {}
for mid, m in mkt.items():
    names.setdefault(m.get("n"), []).append(mid)
for n in ("1X2", "Double Chance", "Total", "Home Total", "Away Total", "Both Teams To Score", "Draw No Bet", "European Handicap", "Handicap", "1st Half - Total"):
    print(n, "->", names.get(n))

for mid in ("17", "14", "18"):
    if mid in mkt:
        print("\nMKT", mid, json.dumps(mkt[mid])[:500])
        oks = [k for k in j["O"] if str(k).startswith(mid + "_")]
        print("  O keys for", mid, ":", oks[:5], "count", len(oks))
        if oks:
            print("   sample:", oks[0], json.dumps(j["O"][oks[0]])[:400])
