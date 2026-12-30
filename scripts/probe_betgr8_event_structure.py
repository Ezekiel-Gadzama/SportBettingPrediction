import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json", "Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/"}
r = creq.get("https://ng.api.betgr8.com/api/sb/pal/event/en/5497176", impersonate="chrome", timeout=30, headers=H)
print("status", r.status_code, len(r.content))
j = r.json()
print("top keys:", list(j.keys()))
for k in j:
    v = j[k]
    print(k, type(v).__name__, (len(v) if hasattr(v, "__len__") else ""))

print("\nE:", json.dumps(j.get("E"))[:800])
mkt = j.get("MKT")
print("\nMKT type:", type(mkt), "len", len(mkt) if mkt else 0)
if isinstance(mkt, list) and mkt:
    print("MKT[0] keys:", list(mkt[0].keys()))
    print(json.dumps(mkt[0])[:800])
elif isinstance(mkt, dict):
    k0 = next(iter(mkt))
    print("MKT key", k0, json.dumps(mkt[k0])[:600])

O = j.get("O")
print("\nO type:", type(O), "len", len(O) if O else 0)
if isinstance(O, list) and O:
    print("O[0]:", json.dumps(O[0])[:600])
elif isinstance(O, dict):
    k0 = next(iter(O))
    print("O key", k0, json.dumps(O[k0])[:400])
