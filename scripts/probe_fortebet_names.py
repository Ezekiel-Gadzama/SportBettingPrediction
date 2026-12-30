import sys, json
sys.path.insert(0, ".")
from curl_cffi import requests as creq

BASE = "https://www.fortebet.ng"
HEADERS = {"Referer": "https://www.fortebet.ng/", "Origin": "https://www.fortebet.ng",
           "Content-Type": "application/json", "Accept": "application/json, text/plain, */*"}
r = creq.post(BASE + "/api/web/v1/offer/full_offer", json=None, headers=HEADERS,
              impersonate="chrome", timeout=40)
data = r.json().get("data") or {}
ml = data.get("market_list") or {}
markets = data.get("markets") or {}

print("=== full market_list entry for '1' ===")
print(json.dumps(ml.get("1"), indent=2)[:800])
print("\n=== full market_list entry for '2' ===")
print(json.dumps(ml.get("2"), indent=2)[:800])

print("\n=== full market instance type 186 ===")
for m in markets.values():
    if isinstance(m, dict) and m.get("marketId") == 186:
        print(json.dumps(m, indent=2)[:1000])
        break
print("\n=== full market instance type 219 ===")
for m in markets.values():
    if isinstance(m, dict) and m.get("marketId") == 219:
        print(json.dumps(m, indent=2)[:1000])
        break
