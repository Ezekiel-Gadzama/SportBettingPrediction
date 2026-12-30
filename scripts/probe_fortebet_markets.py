import sys, json
sys.path.insert(0, ".")
from curl_cffi import requests as creq

BASE = "https://www.fortebet.ng"
HEADERS = {"Referer": "https://www.fortebet.ng/", "Origin": "https://www.fortebet.ng",
           "Content-Type": "application/json", "Accept": "application/json, text/plain, */*"}

r = creq.post(BASE + "/api/web/v1/offer/full_offer", json=None, headers=HEADERS,
              impersonate="chrome", timeout=40)
data = r.json().get("data") or {}
markets = data.get("markets") or {}
ml = data.get("market_list") or {}

print("=== market_list (id -> name) ===")
for k, v in ml.items():
    if isinstance(v, dict):
        print(f"  {k}: name={v.get('name')} label={v.get('label')} id={v.get('id')}")
    else:
        print(f"  {k}: {v}")

print("\n=== sample markets by type ===")
for target in (1, 186, 219):
    for m in markets.values():
        if isinstance(m, dict) and m.get("marketId") == target:
            odds = m.get("odds") or {}
            outs = [(o.get("outcomeId"), o.get("name") or o.get("desc"), o.get("odds")) for o in odds.values() if isinstance(o, dict)]
            print(f"  type {target}: eventId={m.get('eventId')} outcomes={outs[:6]}")
            break
