import sys, json, time
sys.path.insert(0, ".")
from curl_cffi import requests as creq

BASE = "https://www.fortebet.ng"
HEADERS = {
    "Referer": "https://www.fortebet.ng/", "Origin": "https://www.fortebet.ng",
    "Content-Type": "application/json", "Accept": "application/json, text/plain, */*",
}

r = creq.post(BASE + "/api/web/v1/offer/full_offer", json=None, headers=HEADERS,
              impersonate="chrome", timeout=40)
print("full_offer status:", r.status_code)
data = r.json().get("data") or {}
print("top-level keys:", list(data.keys()))
events = data.get("event") or {}
markets = data.get("markets") or {}
market_list = data.get("market_list") or {}
print("events:", len(events), "| markets:", len(markets), "| market_list:", len(market_list))
# what marketIds appear?
mtids = {}
for m in markets.values():
    if isinstance(m, dict):
        mid = m.get("marketId")
        mtids[mid] = mtids.get(mid, 0) + 1
print("market types in markets dict:", dict(sorted(mtids.items(), key=lambda x: str(x[0]))))
# what market_list looks like
if isinstance(market_list, dict):
    print("market_list keys sample:", list(market_list.keys())[:10])
elif isinstance(market_list, list):
    print("market_list sample:", market_list[:3])
# one event sample
ev = next(iter(events.values())) if events else {}
print("one event keys:", list(ev.keys()))
print("one event marketIds:", ev.get("marketIds") or ev.get("markets"))
