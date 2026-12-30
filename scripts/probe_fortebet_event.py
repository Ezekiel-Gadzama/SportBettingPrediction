import sys, json
sys.path.insert(0, ".")
from curl_cffi import requests as creq

BASE = "https://www.fortebet.ng"
HEADERS = {"Referer": "https://www.fortebet.ng/", "Origin": "https://www.fortebet.ng",
           "Content-Type": "application/json", "Accept": "application/json, text/plain, */*"}
EID = "MA72221536"

candidates = [
    ("POST", "/api/web/v1/offer/event", {"eventId": EID}),
    ("POST", "/api/web/v1/offer/event", {"event_id": EID}),
    ("POST", "/api/web/v1/offer/full_offer", {"eventId": EID}),
    ("GET", f"/api/web/v1/offer/event?eventId={EID}", None),
    ("POST", "/api/web/v1/offer/markets", {"eventId": EID}),
    ("POST", "/api/web/v1/offer/event_markets", {"eventId": EID}),
    ("GET", f"/api/web/v1/offer/markets?eventId={EID}", None),
]

for method, path, body in candidates:
    try:
        if method == "POST":
            r = creq.post(BASE + path, json=body, headers=HEADERS, impersonate="chrome", timeout=20)
        else:
            r = creq.get(BASE + path, headers=HEADERS, impersonate="chrome", timeout=20)
        j = r.json() if r.status_code == 200 else {}
        d = j.get("data") or j
        # count market types
        mts = set()
        markets = d.get("markets") if isinstance(d, dict) else (d if isinstance(d, dict) else {})
        for m in markets.values():
            if isinstance(m, dict) and m.get("marketId") is not None:
                mts.add(m.get("marketId"))
        print(f"{method} {path} -> {r.status_code} marketTypes={sorted(mts)}")
    except Exception as e:
        print(f"{method} {path} -> FAIL {str(e)[:60]}")
