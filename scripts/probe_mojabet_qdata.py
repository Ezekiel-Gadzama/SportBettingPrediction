import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json", "Referer": "https://mojabet.ng/en/sports/football/live"}
for u in ("https://mojabet.ng/en/events/al-jazira-club-baniyas-club-20503890/q-data.json",
          "https://mojabet.ng/en/sports/football/live/q-data.json"):
    r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
    t = r.text
    print("\n", r.status_code, len(r.content), u[-50:])
    print("  odds count:", t.count("odds"), "| quote-o count:", t.count('"o"'), "| market:", t.count("market"))
    print("  head:", t[:300])
    for needle in ("odds", "market", "back", "price"):
        i = t.find(needle)
        if i >= 0:
            print(f"   [{needle}] ...", t[max(0, i - 100):i + 200].replace("\n", " ")[:300])
