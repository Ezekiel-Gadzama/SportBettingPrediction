import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
H = {"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"}
urls = [
    f"https://api-k-c7818b61-623.sptpub.com/api/v1/top/events/{brand}/country/NG/currency/NGN/lang/en",
    f"https://api-k-c7818b61-623.sptpub.com/api/v1/side/brand/{brand}/0",
]
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
        print("\n", r.status_code, len(r.content), u[:130])
        j = r.json()
        print("  keys:", list(j.keys())[:30] if isinstance(j, dict) else type(j))
        print("  head:", json.dumps(j)[:400])
    except Exception as e:
        print("FAIL", str(e)[:100])
