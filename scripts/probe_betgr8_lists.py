import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json", "Origin": "https://betgr8.com", "Referer": "https://betgr8.com/ng/"}
urls = [
    "https://ng.api.betgr8.com/api/sb/pal/live/sports/en",
    "https://ng.api.betgr8.com/api/sb/pal/sports/en/",
    "https://ng.api.betgr8.com/api/sb/pal/markets/early-markets/en",
]
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=30, headers=H)
        print("\n", r.status_code, len(r.content), u[-60:])
        j = r.json() if r.status_code == 200 else None
        if isinstance(j, dict):
            print("  keys:", list(j.keys())[:20])
            print("  head:", json.dumps(j)[:500])
        elif isinstance(j, list):
            print("  list len:", len(j), str(j[:1])[:500])
    except Exception as e:
        print("FAIL", str(e)[:120])
