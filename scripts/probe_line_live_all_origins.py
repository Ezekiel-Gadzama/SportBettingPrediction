import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

gid = "783633346"
for origin in ["https://1xbet.ng", "https://betwinner.ng", "https://22bet.ng", "https://paripesa.ng"]:
    # minimal params
    u = origin + f"/service-api/main-live-feed/v3/gameEvents?gameId={gid}&lng=en&cfView=3&countEvents=250&grMode=4"
    try:
        r = creq.get(u, headers={"Referer": origin + "/", "Accept": "application/json"},
                     impersonate="chrome", timeout=25)
        ok = r.status_code == 200
        j = r.json() if ok else {}
        groups = j.get("eventGroups") or []
        print(f"{origin}: {r.status_code} size={len(r.content)} groups={len(groups)} main_gid={j.get('mainGameId')}")
    except Exception as e:
        print(f"{origin}: FAIL {str(e)[:100]}")
