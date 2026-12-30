import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json, text/plain, */*", "Referer": "https://mojabet.ng/en/sports/football/live"}
urls = [
    "https://mojabet.ng/apg/v0/navigation/sport/widgets/event-content?eventId=20503890",
    "https://mojabet.ng/en/events/al-jazira-club-baniyas-club-20503890/q-data.json",
    "https://mojabet.ng/apg/v0/navigation/sport/widgets/sport-events",
    "https://mojabet.ng/apg/v0/sport/feed/localization/content-by-event-ids?language=en-NGR&ids=20503890",
]
for u in urls:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
        print("\n", r.status_code, len(r.content), u.split("?")[0][-60:])
        print("  ctype:", r.headers.get("content-type"))
        try:
            j = r.json()
            print("  keys:", list(j.keys())[:15] if isinstance(j, dict) else f"list {len(j)}")
            print("  head:", json.dumps(j)[:300])
        except Exception:
            print("  text head:", r.text[:200].replace("\n", " "))
    except Exception as e:
        print("FAIL", str(e)[:100])
