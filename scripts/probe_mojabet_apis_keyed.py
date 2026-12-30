import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {
    "Accept": "application/json, text/plain, */*",
    "X-Api-Key": "c6089fae-368f-404e-a54b-e1634f4b8519",
    "X-Application-Id": "fef7252f-e97f-4375-85f8-cf649572b99e",
    "X-Host": "mojabet.ng",
    "X-Timezone": "Europe/Moscow",
    "X-Language": "en",
    "X-Channel": "MOBILE_WEB",
    "X-Platform": "web-mobile",
    "Content-Type": "application/json",
    "Origin": "https://mojabet.ng",
    "Referer": "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890",
}
for u in (
    "https://mojabet.ng/apg/v0/navigation/sport/widgets/event-content?eventId=20503890",
    "https://mojabet.ng/apg/v0/navigation/sport/widgets/sport-events?widgetId=1",
    "https://mojabet.ng/apg/v0/navigation/sport/widgets/event-scoreboard?widgetId=3f93329b-acda-4626-bc2a-1d9eef8cd42f&eventId=20503890",
):
    try:
        r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
        print("\n", r.status_code, len(r.content), u[-70:])
        try:
            j = r.json()
            print("  keys:", list(j.keys())[:15] if isinstance(j, dict) else f"list {len(j)}")
            print("  head:", json.dumps(j)[:400])
        except Exception:
            print("  text:", r.text[:200].replace("\n", " "))
    except Exception as e:
        print("FAIL", str(e)[:100])
