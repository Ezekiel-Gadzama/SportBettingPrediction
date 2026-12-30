import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {
    "Accept": "application/json, text/plain, */*",
    "X-Api-Key": "c6089fae-368f-404e-a54b-e1634f4b8519",
    "X-Application-Id": "fef7252f-e97f-4375-85f8-cf649572b99e",
    "X-Host": "mojabet.ng", "X-Timezone": "Europe/Moscow", "X-Language": "en",
    "X-Channel": "MOBILE_WEB", "X-Platform": "web-mobile", "Content-Type": "application/json",
    "Origin": "https://mojabet.ng",
    "Referer": "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890",
}
u = ("https://mojabet.ng/apg/v0/navigation/sport/widgets/top-parlays"
     "?widgetId=0e0a1bae-47d0-4e7e-a3ef-a645112f27d1"
     "&itemId=474bb9c5-5448-4a6c-85e2-e8ab77d26f3c&context=event&entityIds=20503890")
r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
print(r.status_code, len(r.content))
t = r.text
print("odds:", t.count("odds"), "market:", t.count("market"))
print(t[:500])
try:
    j = r.json()
    print("keys:", list(j.keys())[:20] if isinstance(j, dict) else len(j))
except Exception:
    pass
open("logs/mojabet_markets_widget_sample.json", "w", encoding="utf-8").write(t)
