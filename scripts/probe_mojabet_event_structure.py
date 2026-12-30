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
u = "https://mojabet.ng/apg/v0/navigation/sport/widgets/event-content?eventId=20503890"
j = creq.get(u, impersonate="chrome", timeout=25, headers=H).json()
p = j["payload"]
print("payload keys:", list(p.keys()))
for k, v in p.items():
    print("  ", k, type(v).__name__, len(v) if hasattr(v, "__len__") else "")
ev = p.get("event") or {}
print("event keys:", list(ev.keys())[:30])
for key in ("markets", "odds", "marketGroups", "widgets", "content"):
    if key in p:
        print("\n", key, json.dumps(p[key])[:600])
json.dump(j, open("logs/mojabet_event_content_sample.json", "w", encoding="utf-8"), ensure_ascii=False)
