import json
import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {
    "Accept": "application/json",
    "X-Api-Key": "c6089fae-368f-404e-a54b-e1634f4b8519",
    "X-Application-Id": "fef7252f-e97f-4375-85f8-cf649572b99e",
    "X-Host": "mojabet.ng", "X-Timezone": "Europe/Moscow", "X-Language": "en",
    "X-Channel": "MOBILE_WEB", "X-Platform": "web-mobile", "Content-Type": "application/json",
    "Origin": "https://mojabet.ng",
    "Referer": "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890",
}
r = creq.get("https://mojabet.ng/en/events/al-jazira-club-baniyas-club-20503890/q-data.json",
             impersonate="chrome", timeout=25, headers=H)
t = r.text
print("qdata", r.status_code, len(t))
uuids = sorted(set(re.findall(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", t)))
print("uuids:", len(uuids), uuids[:20])
for uu in uuids[:12]:
    try:
        w = creq.get(f"https://mojabet.ng/apg/v0/widgets/v1/widgets/{uu}", impersonate="chrome", timeout=20, headers=H)
        j = w.json() if w.status_code == 200 else {}
        print("  ", uu[:8], w.status_code, j.get("name"), j.get("type"))
    except Exception as e:
        print("  err", uu[:8], str(e)[:60])
