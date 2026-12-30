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
}
u = "https://mojabet.ng/apg/v0/widgets/v1/widgets/7bba8763-582a-4d92-be9c-ab2923e66c93"
r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
print(r.status_code, len(r.content))
print(r.text[:500])
try:
    j = r.json()
    print("keys:", list(j.keys())[:20] if isinstance(j, dict) else len(j))
except Exception:
    pass
