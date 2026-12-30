import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

url = ("https://betwinner.ng/service-api/main-live-feed/v3/gameEvents"
       "?cfView=3&countEvents=250&fcountry=132&gameId=783633346&gr=526&grMode=4&lng=en&marketType=1&ref=152")
h = {"Referer": "https://betwinner.ng/en/live/football/32541-oman-professional-league/783633346-al-seeb-sports-club-al-shabab-barka",
     "Accept": "application/json, text/plain, */*",
     "Origin": "https://betwinner.ng"}
try:
    r = creq.get(url, headers=h, impersonate="chrome", timeout=25)
    print("status:", r.status_code, "len:", len(r.content))
    try:
        j = r.json()
        print("top keys:", list(j.keys())[:20])
        s = json.dumps(j)[:600]
        print(s)
    except Exception as e:
        print("not json:", r.text[:300])
except Exception as e:
    print("FAIL:", str(e)[:200])
