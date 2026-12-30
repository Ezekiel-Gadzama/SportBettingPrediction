import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
event = "2749337527222579225"
u = f"https://api-k-c7818b61-623.sptpub.com/api/v4/live/brand/{brand}/event/en/{event}"
r = creq.get(u, impersonate="chrome", timeout=25,
             headers={"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"})
j = r.json()
print("top keys:", list(j.keys())[:40])
print(json.dumps(j, ensure_ascii=False)[:2000])
