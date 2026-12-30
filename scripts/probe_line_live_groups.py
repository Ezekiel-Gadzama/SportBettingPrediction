import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

url = ("https://betwinner.ng/service-api/main-live-feed/v3/gameEvents"
       "?cfView=3&countEvents=250&fcountry=132&gameId=783633346&gr=526&grMode=4&lng=en&marketType=1&ref=152")
h = {"Referer": "https://betwinner.ng/", "Accept": "application/json, text/plain, */*",
     "Origin": "https://betwinner.ng"}
r = creq.get(url, headers=h, impersonate="chrome", timeout=25)
j = r.json()

sg = (j.get("subGamesForMainGame") or [{}])[0]
groups = sg.get("eventGroups") or []
print("subGames:", len(j.get("subGamesForMainGame") or []), "| groups:", len(groups))
print("subgame keys:", list(sg.keys()))
print("group keys:", list(groups[0].keys()) if groups else None)
print("group ids:", [g.get("groupId") for g in groups][:60])

# print a few representative groups fully (small)
for g in groups[:3]:
    print("\ngroupId", g.get("groupId"), "keys:", list(g.keys()))
    print(json.dumps(g, ensure_ascii=False)[:1200])

# find a group with a line param (e.g. groupId 17 totals)
for g in groups:
    if g.get("groupId") in (17, 2, 19):
        print("\nSAMPLE groupId", g.get("groupId"), json.dumps(g, ensure_ascii=False)[:1200])
        break
