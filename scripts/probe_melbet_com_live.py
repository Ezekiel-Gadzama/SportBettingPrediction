import json
import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {"Accept": "application/json", "Referer": "https://melbet.com/"}
q = ("cfView=3&countEvents=250&fcountry=132&gameId=783627874&gr=412&grMode=4&lng=en&marketType=1&ref=159")
r = creq.get("https://melbet.com/service-api/main-live-feed/v3/gameEvents?" + q,
             headers=H, impersonate="chrome", timeout=25)
j = r.json()
print("status", r.status_code, "size", len(r.content))
print("top keys:", list(j.keys())[:15])
groups = j.get("eventGroups") or []
print("main groups:", [(g.get("groupId"), len(g.get("events") or [])) for g in groups][:30])
print("subgames:", [(s.get("subGameName"), s.get("period")) for s in j.get("subGamesForMainGame", [])][:12])

# live page links?
for u in ("https://melbet.com/en/live/football/", "https://melbet.com/live/football/"):
    try:
        rr = creq.get(u, impersonate="chrome", timeout=25)
        links = re.findall(r"/(\d{9})-[a-z0-9\-]+", rr.text)
        print(u, rr.status_code, len(rr.content), "links:", len(set(links)), list(dict.fromkeys(links))[:4])
    except Exception as e:
        print("ERR", str(e)[:80])
