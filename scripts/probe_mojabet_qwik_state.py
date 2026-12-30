import json
import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890"
t = creq.get(u, impersonate="chrome", timeout=25).text
m = re.search(r'<script[^>]*type="qwik/json"[^>]*>(.*?)</script>', t, re.S)
print("found:", bool(m))
if m:
    body = m.group(1)
    print("len", len(body))
    print("head", body[:300])
    print("contains 'Full-time result':", "Full-time result" in body)
    print("contains 'Al-Jazira':", "Al-Jazira" in body)
    try:
        j = json.loads(body)
        print("keys:", list(j.keys())[:20])
        print("objs len:", len(j.get("objs") or []))
    except Exception as e:
        print("json err", str(e)[:200])
