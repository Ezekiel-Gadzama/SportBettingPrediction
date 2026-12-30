import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

data = json.load(open("logs/chrome_cookies.json", encoding="utf-8"))
cookies = data["cookies"]
ua = data["ua"]

sess = creq.Session()
for c in cookies:
    dom = c.get("domain", "")
    if "melbet.ng" in dom or "cvio-digi.com" in dom:
        sess.cookies.set(c["name"], c["value"], domain=dom)

h = {
    "User-Agent": ua,
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://melbet.ng/",
    "Origin": "https://melbet.ng",
}

# 1) test home page (CF)
try:
    r = sess.get("https://melbet.ng/en/live/football/", headers=h, impersonate="chrome", timeout=25)
    print("melbet live page:", r.status_code, len(r.content), "Just a moment" in r.text)
except Exception as e:
    print("melbet page FAIL", str(e)[:120])

# 2) test service-api with a live gameId (783627874 / 783633346)
for gid in ("783627874", "783633346"):
    q = f"cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=526&grMode=4&lng=en&marketType=1&ref=152"
    try:
        r = sess.get("https://melbet.ng/service-api/main-live-feed/v3/gameEvents?" + q,
                     headers=h, impersonate="chrome", timeout=25)
        print(f"melbet service-api gid {gid}: {r.status_code} len={len(r.content)}", r.text[:100].replace("\n", " "))
    except Exception as e:
        print("melbet api FAIL", str(e)[:120])
