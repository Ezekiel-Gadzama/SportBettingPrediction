import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

d = json.load(open("logs/hard_books_push_capture2.json", encoding="utf-8"))

print("=== betgr8 api (non-static) ===")
for a in d.get("betgr8", {}).get("apis", []):
    if "storage.betgr8.com" in a or "google" in a or "analytics" in a or "doubleclick" in a:
        continue
    print("   ", a[:180])

print("\n=== BC.Game api test ===")
h = {"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"}
brand = "2103509236163162112"
event = "2749337527222579225"
for u in [
    f"https://api-k-c7818b61-623.sptpub.com/api/v5/live/brand/{brand}/en/0",
    f"https://api-k-c7818b61-623.sptpub.com/api/v4/live/brand/{brand}/event/en/{event}",
    f"https://api-k-c7818b61-623.sptpub.com/api/v3/descriptions/brand/{brand}/markets/en",
]:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25, headers=h)
        print(r.status_code, len(r.content), u[:110])
        print("   head:", r.text[:200].replace("\n", " "))
    except Exception as e:
        print("FAIL", str(e)[:100])

print("\n=== surebet247 iframe target ===")
from urllib.request import urlopen
try:
    for p in json.load(urlopen("http://127.0.0.1:9222/json/list")):
        if "serhjs" in p.get("url", "") or p.get("type") == "iframe":
            print(p.get("type"), p.get("url", "")[:160])
except Exception as e:
    print("cdp list fail", str(e)[:80])
