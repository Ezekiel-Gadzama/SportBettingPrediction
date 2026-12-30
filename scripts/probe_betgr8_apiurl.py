import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

# 1) HTML config
html = creq.get("https://betgr8.com/ng/event/premier-league_newcastle_nottingham-forest/5497176",
                impersonate="chrome", timeout=25).text
for pat in ("apiUrl", "/api/sb", "api_url", "apiBase"):
    print(pat, "count", html.count(pat))
    for m in list(re.finditer(pat, html))[:3]:
        print("   ...", html[max(0, m.start() - 120):m.start() + 200].replace("\n", " ")[:330])

# 2) JS endpoints
main = None
for u in ("https://storage.betgr8.com/30/mobile/sportsbook-svelte/js/main.0.260.0.js?v_=1",):
    try:
        r = creq.get(u, impersonate="chrome", timeout=25)
        print("\nJS status", r.status_code, len(r.content))
        if r.status_code == 200:
            main = r.text
    except Exception as e:
        print("js fail", str(e)[:80])

if main:
    paths = sorted(set(re.findall(r"/api/sb/[A-Za-z0-9_/\-{}.]+", main)))
    print("api/sb endpoints:", paths[:60])
    # context around apiUrl usage
    for m in list(re.finditer("apiUrl", main))[:5]:
        print("  ...", main[max(0, m.start() - 150):m.start() + 200].replace("\n", " ")[:350])
