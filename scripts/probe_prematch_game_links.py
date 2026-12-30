import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

for u in ["https://1xbet.ng/en/line/football/", "https://22bet.ng/en/line/football/"]:
    r = creq.get(u, impersonate="chrome", timeout=25)
    print("\n", u, r.status_code)
    links = re.findall(r'href="([^"]*?/\d{9}-[^"]*)"', r.text)
    print("game hrefs:", len(links))
    for x in links[:8]:
        print("  ", x[:200])
    # also raw rel
    links2 = re.findall(r'"([^"]*?/\d{9}-[a-z0-9\-]+)"', r.text)
    print("raw links:", len(links2))
    for x in links2[:8]:
        print("  raw", x[:200])
