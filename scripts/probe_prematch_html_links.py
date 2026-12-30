import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

for u in ["https://1xbet.ng/en/line/football/", "https://22bet.ng/en/line/football/"]:
    r = creq.get(u, impersonate="chrome", timeout=25)
    print("\n", u, r.status_code, len(r.text))
    links = re.findall(r'href="([^"]*line/football[^"]*)"', r.text)
    print("hrefs:", len(links))
    for x in links[:12]:
        print("  ", x[:200])
