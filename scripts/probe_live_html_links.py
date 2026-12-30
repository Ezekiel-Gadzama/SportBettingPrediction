import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

r = creq.get("https://betwinner.ng/en/live/football/", impersonate="chrome", timeout=25)
print("status", r.status_code, "len", len(r.text))
links = re.findall(r'href="([^"]*live/football[^"]*)"', r.text)
print("hrefs:", len(links))
for x in links[:8]:
    print("  ", x[:200])
