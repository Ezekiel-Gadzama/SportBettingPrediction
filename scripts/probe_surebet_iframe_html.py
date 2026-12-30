import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = "https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918?language=en&currency=ngn&seq=last"
r = creq.get(u, impersonate="chrome", timeout=25)
print(r.status_code, len(r.content))
print(r.text[:300].replace("\n", " "))
print("scripts:", re.findall(r'src="([^"]+)"', r.text)[:15])
print("api-like strings:", [x for x in set(re.findall(r'["\']([^"\']*api[^"\']*)["\']', r.text))][:20])
print("links:", re.findall(r'href="([^"]+)"', r.text)[:15])
