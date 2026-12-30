import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = ("https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918"
     "?language=en&currency=ngn&seq=last&q-data.json")
r = creq.get(u, impersonate="chrome", timeout=30)
t = r.text
print(r.status_code, len(t))
for k in ("Al-Adalah", "Al-Zulfi", "Full-time", "1X2", "Over", "odds", "marketName", "outcome", "coefficient"):
    print(" ", k, t.count(k))
i = t.find("market")
print(t[i - 100:i + 400].replace("\n", " ")[:500])
# find any script json
for m in list(re.finditer(r'<script[^>]*type="([^"]+)"', t))[:10]:
    print("script type:", m.group(1)[:60])
