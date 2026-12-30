import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = "https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918?language=en&currency=ngn&seq=last"
t = creq.get(u, impersonate="chrome", timeout=25).text
for needle in ("WSConnectionUrl", "apiHost", "apiKey", "apiHosts", "wsUrl", "WS_URL"):
    idxs = [m.start() for m in re.finditer(re.escape(needle), t)]
    print(needle, "count", len(idxs))
    for i in idxs[:3]:
        print("   ...", t[max(0, i - 200):i + 250].replace("\n", " ")[:450])
