import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = "https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918&q-data.json"
r = creq.get(u, impersonate="chrome", timeout=30)
t = r.text
print(r.status_code, len(t), r.headers.get("content-type"))
for k in ("Al-Adalah", "Al-Zulfi", "Full-time", "1X2", "marketName", "outcome", "coefficient", "odds"):
    print(" ", k, t.count(k))
print("head:", t[:300].replace("\n", " "))
i = t.find("market")
print(t[i - 100:i + 300].replace("\n", " ")[:400])
