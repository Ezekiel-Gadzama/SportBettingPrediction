import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

base = "https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918"
cands = [
    base + "/q-data.json",
    base + "?q-data.json",
    base + "&q-data.json",
    "https://sport-iframe.serhjs.xyz/q-data.json",
]
for u in cands:
    try:
        r = creq.get(u, impersonate="chrome", timeout=25)
        t = r.text
        print(r.status_code, len(r.content), "|", u[-70:], "| odds:", t.count("odds"), "| market:", t.count("market"))
        if r.status_code == 200 and len(r.content) < 20000:
            print("   head:", t[:200].replace("\n", " "))
    except Exception as e:
        print("ERR", str(e)[:100])
