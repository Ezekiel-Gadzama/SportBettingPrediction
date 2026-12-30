import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

for origin in ["https://betwinner.ng", "https://1xbet.ng", "https://22bet.ng", "https://paripesa.ng"]:
    try:
        r = creq.get(origin + "/en/live/football/", impersonate="chrome", timeout=25,
                     headers={"Accept": "text/html"})
        print(f"\n{origin}: status={r.status_code} len={len(r.text)}")
        links = re.findall(r"/(\d{9})-[a-z0-9\-]+", r.text)
        print("  game links:", len(set(links)), list(set(links))[:5])
        # try find team slug sample
        m = re.search(r"/en/live/football/(\d+)-[a-z0-9\-]+/(\d{9})-[a-z0-9\-]+", r.text)
        print("  sample full link:", m.group(0) if m else None)
    except Exception as e:
        print(origin, "FAIL", str(e)[:120])
