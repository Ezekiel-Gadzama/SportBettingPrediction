import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

for u in ("https://storage.betgr8.com/30/mobile/sportsbook-svelte/js/main.0.260.0.js?v_=1",):
    r = creq.get(u, impersonate="chrome", timeout=25)
    t = r.text
    print("len", len(t), "GROUPMKT count", t.count("GROUPMKT"))
    for m in list(re.finditer("GROUPMKT", t))[:8]:
        print("...", t[max(0, m.start() - 500):m.start() + 500].replace("\n", " ")[:900])
        print("-----")
