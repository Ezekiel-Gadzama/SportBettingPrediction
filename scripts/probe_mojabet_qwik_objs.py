import json
import re
import sys
import time
sys.path.insert(0, ".")
from curl_cffi import requests as creq

STATE_PATH = "logs/mojabet_qwik_state.json"
u = "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890"
j = None
try:
    j = json.load(open(STATE_PATH, encoding="utf-8"))
    print("loaded cached state")
except Exception:
    pass
if j is None:
    for attempt in range(5):
        try:
            t = creq.get(u, impersonate="chrome", timeout=30).text
            m = re.search(r'<script[^>]*type="qwik/json"[^>]*>(.*?)</script>', t, re.S)
            j = json.loads(m.group(1))
            json.dump(j, open(STATE_PATH, "w", encoding="utf-8"))
            print("fetched, objects", len(j.get("objs") or []))
            break
        except Exception as e:
            print("attempt", attempt, "fail", str(e)[:80])
            time.sleep(3)
if j is None:
    raise SystemExit("could not fetch state")

objs = j["objs"]
print("objs", len(objs), "refs", len(j.get("refs") or {}), "ctx", type(j.get("ctx")), "subs", type(j.get("subs")))
for needle in ("Full-time result", "Al-Jazira"):
    idx = [i for i, o in enumerate(objs) if isinstance(o, str) and needle in o]
    print("\n", needle, "indices:", idx[:5])
    for i in idx[:2]:
        for k in range(max(0, i - 3), min(len(objs), i + 4)):
            print("    ", k, json.dumps(objs[k])[:250])
print("\nsample objs[0:30]:")
for i in range(30):
    print("   ", i, str(objs[i])[:200])
