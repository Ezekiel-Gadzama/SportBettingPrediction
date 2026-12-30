import json
from urllib.request import urlopen

try:
    data = json.load(urlopen("http://127.0.0.1:9222/json/list", timeout=5))
except Exception as e:
    print("FAIL", str(e)[:200])
    raise SystemExit(1)

for t in data:
    if t.get("type") in ("page", "tab"):
        print(f"[{t.get('id','')[:8]}] {t.get('url','')[:160]}")
        print(f"        title: {t.get('title','')[:100]}")
