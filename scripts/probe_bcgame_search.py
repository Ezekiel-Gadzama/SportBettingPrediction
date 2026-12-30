import json
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

brand = "2103509236163162112"
base = "https://api-k-c7818b61-623.sptpub.com"
H = {"Accept": "application/json", "Origin": "https://bc.game", "Referer": "https://bc.game/"}

r = creq.get(f"{base}/api/v2/auth/brand/{brand}/settings", impersonate="chrome", timeout=25, headers=H)
print("settings:", r.status_code, len(r.content))
j = r.json() if r.status_code == 200 else {}
keys = list(j.keys()) if isinstance(j, dict) else []
print("keys:", keys[:40])
print("apiUrl:", j.get("apiUrl"), "brand_id:", j.get("brand_id"), "lang:", j.get("lang"))
tok = j.get("token")
print("token len:", len(tok) if isinstance(tok, str) else None)
if isinstance(tok, str):
    print("token head:", tok[:30])
json.dump({"apiUrl": j.get("apiUrl"), "brand_id": j.get("brand_id"), "lang": j.get("lang"), "token": tok},
          open("logs/bcgame_settings.json", "w", encoding="utf-8"))

# try search endpoint candidates
for u in [
    f"{base}/api/v1/search/query?q=Al-Adalah&lang=en",
    f"{base}/api/v2/search/query?q=Al-Adalah&lang=en",
    f"{base}/api/v3/search/query?q=Al-Adalah&lang=en",
]:
    rr = creq.get(u, impersonate="chrome", timeout=25, headers=H)
    print(rr.status_code, len(rr.content), u[-70:], rr.text[:200].replace("\n", " "))
