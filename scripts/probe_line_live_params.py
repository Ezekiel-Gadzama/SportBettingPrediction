import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

gid = "783633346"
base = "https://betwinner.ng/service-api/main-live-feed/v3/gameEvents"
variants = {
    "add fcountry/gr/ref": f"?gameId={gid}&lng=en&cfView=3&countEvents=250&grMode=4&fcountry=132&gr=526&ref=152",
    "add marketType": f"?gameId={gid}&lng=en&cfView=3&countEvents=250&grMode=4&fcountry=132&gr=526&ref=152&marketType=1",
}
for name, q in variants.items():
    r = creq.get(base + q, headers={"Referer": "https://betwinner.ng/", "Accept": "application/json"},
                 impersonate="chrome", timeout=25)
    print(name, r.status_code, len(r.content), r.text[:200])
