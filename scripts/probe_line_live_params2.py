import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

base = "https://betwinner.ng/service-api/main-live-feed/v3/gameEvents"
H = {"Referer": "https://betwinner.ng/", "Accept": "application/json, text/plain, */*",
     "Origin": "https://betwinner.ng"}
gid = "783633346"

queries = {
    "exact": "cfView=3&countEvents=250&fcountry=132&gameId={g}&gr=526&grMode=4&lng=en&marketType=1&ref=152",
    "no marketType": "cfView=3&countEvents=250&fcountry=132&gameId={g}&gr=526&grMode=4&lng=en&ref=152",
    "no ref": "cfView=3&countEvents=250&fcountry=132&gameId={g}&gr=526&grMode=4&lng=en&marketType=1",
    "no gr": "cfView=3&countEvents=250&fcountry=132&gameId={g}&grMode=4&lng=en&marketType=1&ref=152",
    "no fcountry": "cfView=3&countEvents=250&gameId={g}&gr=526&grMode=4&lng=en&marketType=1&ref=152",
    "min gameId only": "gameId={g}",
}
for name, q in queries.items():
    u = base + "?" + q.format(g=gid)
    try:
        r = creq.get(u, headers=H, impersonate="chrome", timeout=25)
        print(f"{name:20s} {r.status_code} {len(r.content)}")
    except Exception as e:
        print(f"{name:20s} FAIL {str(e)[:60]}")
