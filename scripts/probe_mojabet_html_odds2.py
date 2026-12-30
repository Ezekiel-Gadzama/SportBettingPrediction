import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

t = creq.get("https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890",
             impersonate="chrome", timeout=30).text
print(len(t))
for k in ("1.10", "8.00", "26.00", '1.1"', '8.0"', '26.0"', ">1.10<", "data-odd", "odd="):
    print(repr(k), t.count(k))
i = t.find("Full-time result")
print(t[i - 200:i + 300])
