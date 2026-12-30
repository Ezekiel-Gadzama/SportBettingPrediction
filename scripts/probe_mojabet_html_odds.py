import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

H = {
    "Accept": "text/html,application/xhtml+xml",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
}
u = "https://mojabet.ng/en/sports/football/events/al-jazira-club-baniyas-club-20503890"
r = creq.get(u, impersonate="chrome", timeout=25, headers=H)
t = r.text
print(r.status_code, len(t))
i = t.find("Full-time result")
print("context:", t[max(0, i - 300):i + 500].replace("\n", " ")[:800])
for needle in ("1.10", "8.00", "26.00", "Al-Jazira"):
    print(needle, t.count(needle))
# look for embedded json script types
for m in re.finditer(r'<script[^>]*type="([^"]+)"', t):
    print("script type:", m.group(1)[:80])
