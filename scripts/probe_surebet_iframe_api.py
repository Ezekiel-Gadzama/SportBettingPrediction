import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

u = "https://sport-iframe.serhjs.xyz/sports/football/events/al-adalah-al-zulfi-sc-20546918?language=en&currency=ngn&seq=last"
t = creq.get(u, impersonate="chrome", timeout=30).text
print("len", len(t))
urls = sorted(set(re.findall(r"https?://[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+", t)))
print("absolute urls:", len(urls))
for x in urls[:60]:
    print("   ", x[:160])
print("crtc count:", t.count("crtc"))
for m in list(re.finditer("crtc", t))[:5]:
    print("  ...", t[max(0, m.start() - 200):m.start() + 200].replace("\n", " ")[:350])
# look for odds numbers? e.g. label "Al-Adalah"
print("Al-Adalah count:", t.count("Al-Adalah"), "| 2.0-ish?")
print("contains 'odds'", t.count("odds"))
