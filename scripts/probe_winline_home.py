import re
import sys
sys.path.insert(0, ".")
from curl_cffi import requests as creq

r = creq.get("https://winline.ru/", impersonate="chrome", timeout=20)
t = r.text
print(r.status_code, len(t))
print(t[:400].replace("\n", " ")[:400])
print("scripts:", re.findall(r'src="([^"]+)"', t)[:8])
print("geo words:", [w for w in ("blocked", "block", "region", "geo") if w in t.lower()])
print("title:", re.findall(r"<title>(.*?)</title>", t)[:2])
