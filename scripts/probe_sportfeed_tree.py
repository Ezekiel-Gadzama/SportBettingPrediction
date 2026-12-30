import json
import sys
sys.path.insert(0, ".")
import msgpack
from curl_cffi import requests as creq

url = ("https://api.sportfeed-def.com/v3/InitialFeedService/GetTree/"
       "50cf6697-9dfb-4591-bb33-b36fc4245385/2/2/NG")
r = creq.get(url, impersonate="chrome", timeout=25)
print("status", r.status_code, "len", len(r.content))
try:
    obj = msgpack.unpackb(r.content, raw=False, strict_map_key=False)
    print("type:", type(obj))
    if isinstance(obj, dict):
        print("keys:", list(obj.keys())[:30])
        for k, v in list(obj.items())[:5]:
            print("  ", k, type(v), str(v)[:200])
    elif isinstance(obj, list):
        print("len:", len(obj), "first:", str(obj[:1])[:400])
    json.dump(obj, open("logs/sportfeed_tree_sample.json", "w", encoding="utf-8"), default=str, ensure_ascii=False)
except Exception as e:
    print("decode fail:", str(e)[:200])
    print(r.content[:300])
