import sys
sys.path.insert(0, ".")
import msgpack
from curl_cffi import requests as creq

url = ("https://api.sportfeed-def.com/v3/InitialFeedService/GetTree/"
       "50cf6697-9dfb-4591-bb33-b36fc4245385/2/2/NG")
r = creq.get(url, impersonate="chrome", timeout=25)
data = r.content
print("len", len(data))

up = msgpack.Unpacker(raw=False, strict_map_key=False)
up.feed(data)
objs = []
for i, o in enumerate(up):
    objs.append(o)
    print("obj", i, type(o), (list(o.keys())[:20] if isinstance(o, dict) else (len(o) if hasattr(o, "__len__") else o)))
    if i >= 3:
        break
print("total unpacked objects:", len(objs))
if objs:
    o = objs[0]
    if isinstance(o, dict):
        for k, v in list(o.items())[:10]:
            print("  ", repr(k), type(v), str(v)[:150])
