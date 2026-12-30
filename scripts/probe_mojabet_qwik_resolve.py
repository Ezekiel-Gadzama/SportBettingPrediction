import json
import re

j = json.load(open("logs/mojabet_qwik_state.json", encoding="utf-8"))
objs = j["objs"]
print("len", len(objs))


def idx(s):
    try:
        v = int(s, 36)
        return v if 0 <= v < len(objs) else None
    except Exception:
        return None


for s in ("1gk", "1gl", "1gm", "2mv", "2mw", "2mx"):
    i = idx(s)
    print(s, "->", i, "->", str(objs[i])[:200] if i is not None else None)

# Find numeric-looking values equal to 110 or 1.1 and their owners
hits = [(i, o) for i, o in enumerate(objs) if o == 110 or o == 1.1 or o == "110" or o == "1.1"]
print("110/1.1 hits:", len(hits), hits[:20])
# find lists that look like markets: arrays of refs with length>=2?
arrs = [(i, o) for i, o in enumerate(objs) if isinstance(o, list) and len(o) >= 3]
print("arrays:", len(arrs), str(arrs[:3])[:300])
# look for a 'markets' key in dict objects
mk = [(i, o) for i, o in enumerate(objs) if isinstance(o, dict) and any("market" in str(k).lower() for k in o)]
print("dict with market keys:", len(mk), str(mk[:3])[:400])
odd = [(i, o) for i, o in enumerate(objs) if isinstance(o, dict) and any(str(k).lower() in ("odd", "odds", "outcome", "price") for k in o)]
print("dict with odd keys:", len(odd), str(odd[:3])[:400])
