import json
import re

j = json.load(open("logs/mojabet_qwik_state.json", encoding="utf-8"))
objs = j["objs"]
REF = re.compile(r"^[0-9a-z]+$")


def dec(x, seen=None, depth=0):
    if depth > 60:
        return x
    if isinstance(x, str) and REF.match(x) and x:
        try:
            i = int(x, 36)
        except ValueError:
            return x
        if 0 <= i < len(objs):
            return dec(objs[i], seen, depth + 1)
        return x
    if isinstance(x, list):
        return [dec(v, seen, depth + 1) for v in x]
    if isinstance(x, dict):
        return {k: dec(v, seen, depth + 1) for k, v in x.items()}
    return x


o = objs[108]
print("dict108 resolved keys:")
d = dec(o)
print(json.dumps(d)[:1000])
mk = d.get("markets")
print("\nmarkets type", type(mk), (len(mk) if hasattr(mk, "__len__") else ""))
print(str(mk)[:800])
