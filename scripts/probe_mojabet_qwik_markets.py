import json

j = json.load(open("logs/mojabet_qwik_state.json", encoding="utf-8"))
objs = j["objs"]


def resolve(v):
    if isinstance(v, str):
        try:
            i = int(v, 36)
        except Exception:
            return None
        if 0 <= i < len(objs):
            return objs[i]
    return None


mk = [(i, o) for i, o in enumerate(objs) if isinstance(o, dict) and any("market" in str(k).lower() for k in o)]
print("market dicts:", len(mk))
for i, o in mk[:30]:
    lens = []
    for v in o.values():
        r = resolve(v)
        lens.append(len(r) if hasattr(r, "__len__") else type(r).__name__)
    print(i, str(o)[:160], lens)
