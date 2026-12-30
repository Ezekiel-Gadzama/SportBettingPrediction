import json

raw = open("logs/betgr8_grouplmkt_sample.txt", encoding="utf-8").read()
blocks = raw.split("\n\n")
print("blocks", len(blocks))
for i, b in enumerate(blocks[:4]):
    b = b.strip()
    if not b:
        continue
    prefix = '42["GROUPMKT",'
    if b.startswith(prefix) and b.endswith("]"):
        j = json.loads(b[len(prefix):-1])
        print(f"\n=== block {i} keys:", list(j.keys()))
        for k, v in j.items():
            print("   ", k, type(v).__name__, (len(v) if hasattr(v, "__len__") else ""))
        if "E" in j:
            print("   E sample:", json.dumps(j["E"][0])[:600])
            print("   E list len", len(j["E"]))
        if "MKTBK" in j:
            k0 = next(iter(j["MKTBK"]))
            print("   MKTBK key", k0, json.dumps(j["MKTBK"][k0])[:500])
        if "O" in j:
            k0 = next(iter(j["O"]))
            print("   O key", k0, json.dumps(j["O"][k0])[:400])
        if "LS" in j:
            print("   LS sample:", json.dumps(j["LS"])[:200])
    else:
        print(f"block {i} not GROUPMKT: {b[:100]}")
