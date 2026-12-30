import json
from collections import Counter

raw = open("logs/betgr8_grouplmkt_sample.txt", encoding="utf-8").read().split("\n\n")[0]
prefix = '42["GROUPMKT",'
j = json.loads(raw[len(prefix):-1])
O = j["O"]
print("events with O:", len(O))
c = Counter()
for eid, od in O.items():
    for k in od:
        c[k] += 1
print("top O keys:", c.most_common(20))
print("MKT list (id, name):", [(m.get("id"), m.get("n")) for m in j.get("MKT", [])][:25])
print("C list sample:", str(j.get("C", [])[:2])[:300])
print("T list sample:", str(j.get("T", [])[:1])[:300])
print("MKTBK ids:", list(j.get("MKTBK", {}).keys()))
