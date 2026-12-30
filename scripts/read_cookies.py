import os
import sqlite3
import sys

local = os.environ.get("LOCALAPPDATA", "")
base = os.path.join(local, "Google", "Chrome", "User Data", "Default")
candidates = [
    os.path.join(base, "Network", "Cookies"),
    os.path.join(base, "Cookies"),
]

domains = ["cvio-digi.com", "melbet.ng", "1xbet.ng", "betano.ng", "betpawa.ng",
           "22bet.ng", "betwinner.ng", "paripesa.ng"]

for path in candidates:
    if not os.path.exists(path):
        continue
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        total = con.execute("select count(*) as c from cookies").fetchone()["c"]
        print(f"total cookies in {path}: {total}")
        for d in domains:
            rows = con.execute(
                "select host_key, name, length(encrypted_value) as len from cookies "
                "where host_key like ? order by host_key, name",
                (f"%{d}%",),
            ).fetchall()
            if rows:
                print(f"--- {d} ---")
                for r in rows:
                    print(f"    {r['host_key']:40s} {r['name']:30s} len={r['len']}")
            else:
                print(f"--- {d}: NO COOKIES ---")
        con.close()
        break
    except Exception as e:
        print(f"{path}: {str(e)[:80]}")
