import os
import sqlite3

local = os.environ.get("LOCALAPPDATA", "")
edge_base = os.path.join(local, "Microsoft", "Edge", "User Data")
# list profiles
print("=== Edge profiles ===")
for d in os.listdir(edge_base):
    if d.startswith("Profile") or d == "Default":
        print("  ", d)

domains = ["cvio-digi.com", "melbet.ng", "1xbet.ng", "betano.ng", "betpawa.ng",
           "22bet.ng", "betwinner.ng", "paripesa.ng", "betgr8.com", "bc.game", "surebet247"]

for prof in ["Default", "Profile 1", "Profile 2", "Profile 3"]:
    for cfile in [os.path.join(edge_base, prof, "Network", "Cookies"),
                  os.path.join(edge_base, prof, "Cookies")]:
        if not os.path.exists(cfile):
            continue
        try:
            con = sqlite3.connect(f"file:{cfile}?mode=ro", uri=True)
            con.row_factory = sqlite3.Row
            total = con.execute("select count(*) as c from cookies").fetchone()["c"]
            print(f"\n[{prof}] total cookies: {total}")
            for d in domains:
                rows = con.execute(
                    "select host_key, name from cookies where host_key like ? order by host_key, name limit 8",
                    (f"%{d}%",),
                ).fetchall()
                if rows:
                    print(f"  --- {d} ---")
                    for r in rows:
                        print(f"      {r['host_key']:40s} {r['name']}")
            con.close()
        except Exception as e:
            print(f"  {cfile}: {str(e)[:60]}")
