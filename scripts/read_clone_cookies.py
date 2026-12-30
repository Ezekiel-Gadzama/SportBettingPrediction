import os
import sqlite3

local = os.environ.get("LOCALAPPDATA", "")
base = r"C:\Users\Ezekiel\PycharmProjects\SportBettingPrediction\.chrome_clone"
candidates = [
    os.path.join(base, "Network", "Cookies"),
    os.path.join(base, "Cookies"),
]

domains = ["cvio-digi.com", "melbet.ng", "1xbet.ng", "betano.ng", "betpawa.ng",
           "22bet.ng", "betwinner.ng", "paripesa.ng", "betgr8", "bc.game", "surebet247"]

for path in candidates:
    if not os.path.exists(path):
        continue
    try:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        total = con.execute("select count(*) as c from cookies").fetchone()["c"]
        print(f"total cookies: {total}")
        for d in domains:
            rows = con.execute(
                "select host_key, name, length(encrypted_value) as len, length(value) as vlen from cookies where host_key like ? order by host_key, name",
                (f"%{d}%",),
            ).fetchall()
            if rows:
                print(f"\n--- {d} ---")
                for r in rows:
                    print(f"    {r['host_key']:36s} {r['name']:28s} len={r['len']} vlen={r['vlen']}")
        con.close()
        break
    except Exception as e:
        print(f"{path}: {str(e)[:80]}")
