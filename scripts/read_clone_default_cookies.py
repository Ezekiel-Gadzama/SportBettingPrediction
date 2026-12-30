import sqlite3

path = r"C:\Users\Ezekiel\PycharmProjects\SportBettingPrediction\.chrome_clone\Default\Network\Cookies"
domains = ["cvio-digi.com", "melbet.ng", "1xbet.ng", "betano.ng", "betpawa.ng",
           "22bet.ng", "betwinner.ng", "paripesa.ng", "betgr8", "bc.game", "surebet247",
           "cloudflare.com", "sportradar"]

con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
con.row_factory = sqlite3.Row
total = con.execute("select count(*) as c from cookies").fetchone()["c"]
print("total cookies:", total)
for d in domains:
    rows = con.execute(
        "select host_key, name, length(encrypted_value) as len from cookies where host_key like ? order by host_key, name",
        (f"%{d}%",),
    ).fetchall()
    if rows:
        print(f"\n--- {d} ---")
        for r in rows:
            print(f"    {r['host_key']:36s} {r['name']:30s} len={r['len']}")
con.close()
