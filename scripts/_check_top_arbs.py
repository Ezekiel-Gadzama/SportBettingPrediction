import sys
sys.path.insert(0, ".")
from sportbetting.arbitrage.store import OpportunityStore

s = OpportunityStore()
rows = s.con.execute(
    "select home, away, market_type, profit_pct, duration_sec, detected_at "
    "from arb_opportunities where profit_pct > 50 order by profit_pct desc limit 10"
).fetchall()
for r in rows:
    print(f"{r[3]:.1f}%  {r[0]} v {r[1]}  {r[2]}  duration_sec={r[4]}  detected_at={r[5]}")
s.close()
