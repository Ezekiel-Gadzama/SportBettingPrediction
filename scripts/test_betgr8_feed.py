import sys
from collections import Counter
sys.path.insert(0, ".")
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.models import EventRef
from sportbetting.feeds.registry import get_feed

f = get_feed(BookmakerId.BETGR8)
print("feed:", type(f).__name__, f.capabilities())

# prematch: Newcastle v Nottingham Forest (sr:match:72221552)
pre = EventRef(sr_match_id="72221552", home="Newcastle United", away="Nottingham Forest",
               start_ts_ms=1798659000 * 1000, is_live=False)
print("\nprem resolve:", f.resolve_event_id(pre))
try:
    b = f.fetch_market_boards(pre)
    print("prematch boards:", len(b), dict(Counter(x.market_type for x in b)))
    for x in b[:3]:
        print("   ", x.market_type, x.specifier, list(x.outcomes.items())[:2])
    print("url:", f.match_url(pre))
except Exception as e:
    print("PREM ERR", str(e)[:300])

# live: pick from live index
try:
    live_entries = f._load_live_index()
    e0 = next(e for e in live_entries if str((e.get("p") or {}).get("id", "")).startswith("sr:match:"))
    home, away = [x.strip() for x in e0["n"].split("|v|")]
    sr = e0["p"]["id"].split(":")[-1]
    live = EventRef(sr_match_id=sr, home=home, away=away, start_ts_ms=None, is_live=True)
    print("\nlive event:", e0["id"], home, "v", away, "sr", sr)
    print("live resolve:", f.resolve_event_id(live))
    b = f.fetch_market_boards(live)
    print("live boards:", len(b), dict(Counter(x.market_type for x in b)))
    for x in b[:2]:
        print("   ", x.market_type, x.specifier, list(x.outcomes.items())[:2])
except Exception as e:
    print("LIVE ERR", str(e)[:300])
