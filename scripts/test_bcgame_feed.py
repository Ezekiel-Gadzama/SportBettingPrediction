import sys
from collections import Counter
sys.path.insert(0, ".")
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.models import EventRef
from sportbetting.feeds.registry import get_feed

f = get_feed(BookmakerId.BCGAME)
print("feed:", type(f).__name__, f.capabilities())

live = EventRef(sr_match_id="0", home="Al-Adalah", away="AL Zulfi",
                start_ts_ms=1798641600 * 1000, is_live=True)
print("\nLIVE resolve:", f.resolve_event_id(live))
try:
    b = f.fetch_market_boards(live)
    print("live boards:", len(b), dict(Counter(x.market_type for x in b)))
    for x in b[:4]:
        print("   ", x.market_type, x.specifier, {k: round(v[BookmakerId.BCGAME].decimal_odds, 2) for k, v in x.outcomes.items()})
    print("match_url:", f.match_url(live))
except Exception as e:
    print("LIVE ERR", str(e)[:200])

pre = EventRef(sr_match_id="0", home="Newcastle United", away="Nottingham Forest",
               start_ts_ms=1798659000 * 1000, is_live=False)
print("\nPREM resolve:", f.resolve_event_id(pre))
try:
    b = f.fetch_market_boards(pre)
    print("prematch boards:", len(b), dict(Counter(x.market_type for x in b)))
    print("match_url:", f.match_url(pre))
except Exception as e:
    print("PREM ERR", str(e)[:200])
