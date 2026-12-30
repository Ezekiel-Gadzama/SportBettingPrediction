import sys, time
sys.path.insert(0, ".")
from sportbetting.feeds.match_calendar import active_football
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.feeds.registry import get_feed
from collections import Counter

evs = active_football(hours=24.0, include_live=True)
ev = evs[0]
print("event:", ev.sr_match_id, ev.home, "v", ev.away, "live", ev.is_live)

for bid in (BookmakerId.BCGAME, BookmakerId.BETGR8):
    f = get_feed(bid)
    t0 = time.time()
    try:
        b = f.fetch_market_boards(ev)
        print(f"{bid.value}: {len(b)} boards in {time.time()-t0:.1f}s", dict(Counter(x.market_type for x in b)))
    except Exception as e:
        print(f"{bid.value}: ERR {str(e)[:200]}")
