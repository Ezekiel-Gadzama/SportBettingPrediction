import sys, time
sys.path.insert(0, ".")
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.models import EventRef
from sportbetting.feeds.registry import get_feed

f = get_feed(BookmakerId.BETGR8)
live = EventRef(sr_match_id="77867140", home="Wydad Temara", away="Raja Casablanca", is_live=True)
print("resolve:", f.resolve_event_id(live))
n = 0
t0 = time.time()
for boards in f.stream_market_boards(live, max_seconds=25):
    n += 1
    b = boards[0]
    print(f"  [{time.time()-t0:.1f}s] yield {n}: {b.market_type} {[(k, round(v[BookmakerId.BETGR8].decimal_odds, 2)) for k, v in b.outcomes.items()]}")
    if n >= 5:
        break
print("yields:", n)
