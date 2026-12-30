import sys, time
sys.path.insert(0, ".")
from sportbetting.feeds.match_calendar import active_football
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.feeds.registry import get_feed

t0 = time.time()
evs = active_football(hours=24.0, include_live=True)
print(f"calendar: {len(evs)} events in {time.time()-t0:.1f}s")
for e in evs[:15]:
    print(" ", e.sr_match_id, "|", e.home, "v", e.away, "| live", e.is_live, "| ts", e.start_ts_ms)
print("live count:", sum(1 for e in evs if e.is_live))

for bid in (BookmakerId.BCGAME, BookmakerId.BETGR8):
    f = get_feed(bid)
    ok = 0
    t0 = time.time()
    for e in evs[:15]:
        try:
            rid = f.resolve_event_id(e)
        except Exception as ex:
            rid = f"ERR {str(ex)[:60]}"
        print(f"  {bid.value}: {e.home} v {e.away} -> {rid}")
        if rid and not str(rid).startswith("ERR"):
            ok += 1
    print(f"{bid.value} resolved {ok}/15 in {time.time()-t0:.1f}s")
