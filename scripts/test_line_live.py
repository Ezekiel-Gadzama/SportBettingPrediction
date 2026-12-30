import sys
from collections import Counter
sys.path.insert(0, ".")
from sportbetting.core.bookmakers import BookmakerId
from sportbetting.core.models import EventRef
from sportbetting.feeds.line_feed import line_feed_for, resolve_live_link

home, away = "Al-Seeb Sports Club", "Al-Shabab Barka"
res = resolve_live_link(home, away)
print("live resolve:", res)

ev = EventRef.from_sr_event_id("0", home, away, is_live=True)
for bid in (BookmakerId.ONEXBET, BookmakerId.BETWINNER, BookmakerId.TWOBET, BookmakerId.PARIPESA, BookmakerId.MELBET):
    f = line_feed_for(bid)
    try:
        boards = f.fetch_market_boards(ev)
        print(bid.value, "boards:", len(boards), dict(Counter(b.market_type for b in boards)))
        # show a couple of sample boards
        for b in boards[:4]:
            print("    ", b.market_type, b.specifier, {k: round(v[bid].decimal_odds, 3) for k, v in b.outcomes.items()})
        print("    match_url:", f.match_url(ev))
    except Exception as e:
        print(bid.value, "ERR", str(e)[:200])
