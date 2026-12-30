import sys
sys.path.insert(0, ".")
from sportbetting.feeds.bcgame_feed import BCGameOddsFeed, _name_match
from sportbetting.core.models import EventRef

f = BCGameOddsFeed()
ev = EventRef(sr_match_id="78105468", home="Pwd Bamenda", away="Victoria United Limbe",
              start_ts_ms=1798641000000, is_live=True)
for q in (ev.home, ev.away):
    found = f._search(q)
    ms = [m for m in found if m.get("type") == "match"]
    print(f"\nquery {q!r}: total found {len(found)}, matches {len(ms)}")
    for m in ms[:25]:
        print("   ", m.get("id"), m.get("strings"), m.get("scheduled"), "sport", m.get("parent_sport_id"))
print("\ncandidates:", f._candidates(ev))
print("resolve:", f.resolve_event_id(ev))
