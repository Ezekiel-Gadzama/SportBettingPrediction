"""
How bookmakers key the same real-world match.

**Canonical key** for this project is Sportradar ``sr:match:<numeric>`` from the
SportyBet upcoming calendar when present. Cross-book merge always uses that
``EventRef``; native ids are only for reaching each site's API.

Typical patterns (Nigeria football):

| Pattern | Books | Resolution |
|---------|-------|------------|
| Sportradar UOF ``eventId`` | SportyBet, Bet9ja, BetKing, N1Bet, MSport (detail) | Same numeric id when on UOF; still verify team names on response |
| Betradar id on custom APIs | BetWay (often in event payload), Mozzart | Search lists for ``sr:match:`` or ``betradarId``; else team names |
| Internal numeric id | 1xBet, MelBet, 22Bet, BetWinner (Line ``GetGameZip``) | **Different id** — resolve via URL slug / team names on line HTML |
| Kaizen / own id | Betano | **Different id** — list endpoints + team names (+ kickoff) |
| Gateway id | LivescoreBet, BetPawa | **Often different** — catalog search by teams + start time |
| Binary WS | Winline | May carry sr id in payload; odds leg still TBD |

When a feed returns markets, ``boards_from_uof_event(..., canonical_event=…)`` forces
merged boards onto the calendar fixture even if the JSON ``eventId`` differs.
"""
from __future__ import annotations

from enum import Enum

from sportbetting.core.bookmakers import BookmakerId


class FixtureIdKind(str, Enum):
    SPORT_RADAR = "sportradar"  # native API uses sr:match or same numeric id
    TEAM_AND_TIME = "team_and_time"  # list search + fuzzy teams (+ optional kickoff)
    INTERNAL_OTHER = "internal"  # book-specific id unrelated to sr


# Primary resolution strategy per book (feeds may layer fallbacks).
FIXTURE_ID_KIND: dict[BookmakerId, FixtureIdKind] = {
    BookmakerId.SPORTYBET: FixtureIdKind.SPORT_RADAR,
    BookmakerId.BET9JA: FixtureIdKind.SPORT_RADAR,
    BookmakerId.BETKING: FixtureIdKind.SPORT_RADAR,
    BookmakerId.N1BET: FixtureIdKind.SPORT_RADAR,
    BookmakerId.MSPORT: FixtureIdKind.SPORT_RADAR,
    BookmakerId.BETWAY: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.MOZZARTBET: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.BETANO: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.LIVESCOREBET: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.BETPAWA: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.ONEXBET: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.MELBET: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.TWOBET: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.BETWINNER: FixtureIdKind.TEAM_AND_TIME,
    BookmakerId.WINLINE: FixtureIdKind.SPORT_RADAR,
    BookmakerId.BLAZE: FixtureIdKind.TEAM_AND_TIME,
}


def uses_sportradar_native(book: BookmakerId) -> bool:
    return FIXTURE_ID_KIND.get(book) == FixtureIdKind.SPORT_RADAR