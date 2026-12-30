"""One OddsFeed per bookmaker — SportyBet is calendar-only via match_calendar.py."""
from __future__ import annotations

from sportbetting.core.bookmakers import BOOKMAKERS, BookmakerId
from sportbetting.feeds.attempt_feed import AttemptOddsFeed
from sportbetting.feeds.bcgame_feed import BCGameOddsFeed
from sportbetting.feeds.betgr8_feed import BetGr8OddsFeed
from sportbetting.feeds.altenar_feed import altenar_feed_for
from sportbetting.feeds.betway_feed import BetWayOddsFeed
from sportbetting.feeds.base import OddsFeed
from sportbetting.feeds.bet9ja_feed import Bet9jaOddsFeed
from sportbetting.feeds.betano_feed import BetanoOddsFeed
from sportbetting.feeds.betking_feed import BetKingOddsFeed
from sportbetting.feeds.betpawa_feed import BetPawaOddsFeed
from sportbetting.feeds.fortebet_feed import ForteBetOddsFeed
from sportbetting.feeds.line_feed import line_feed_for
from sportbetting.feeds.livescorebet_feed import LivescoreBetOddsFeed
from sportbetting.feeds.mozzart_feed import MozzartOddsFeed
from sportbetting.feeds.msport_feed import MSportOddsFeed
from sportbetting.feeds.uof_multi_feed import MultiUOFOddsFeed

_UOF_MULTI = {
    BookmakerId.SPORTYBET,
    BookmakerId.N1BET,
}

_LINE = {
    BookmakerId.ONEXBET,
    BookmakerId.MELBET,
    BookmakerId.TWOBET,
    BookmakerId.BETWINNER,
    BookmakerId.PARIPESA,
}

_ATTEMPT_NOTES = {
    BookmakerId.BETPAWA: "Next.js site — capture mobile BFF from browser network",
    BookmakerId.BLAZE: "Sportsbook likely login-gated",
    BookmakerId.WINLINE: "wss data_ng binary — decimal odds parser not implemented",
}


def get_feed(book_id: BookmakerId) -> OddsFeed:
    if book_id == BookmakerId.MSPORT:
        return MSportOddsFeed()
    if book_id == BookmakerId.MOZZARTBET:
        return MozzartOddsFeed()
    if book_id == BookmakerId.BETANO:
        return BetanoOddsFeed()
    if book_id == BookmakerId.LIVESCOREBET:
        return LivescoreBetOddsFeed()
    if book_id == BookmakerId.BETWAY:
        return BetWayOddsFeed()
    if book_id == BookmakerId.BET9JA:
        return Bet9jaOddsFeed()
    if book_id in (BookmakerId.NAIRABET, BookmakerId.ACCESSBET):
        return altenar_feed_for(book_id)
    if book_id == BookmakerId.FORTEBET:
        return ForteBetOddsFeed()
    if book_id == BookmakerId.BETKING:
        return BetKingOddsFeed()
    if book_id == BookmakerId.BETPAWA:
        return BetPawaOddsFeed()
    if book_id == BookmakerId.BCGAME:
        return BCGameOddsFeed()
    if book_id == BookmakerId.BETGR8:
        return BetGr8OddsFeed()
    if book_id in _LINE:
        return line_feed_for(book_id)
    if book_id in _UOF_MULTI:
        return MultiUOFOddsFeed(BOOKMAKERS[book_id])
    if book_id in _ATTEMPT_NOTES:
        return AttemptOddsFeed(BOOKMAKERS[book_id], probe_note=_ATTEMPT_NOTES[book_id])
    return AttemptOddsFeed(BOOKMAKERS[book_id], probe_note="not wired")


def build_feeds(
    book_ids: list[BookmakerId] | None = None,
    *,
    for_odds_only: bool = True,
) -> dict[BookmakerId, OddsFeed]:
    """All books that supply odds for calendar fixtures (includes SportyBet odds)."""
    ids = book_ids or list(BOOKMAKERS.keys())
    return {bid: get_feed(bid) for bid in ids}