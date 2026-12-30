"""Bookmaker registry for arbitrage (Nigeria-focused URLs)."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Literal

Transport = Literal["websocket", "http", "unknown"]
AuthNeed = Literal["none", "maybe", "required"]


class BookmakerId(str, Enum):
    SPORTYBET = "sportybet"
    BET9JA = "bet9ja"
    BETANO = "betano"
    LIVESCOREBET = "livescorebet"
    BLAZE = "blaze"
    MSPORT = "msport"
    N1BET = "n1bet"
    BETPAWA = "betpawa"
    BETKING = "betking"
    ONEXBET = "1xbet"
    BETWAY = "betway"
    TWOBET = "22bet"
    MELBET = "melbet"
    BETWINNER = "betwinner"
    MOZZARTBET = "mozzartbet"
    WINLINE = "winline"
    SUREBET247 = "surebet247"
    NAIRABET = "nairabet"
    ACCESSBET = "accessbet"
    FORTEBET = "fortebet"
    PARIPESA = "paripesa"
    MOJABET = "mojabet"
    BETGR8 = "betgr8"
    STREETBET = "streetbet"
    BCGAME = "bcgame"
    BET365 = "bet365"
    GINJABET = "ginjabet"
    BETFAIR = "betfair"


@dataclass(frozen=True)
class Bookmaker:
    id: BookmakerId
    display_name: str
    site_url: str
    # UOF / Sportradar-style factsCenter (same shape as SportyBet) when set
    uof_api_base: str | None = None
    odds_ws_url: str | None = None
    default_transport: Transport = "unknown"
    auth_for_odds: AuthNeed = "none"
    notes: str = ""

    @property
    def uses_uof(self) -> bool:
        return bool(self.uof_api_base and self.odds_ws_url)


BOOKMAKERS: dict[BookmakerId, Bookmaker] = {
    BookmakerId.SPORTYBET: Bookmaker(
        id=BookmakerId.SPORTYBET,
        display_name="SportyBet",
        site_url="https://www.sportybet.com/ng/",
        uof_api_base="https://www.sportybet.com/api/ng",
        odds_ws_url="wss://alive-ng.sportybet.com/socket.io/?EIO=3&transport=websocket",
        default_transport="websocket",
        auth_for_odds="none",
        notes="Production ML scraper; factsCenter + alive-ng odds socket.",
    ),
    BookmakerId.BET9JA: Bookmaker(
        id=BookmakerId.BET9JA,
        display_name="Bet9ja",
        site_url="https://sports.bet9ja.com/",
        uof_api_base="https://sports.bet9ja.com/api",
        odds_ws_url="wss://alive-ng.bet9ja.com/socket.io/?EIO=3&transport=websocket",
        default_transport="websocket",
        auth_for_odds="none",
        notes="Same UOF stack as SportyBet (verify hostnames on your network).",
    ),
    BookmakerId.BETKING: Bookmaker(
        id=BookmakerId.BETKING,
        display_name="BetKing",
        site_url="https://www.betking.com/",
        uof_api_base="https://www.betking.com/api",
        odds_ws_url="wss://alive-ng.betking.com/socket.io/?EIO=3&transport=websocket",
        default_transport="websocket",
        auth_for_odds="none",
        notes="UOF-style; confirm regional API prefix (NG).",
    ),
    BookmakerId.MSPORT: Bookmaker(
        id=BookmakerId.MSPORT,
        display_name="Msport",
        site_url="https://www.msport.com/ng/",
        uof_api_base="https://www.msport.com/api/ng",
        odds_ws_url="wss://wsng.msport.com/socket.io/?EIO=4&transport=websocket",
        default_transport="websocket",
        auth_for_odds="none",
        notes="Live list + status WS in sportybet_api; full odds topic TBD in feed adapter.",
    ),
    BookmakerId.MOZZARTBET: Bookmaker(
        id=BookmakerId.MOZZARTBET,
        display_name="MozzartBet",
        site_url="https://www.mozzartbet.ng/",
        default_transport="websocket",
        auth_for_odds="none",
        notes="Custom Socket.IO liveroom; odds from grouped snapshot (mozzart_api).",
    ),
    BookmakerId.BETWAY: Bookmaker(
        id=BookmakerId.BETWAY,
        display_name="BetWay",
        site_url="https://www.betway.com.ng/",
        default_transport="http",
        auth_for_odds="none",
        notes="LiveInPlay REST gives score/clock only today; odds feed needs separate API probe.",
    ),
    BookmakerId.BETPAWA: Bookmaker(
        id=BookmakerId.BETPAWA,
        display_name="BetPawa",
        site_url="https://www.betpawa.ng/",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Adapter stub — probe mobile API / WS on Nigeria VPN.",
    ),
    BookmakerId.ONEXBET: Bookmaker(
        id=BookmakerId.ONEXBET,
        display_name="1xBet",
        site_url="https://1xbet.ng/",
        default_transport="websocket",
        auth_for_odds="maybe",
        notes="Often line-based WS; may block without session cookie.",
    ),
    BookmakerId.MELBET: Bookmaker(
        id=BookmakerId.MELBET,
        display_name="MelBet",
        site_url="https://melbet.ng/",
        default_transport="websocket",
        auth_for_odds="maybe",
        notes="Sibling stack to 1xBet; adapter stub.",
    ),
    BookmakerId.BETWINNER: Bookmaker(
        id=BookmakerId.BETWINNER,
        display_name="BetWinner",
        site_url="https://betwinner.ng/",
        default_transport="websocket",
        auth_for_odds="maybe",
        notes="Sibling stack to 1xBet; adapter stub.",
    ),
    BookmakerId.TWOBET: Bookmaker(
        id=BookmakerId.TWOBET,
        display_name="22Bet",
        site_url="https://22bet.ng/",
        default_transport="websocket",
        auth_for_odds="maybe",
        notes="Sibling stack to 1xBet; adapter stub.",
    ),
    BookmakerId.BETANO: Bookmaker(
        id=BookmakerId.BETANO,
        display_name="Betano",
        site_url="https://www.betano.ng/",
        default_transport="http",
        auth_for_odds="none",
        notes="Kaizen API; may need London egress (see SOURCE_USE_LONDON_FALLBACK).",
    ),
    BookmakerId.LIVESCOREBET: Bookmaker(
        id=BookmakerId.LIVESCOREBET,
        display_name="LivescoreBet",
        site_url="https://www.livescorebet.com/ng/",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Adapter stub.",
    ),
    BookmakerId.BLAZE: Bookmaker(
        id=BookmakerId.BLAZE,
        display_name="Blaze",
        site_url="https://blaze.com/",
        default_transport="unknown",
        auth_for_odds="required",
        notes="Primarily casino; sportsbook odds likely need login — tell user if only path.",
    ),
    BookmakerId.N1BET: Bookmaker(
        id=BookmakerId.N1BET,
        display_name="N1Bet",
        site_url="https://n1bet.ng/",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Adapter stub.",
    ),
    BookmakerId.WINLINE: Bookmaker(
        id=BookmakerId.WINLINE,
        display_name="Winline",
        site_url="https://winline.ru/",
        odds_ws_url="wss://wss.winline.ru/data_ng?client=newsite&nb=true",
        default_transport="websocket",
        auth_for_odds="none",
        notes="Binary data_ng WS (live_runner); score/clock + sr id — odds parsing TBD.",
    ),
    BookmakerId.SUREBET247: Bookmaker(
        id=BookmakerId.SUREBET247,
        display_name="SureBet247",
        site_url="https://surebet247.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Nigeria bookmaker; endpoints TBD.",
    ),
    BookmakerId.NAIRABET: Bookmaker(
        id=BookmakerId.NAIRABET,
        display_name="NairaBet",
        site_url="https://www.nairabet.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Nigeria bookmaker; endpoints TBD.",
    ),
    BookmakerId.ACCESSBET: Bookmaker(
        id=BookmakerId.ACCESSBET,
        display_name="AccessBet",
        site_url="https://www.accessbet.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Nigeria bookmaker; endpoints TBD.",
    ),
    BookmakerId.FORTEBET: Bookmaker(
        id=BookmakerId.FORTEBET,
        display_name="ForteBet",
        site_url="https://www.fortebet.ng/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Africa bookmaker; endpoints TBD.",
    ),
    BookmakerId.PARIPESA: Bookmaker(
        id=BookmakerId.PARIPESA,
        display_name="PariPesa",
        site_url="https://paripesa.ng/",
        default_transport="websocket",
        auth_for_odds="maybe",
        notes="1xBet (Line) mirror — shares the LineFeed/GetGameZip game ids.",
    ),
    BookmakerId.MOJABET: Bookmaker(
        id=BookmakerId.MOJABET,
        display_name="Mojabet",
        site_url="https://mojabet.ng/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Africa bookmaker; endpoints TBD.",
    ),
    BookmakerId.BETGR8: Bookmaker(
        id=BookmakerId.BETGR8,
        display_name="Betgr8",
        site_url="https://www.betgr8.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Nigeria bookmaker; endpoints TBD.",
    ),
    BookmakerId.STREETBET: Bookmaker(
        id=BookmakerId.STREETBET,
        display_name="Streetbet/Ilobet",
        site_url="https://streetbet.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Nigeria bookmaker (ilobet); endpoints TBD.",
    ),
    BookmakerId.BCGAME: Bookmaker(
        id=BookmakerId.BCGAME,
        display_name="BC.Game",
        site_url="https://bc.game/sports",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Crypto sportsbook; sports may need login.",
    ),
    BookmakerId.BET365: Bookmaker(
        id=BookmakerId.BET365,
        display_name="Bet365",
        site_url="https://www.bet365.com/",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Major bookmaker; heavily obfuscated endpoints — may need login.",
    ),
    BookmakerId.GINJABET: Bookmaker(
        id=BookmakerId.GINJABET,
        display_name="Ginjabet",
        site_url="https://ginjabet.com/",
        default_transport="unknown",
        auth_for_odds="none",
        notes="Africa bookmaker; endpoints TBD.",
    ),
    BookmakerId.BETFAIR: Bookmaker(
        id=BookmakerId.BETFAIR,
        display_name="Betfair",
        site_url="https://www.betfair.com/",
        default_transport="unknown",
        auth_for_odds="maybe",
        notes="Exchange (not fixed odds) — different model; API needs session.",
    ),
}

ALL_BOOKMAKER_IDS: tuple[BookmakerId, ...] = tuple(BOOKMAKERS.keys())