"""Candidate factsCenter bases per UOF-brand book (from page / bundle probes)."""
from __future__ import annotations

from sportbetting.core.bookmakers import BookmakerId

# Each entry: (api_base, odds_ws_url or None)
UOF_CANDIDATES: dict[BookmakerId, list[tuple[str, str | None]]] = {
    BookmakerId.SPORTYBET: [
        ("https://www.sportybet.com/api/ng", "wss://alive-ng.sportybet.com/socket.io/?EIO=3&transport=websocket"),
    ],
    BookmakerId.BET9JA: [
        ("https://sports.bet9ja.com/api/ng", "wss://alive-ng.bet9ja.com/socket.io/?EIO=3&transport=websocket"),
        ("https://sports.bet9ja.com/api", "wss://alive-ng.bet9ja.com/socket.io/?EIO=3&transport=websocket"),
        ("https://web.bet9ja.com/api/ng", None),
    ],
    BookmakerId.BETKING: [
        ("https://www.betking.com/api/ng", "wss://alive-ng.betking.com/socket.io/?EIO=3&transport=websocket"),
        ("https://website-api-betking.betagy.services/api/ng", None),
        ("https://frontend-api.betagy.services/api/ng", None),
    ],
    BookmakerId.N1BET: [
        ("https://n1bet.ng/api/ng", None),
        ("https://www.n1bet.ng/api/ng", None),
    ],
}