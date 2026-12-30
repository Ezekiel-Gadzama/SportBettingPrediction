"""SportyBet (Nigeria, www.sportybet.com) login + single-bet placement via HTTP.

No browser / Selenium: pure ``curl_cffi`` for the SportyBet API and pycryptodome for
the site's AES/RSA request crypto.  Reverse-engineered from the site's own JS
bundles and verified with one real 10 NGN single on 2026-12-26 (see
``_probe/bet_probe/placement_result.json``).

What it does
------------
login()
    POST /api/ng/patron/cipher        -> {"data":{"password": <b64 16-byte AES key>, "ursId": ...}}
    POST /api/ng/patron/accessToken   -> body = b64(IV || AES-128-CBC-PKCS7(
           "username=<phone>&password=<md5_hex(password)>&keepSignedIn=true"))
         headers: ursid, deviceid, content-type: text/plain.
    The response body is encrypted the same way and decrypts to
    {"bizCode":10000,"data":{"accessToken","refreshToken","userId","userCert",...}}.
    The response's Set-Cookie also writes the session cookies (accessToken,
    refreshToken, userId, userCert, ...) into the curl_cffi cookie jar; later calls
    only need that jar (no Authorization header).

place_bet(event_id, market_id, outcome_id, stake)
    1. GET factsCenter/event (productId=3 for pre-match, 1 for live) for fresh
       odds, probability and product.
    2. POST /api/ng/base/cipher with RSA(PKCS#1 v1.5)("password=<urlencoded b64 random 16B>")
       -> data.transId.  The 16 random bytes are the AES key used for the order.
    3. Build the same JSON as the betslip: ticket.selections[].id =
       "uof:<product>/<sportId>/<marketId>/<outcomeId>[?<specifier>]" and
       ticket.bets[0].stake.value = stake * 10000.
    4. Encrypt the JSON with AES-128-CBC/PKCS7 (random IV, body = b64(IV||ct)) and
       POST /api/ng/orders/order  headers: transid, content-type application/json.
       The response is encrypted with the same key; this method decrypts it and
       returns response["data"] on bizCode 10000.

Bet history / outcomes / cash-out (all READ-ONLY except ``cashout_bet``)
    GET /api/ng/orders/order/v2/realbetlist
        isSettled=0 open, 1 settled, 10 all; pageSize / pageNo; optional
        startTime / endTime (epoch milliseconds).
    GET /api/ng/orders/order/realsports/ticketDetail?orderId=<orderId>
        order-level ticket summary + selections (not available for old tickets).
    GET /api/ng/realSportsGame/order?orderId=<orderId>&integrity=full
        per-bet detail list: status, stake, winnings, selections
        (with correctOutcome / scores), combinations, cashOutHistorys.
    GET /api/ng/realSportsGame/cashAbleBets?pageSize=<n>&pageNum=<m>
        cash-out candidates (same shape as openbets); /cashAbleBets/count = count.
    GET /api/ng/realSportsGame/cashAbleBet?version=v2&betId=<betId>&integrity=full
        cash-out quote: isCashable, cashOut.{maxCashOutAmount, availableStake,
        isSupportPartial, coefficient, remainCount, taxRatio, ...}.
    POST /api/ng/realSportsGame/cashOut  {betId, usedStake, isPartial, amount}
        same type-2 AES body encryption as the order; implemented as
        ``cashout_bet(..., dry_run=True by default)``.  Verified live on
        2026-12-26 via the API (bizCode 10000, data {}); full cash-out only.
    winningStatus: 0 Running, 5 Partial Win, 20 Won, 30 Lost, 40 Void, 90 Pending.
    selection status: 0 Ongoing, 1 Won, 2 Lost, 3 Void, 4 Void, 90 Pending.
    A cash-out can show up as "Won" with totalWinnings < totalStake (the bot's
    legacy heuristic); newer detail responses also carry cashOutHistorys.

Usage
-----
    from Database.Get_data.sportybet_api.betting import SportyBetClient

    client = SportyBetClient()              # reads SPORTY_PHONE/SPORTY_PASSWORD from .env
    print(client.get_balance())             # NGN, e.g. 190.36
    sel = client.find_selection("sr:match:72221526", "1", "3")   # 1X2 away (auto product)
    print(sel["odds"], sel["probability"], sel["product"])
    # look before you leap:
    print(client.place_bet("sr:match:72221526", "1", "3", 10, dry_run=True))
    # real placement (one POST; never retried here):
    result = client.place_bet("sr:match:72221526", "1", "3", 10)
    print(result["orderId"])

    # ---- read-only history / outcomes (clean dataclasses) ----
    open_bets = client.get_unsettled_bets()          # isSettled=0
    settled = client.get_settled_bets()              # isSettled=1
    today = client.get_bet_history_range("2026-12-26", "2026-12-26")   # local whole days
    info = client.get_bet_status(result["orderId"])   # ticketDetail + per-bet detail
    print(info.result, info.status, info.stake, info.total_return)
    for bet in info.bets:                             # per-bet (and per-selection) outcome
        print(bet.bet_id, bet.result, [(s.outcome, s.status_label) for s in bet.selections])
    quote = client.get_cashout_quote(info.bet_ids[0]) # read-only
    print(quote.is_cashable, quote.max_cashout_amount)
    # cashout_bet(...) defaults to dry_run=True; dry_run=False POSTs real money
    # (full-cashout path verified live on 2026-12-26).

Notes / caveats
---------------
* stake is in NGN.  The API stores money in units of 1/10000 NGN, so 10 NGN is
  sent as 100000.  SportyBet's football minimum is 10 NGN (the betslip showed
  "min. 10").
* Pre-match selections use product 3 (as shown on the upcoming page); in-play
  selections use product 1.  ``find_selection`` picks the right product from the
  event status when ``product`` is not passed explicitly.
* A market id alone can be ambiguous when several lines exist (e.g. Over/Under
  has one market per specifier).  Pass ``specifier`` (e.g. "total=2.5") then.
* Odds are refreshed right before the order.  If the site says the odds moved
  (or any other bizCode != 10000) a ``SportyBetOrderError`` is raised with
  ``.response`` / ``.biz_code``; this module does not auto-retry / re-post the
  order (that protects against double bets).
* ``place_bet`` does not bypass any account limits; it is simply the same HTTP
  request the betslip UI makes.  Only single bets are built here.
* Depends on ``curl_cffi``, ``pycryptodome`` and ``python-dotenv`` (all in the
  project venv).  The RSA public key and the "uof:" id format come from the
  site JS; if SportyBet changes its front-end they may need re-checking.
* Not thread-safe: reuse one SportyBetClient per thread; the login session is
  kept in ``client.session`` and re-used for all calls.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
import urllib.parse
import uuid
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time as dt_time
from pathlib import Path
from typing import Any

from curl_cffi import requests as creq
from Crypto.Cipher import AES, PKCS1_v1_5
from Crypto.PublicKey import RSA
from Crypto.Util.Padding import pad, unpad

try:  # project root .env (Database/Get_data/sportybet_api/betting.py -> parents[3])
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[3] / ".env")
except Exception:  # pragma: no cover - dotenv is optional if env is set elsewhere
    pass

__all__ = [
    "SportyBetClient", "SportyBetError", "SportyBetOrderError", "NGN_UNITS",
    "BetInfo", "BetSelectionInfo", "BetDetailInfo", "CashoutHistoryEntry",
    "CashoutQuote", "parse_bet", "parse_bets", "parse_bet_detail",
    "ORDER_STATUS_LABELS", "SELECTION_STATUS_LABELS", "DETAIL_STATUS_LABELS",
    "IS_SETTLED_OPEN", "IS_SETTLED_SETTLED", "IS_SETTLED_ALL",
]

BASE = "https://www.sportybet.com"
HOME = BASE + "/ng/"
API = BASE + "/api/ng"
NGN_UNITS = 10_000  # API money unit = 1/10000 NGN

# Mappings from the order-page bundle (06_index, around the realbetlist code):
#   tO = order winningStatus, tW = selection status, tB = bet-detail status.
ORDER_STATUS_LABELS = {0: "Running", 5: "Partial Win", 20: "Won", 30: "Lost", 40: "Void", 90: "Pending"}
SELECTION_STATUS_LABELS = {0: "Ongoing", 1: "Won", 2: "Lost", 3: "Void", 4: "Void", 90: "Pending"}
DETAIL_STATUS_LABELS = {0: "Running", 1: "Won", 2: "Lost", 3: "Void", 4: "Won", 90: "Pending"}
IS_SETTLED_OPEN = 0       # realbetlist isSettled = 0  -> unsettled / running
IS_SETTLED_SETTLED = 1    # realbetlist isSettled = 1  -> settled
IS_SETTLED_ALL = 10       # realbetlist isSettled = 10 -> all (this is the site's "All" tab)

# Public key baked into SportyBet's base bundle (CryptoJS module, "n1"): RSA e=65537.
_RSA_N_HEX = (
    "c207d6f2db3fa03c7545b7e73d97550f30ef5c3019c4ba5f303fe7b1d2059c22"
    "eebde8a8cbd87310e91f84f7ecf697d365dfdb7ad5522b6fb185ea33281cf456"
    "ed845320a2e59cbaf507b1741554a478f7c21e06996018a20f00b0baffc65aee"
    "b3b36193f6992b0f240ce84bce3bc07a4187d5ba5c5543884a6b624aab0507cf"
)
_RSA_E = 0x10001

_BASE_HEADERS = {
    "accept-language": "en",
    "clientid": "web",
    "operid": "2",
    "platform": "web",
    "Origin": BASE,
    "Referer": HOME,
    "Accept": "application/json, text/plain, */*",
}


def _report_factscenter(path: str, err: str | None) -> None:
    """Feed factsCenter/event outcomes into the scrapers' shared cooldown
    (source_breaker) so they back off on 19411 too.  Never blocks a bet."""
    if not path.startswith("/factsCenter/event"):
        return
    try:
        from Database.Get_data.sportybet_api import source_breaker as sb
        if err is None:
            sb.success(sb.FACTSCENTER)
        else:
            sb.failure(sb.FACTSCENTER, RuntimeError(err))
    except Exception:
        pass


class SportyBetError(RuntimeError):
    """Generic SportyBet API failure."""

    def __init__(self, message: str, *, biz_code: int | None = None, response: Any = None,
                 http_status: int | None = None):
        super().__init__(message)
        self.biz_code = biz_code
        self.response = response
        self.http_status = http_status


class SportyBetOrderError(SportyBetError):
    """The order was refused / could not be confirmed.  Never auto-retried."""


def _b64e(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def _b64d(text: str) -> bytes:
    return base64.b64decode(text)


def _aes_encrypt_b64(plain: bytes, key: bytes) -> str:
    """AES-CBC/PKCS7, random IV, returns base64(IV || ciphertext)."""
    if len(key) != 16:
        raise ValueError("SportyBet AES key must be 16 bytes")
    iv = os.urandom(16)
    ct = AES.new(key, AES.MODE_CBC, iv).encrypt(pad(plain, 16))
    return _b64e(iv + ct)


def _aes_decrypt_b64(text: str, key: bytes) -> bytes:
    raw = _b64d(text.strip())
    if len(raw) < 32 or len(raw) % 16:
        raise ValueError("not an AES(IV||ciphertext) payload")
    return unpad(AES.new(key, AES.MODE_CBC, raw[:16]).decrypt(raw[16:]), 16)


def _md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def _rsa_password_body(random16: bytes) -> str:
    """Replicate the bundle's U(): b64(RSA_PKCS1v15('password=' + encodeURIComponent(b64(key))))."""
    plain = "password=" + urllib.parse.quote(_b64e(random16), safe="")
    pub = RSA.construct((int(_RSA_N_HEX, 16), _RSA_E))
    ciphertext = PKCS1_v1_5.new(pub).encrypt(plain.encode("utf-8"))
    return _b64e(ciphertext)


# --------------------------------------------------------------------------- parsing helpers
def _opt_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _opt_int(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _units_to_ngn(value: Any) -> float | None:
    """API money (1/10000 NGN) -> NGN float."""
    v = _opt_float(value)
    return None if v is None else v / NGN_UNITS


def _to_epoch_ms(value: Any, *, end_of_day: bool = False) -> int | None:
    """Turn a time bound into epoch milliseconds for realbetlist startTime/endTime.

    * int/float: epoch seconds (<1e11) or milliseconds.
    * datetime: exact instant; naive datetimes are local system time.
    * date or 'YYYY-MM-DD' string: whole local day (start 00:00 or, for
      ``end_of_day=True``, 23:59:59.999999).
    * ISO datetime string: exact instant (Z / offsets supported).
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError("time bound cannot be bool")
    if isinstance(value, (int, float)):
        v = float(value)
        return int(round(v if abs(v) >= 1e11 else v * 1000))
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        if re.fullmatch(r"-?\d+(?:\.\d+)?", s):
            return _to_epoch_ms(float(s), end_of_day=end_of_day)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
            return _to_epoch_ms(date.fromisoformat(s), end_of_day=end_of_day)
        return _to_epoch_ms(datetime.fromisoformat(s.replace("Z", "+00:00")))
    if isinstance(value, datetime):
        return int(round(value.timestamp() * 1000))
    if isinstance(value, date):
        t = dt_time.max if end_of_day else dt_time.min
        return int(datetime.combine(value, t).timestamp() * 1000)
    raise TypeError(f"unsupported time bound: {type(value).__name__}")


def _classify_result(winning_status: int | None, stake: float | None, total_return: float | None) -> str:
    """Normalise an order winningStatus (+ amounts) to a canonical result string.

    Returns one of: running, pending, won, lost, void, partial_win, cashout, unknown.
    The 'cashout' case is the same heuristic the selenium bot used: SportyBet
    reports a cash-out as Won (20) but with totalWinnings < totalStake.
    """
    ws = winning_status
    if ws == 0:
        return "running"
    if ws == 90:
        return "pending"
    if ws == 5:
        return "partial_win"
    if ws == 40:
        return "void"
    if ws == 30:
        return "lost"
    if ws == 20:
        if stake is not None and total_return is not None and total_return < stake:
            return "cashout"
        return "won"
    return "unknown"


def _detail_result(status_code: int | None, has_cashout_history: bool) -> str:
    """Normalise /realSportsGame/order bet status -> canonical result string."""
    if status_code == 0:
        return "running"
    if status_code == 90:
        return "pending"
    if status_code in (1, 4):
        return "cashout" if has_cashout_history else "won"
    if status_code == 2:
        return "lost"
    if status_code == 3:
        return "void"
    return "unknown"


@dataclass(frozen=True)
class BetSelectionInfo:
    """One selection of an order / bet (clean view of an API selection dict)."""
    event_id: str | None = None
    home: str | None = None
    away: str | None = None
    tournament: str | None = None
    market: str | None = None
    market_id: str | None = None
    outcome: str | None = None
    outcome_id: str | None = None
    odds: float | None = None
    status_code: int | None = None
    status_label: str | None = None
    event_status: int | None = None
    match_status: str | None = None
    start_time_ms: int | None = None
    correct_outcome: str | None = None
    game_score: Any = None
    set_score: Any = None
    point_score: Any = None
    period: str | None = None
    played_seconds: str | None = None


@dataclass(frozen=True)
class CashoutHistoryEntry:
    """One row of /realSportsGame/order -> bets[].cashOutHistorys (money in NGN)."""
    amount: float | None = None
    used_stake: float | None = None
    create_time_ms: int | None = None


@dataclass(frozen=True)
class BetDetailInfo:
    """One bet (sub-bet) from GET /api/ng/realSportsGame/order?orderId=..&integrity=full.

    Money fields are NGN (the API's raw integers are 1/10000 NGN).
    result: running / pending / won / lost / void / cashout / unknown.
    """
    bet_id: str
    order_id: str | None = None
    status_code: int | None = None
    status_label: str | None = None
    result: str = "unknown"
    stake: float | None = None
    original_stake: float | None = None
    winnings: float | None = None
    potential_winnings: float | None = None
    total_odds: float | None = None
    type_code: int | None = None
    combo_type: int | None = None
    is_settled: bool | None = None
    create_time_ms: int | None = None
    currency: str | None = None
    selections: tuple[BetSelectionInfo, ...] = ()
    cashout_history: tuple[CashoutHistoryEntry, ...] = ()

    @property
    def is_cashout(self) -> bool:
        return bool(self.cashout_history)

    @property
    def total_cashed_out(self) -> float:
        return round(sum(e.amount or 0.0 for e in self.cashout_history), 2)


@dataclass(frozen=True)
class BetInfo:
    """Clean order-level view of one row of realbetlist / ticketDetail.

    Fields
    ------
    result : canonical outcome — running, pending, won, lost, void, partial_win,
             cashout or unknown (see _classify_result for the cash-out heuristic).
    status : drop-in for the old Selenium ``SettledBetInfo.status`` vocabulary
             (won/lost/running/unknown).  A cash-out appears as ``won`` here;
             check ``result == 'cashout'`` / ``is_cashout_settle``.
    match_text : 'Home vs Away' (joins multiple selections with ' | ').
    bets : populated by get_bet_status() from /realSportsGame/order: the
           per-bet details incl. per-selection status/correctOutcome and
           cash-out history.
    """
    order_id: str
    short_id: str | None = None
    share_code: str | None = None
    created_at_ms: int | None = None
    stake: float | None = None
    total_return: float | None = None
    potential_winnings: float | None = None
    total_odds: float | None = None
    winning_status: int | None = None
    winning_status_label: str = ""
    result: str = "unknown"
    is_settled: bool = False
    is_cashout_settle: bool = False
    order_type: int | None = None
    combination_size: int | None = None
    currency: str | None = None
    bet_ids: tuple[str, ...] = ()
    selections: tuple[BetSelectionInfo, ...] = ()
    is_history: bool | None = None
    bets: tuple[BetDetailInfo, ...] = ()

    @property
    def status(self) -> str:
        """Legacy Selenium-bot vocabulary: won / lost / running / unknown."""
        if self.winning_status == 20:
            return "won"
        if self.winning_status == 30:
            return "lost"
        if self.winning_status in (0, 90):
            return "running"
        return "unknown"

    @property
    def pnl(self) -> float | None:
        if self.stake is None or self.total_return is None:
            return None
        return round(self.total_return - self.stake, 2)

    @property
    def match_text(self) -> str:
        return " | ".join(
            f"{s.home or ''} vs {s.away or ''}".strip() for s in self.selections if s.home or s.away
        )

    @property
    def has_selection_details(self) -> bool:
        return bool(self.selections)

    @property
    def cashout_history(self) -> tuple[CashoutHistoryEntry, ...]:
        out: list[CashoutHistoryEntry] = []
        for b in self.bets:
            out.extend(b.cashout_history)
        return tuple(out)


@dataclass(frozen=True)
class CashoutQuote:
    """Read-only answer of GET /realSportsGame/cashAbleBet?version=v2&betId=..&integrity=full.

    is_cashable: whether the site currently offers a cash-out for this bet.
    max_cashout_amount / available_stake: NGN.  is_partial_supported etc. from cashOut.
    """
    bet_id: str
    order_id: str | None = None
    is_cashable: bool = False
    max_cashout_amount: float | None = None
    available_stake: float | None = None
    is_partial_supported: bool = False
    coefficient: float | None = None
    remain_count: int | None = None
    max_count: int | None = None
    tax_ratio: float | None = None
    is_fallback_cashout: bool | None = None
    not_cashable_reason: str | None = None
    status: int | None = None
    is_settled: bool | None = None
    currency: str | None = None
    raw: dict = field(default_factory=dict, repr=False, compare=False)


def _parse_selection(s: dict) -> BetSelectionInfo:
    code = _opt_int(s.get("status"))
    return BetSelectionInfo(
        event_id=s.get("eventId"),
        home=s.get("home") or s.get("homeTeamName"),
        away=s.get("away") or s.get("awayTeamName"),
        tournament=s.get("tournamentName"),
        market=s.get("marketDesc") or s.get("marketName"),
        market_id=None if s.get("marketId") is None else str(s.get("marketId")),
        outcome=s.get("outcomeDesc"),
        outcome_id=None if s.get("outcomeId") is None else str(s.get("outcomeId")),
        odds=_opt_float(s.get("odds")),
        status_code=code,
        status_label=SELECTION_STATUS_LABELS.get(code),
        event_status=_opt_int(s.get("eventStatus")),
        match_status=s.get("matchStatus"),
        start_time_ms=_opt_int(s.get("startTime")),
        correct_outcome=s.get("correctOutcome"),
        game_score=s.get("gameScore"),
        set_score=s.get("setScore"),
        point_score=s.get("pointScore"),
        period=s.get("period"),
        played_seconds=s.get("playedSeconds"),
    )


def parse_bets(orders: list[dict] | tuple[dict, ...]) -> list[BetInfo]:
    """Parse the entityList of a realbetlist response (or ticketDetail dicts)."""
    return [parse_bet(o) for o in (orders or []) if isinstance(o, dict)]


def parse_bet(order: dict) -> BetInfo:
    """Order dict (realbetlist row or ticketDetail data) -> clean BetInfo dataclass."""
    ws = _opt_int(order.get("winningStatus"))
    stake = _opt_float(order.get("totalStake"))
    ret = _opt_float(order.get("totalWinnings"))
    is_cashout_settle = bool(ws == 20 and stake is not None and ret is not None and ret < stake)
    return BetInfo(
        order_id=str(order.get("orderId") or ""),
        short_id=None if order.get("shortId") is None else str(order.get("shortId")),
        share_code=order.get("shareCode"),
        created_at_ms=_opt_int(order.get("createTime")),
        stake=stake,
        total_return=ret,
        potential_winnings=_opt_float(order.get("potentialWinnings")),
        total_odds=_opt_float(order.get("totalOdds")),
        winning_status=ws,
        winning_status_label=ORDER_STATUS_LABELS.get(ws, ""),
        result=_classify_result(ws, stake, ret),
        is_settled=ws in (20, 30, 40),
        is_cashout_settle=is_cashout_settle,
        order_type=_opt_int(order.get("orderType")),
        combination_size=_opt_int(order.get("combinationSize")),
        currency=order.get("currency"),
        bet_ids=tuple(str(x) for x in (order.get("betIds") or [])),
        selections=tuple(_parse_selection(s) for s in (order.get("selections") or []) if isinstance(s, dict)),
        is_history=bool(order.get("isHistory")) if "isHistory" in order else None,
    )


def parse_bet_detail(bet: dict) -> BetDetailInfo:
    """One element of GET /api/ng/realSportsGame/order -> BetDetailInfo.

    After a cash-out the API sets ``stake`` to 0 and keeps the real amount in
    ``originalStake`` (bet status 4 "Won"; cashOutHistorys has amount/usedStake).
    ``stake`` here therefore falls back to originalStake when the raw stake is 0,
    and ``original_stake`` is always exposed separately.
    """
    code = _opt_int(bet.get("status"))
    raw_stake = _units_to_ngn(bet.get("stake"))
    original_stake = _units_to_ngn(bet.get("originalStake"))
    stake = original_stake if (not raw_stake and original_stake) else raw_stake
    hist: list[CashoutHistoryEntry] = []
    for h in (bet.get("cashOutHistorys") or []):
        if isinstance(h, dict):
            hist.append(CashoutHistoryEntry(
                amount=_units_to_ngn(h.get("amount")),
                used_stake=_units_to_ngn(h.get("usedStake")),
                create_time_ms=_opt_int(h.get("createTime")),
            ))
    return BetDetailInfo(
        bet_id=str(bet.get("id") or ""),
        order_id=None if bet.get("orderId") is None else str(bet.get("orderId")),
        status_code=code,
        status_label=DETAIL_STATUS_LABELS.get(code, ""),
        result=_detail_result(code, bool(hist)),
        stake=stake,
        original_stake=original_stake,
        winnings=_units_to_ngn(bet.get("winnings")),
        potential_winnings=_units_to_ngn(bet.get("potentialWinnings")),
        total_odds=_opt_float(bet.get("totalOdds")),
        type_code=_opt_int(bet.get("type")),
        combo_type=_opt_int(bet.get("comboType")),
        is_settled=bool(bet.get("isSettled")) if "isSettled" in bet else None,
        create_time_ms=_opt_int(bet.get("createTime")),
        currency=bet.get("currency"),
        selections=tuple(_parse_selection(s) for s in (bet.get("selections") or []) if isinstance(s, dict)),
        cashout_history=tuple(hist),
    )


class SportyBetClient:
    """SportyBet Nigeria API client (login, balance, history, outcomes, cash-out quote, placement)."""

    def __init__(self, phone: str | None = None, password: str | None = None, *,
                 timeout: float = 60.0, auto_login: bool = True):
        self.session = creq.Session(impersonate="chrome")
        self.timeout = timeout
        self.phone = (phone if phone is not None else os.getenv("SPORTY_PHONE") or "").strip()
        self.password = password if password is not None else (os.getenv("SPORTY_PASSWORD") or "")
        self.logged_in: bool = False
        self._trans_key: bytes | None = None
        self._trans_id: str | None = None
        self._trans_ts: float = 0.0
        self.last_order_response: dict | None = None
        if auto_login:
            self.login()

    # ------------------------------------------------------------------ helpers
    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        h = dict(_BASE_HEADERS)
        if extra:
            h.update(extra)
        return h

    def _get_json(self, path: str, params: dict[str, Any] | None = None) -> dict:
        # GET only (no mutation happens on a retry).  The API sometimes answers
        # bizCode 19411 "Rate limit exceeded. Please try again later." during
        # bursts; back off a little and retry twice before surfacing the error.
        attempts = 3
        for attempt in range(attempts):
            r = self.session.get(API + path, params=params, headers=self._headers(), timeout=self.timeout)
            try:
                j = r.json()
            except Exception as exc:  # e.g. XML when Accept is missing (we always send JSON Accept)
                raise SportyBetError(
                    f"GET {path} returned non-JSON ({r.status_code}): {r.text[:200]!r}",
                    http_status=r.status_code,
                ) from exc
            if r.status_code == 200 and j.get("bizCode") == 10000:
                _report_factscenter(path, None)
                return j
            if j.get("bizCode") == 19411:
                _report_factscenter(path, f"bizCode 19411 message {j.get('message')!r}")
            if j.get("bizCode") == 19411 and attempt < attempts - 1:
                time.sleep(4.0 * (attempt + 1))
                continue
            raise SportyBetError(
                f"GET {path} failed: bizCode={j.get('bizCode')} message={j.get('message')!r}",
                biz_code=j.get("bizCode"), response=j, http_status=r.status_code,
            )
        raise AssertionError("unreachable")

    @staticmethod
    def _decode_response(text: str, key: bytes) -> dict | None:
        """Order/accessToken responses are base64 AES; errors may be plain JSON."""
        t = (text or "").strip()
        if not t:
            return None
        try:
            return json.loads(_aes_decrypt_b64(t, key).decode("utf-8"))
        except Exception:
            pass
        try:
            return json.loads(t)
        except Exception:
            return None

    # ------------------------------------------------------------------- login
    def login(self) -> bool:
        """Log in via /patron/cipher + /patron/accessToken and load the session cookies."""
        if not self.phone or not self.password:
            raise SportyBetError("SPORTY_PHONE / SPORTY_PASSWORD are missing (pass them or set .env)")
        s = self.session
        s.get(HOME, timeout=self.timeout)  # locale cookie / normal page warm-up

        c = s.post(
            API + "/patron/cipher",
            headers=self._headers({"content-type": "application/x-www-form-urlencoded; charset=UTF-8"}),
            timeout=self.timeout,
        )
        try:
            cj = c.json()
        except Exception as exc:
            raise SportyBetError(f"patron/cipher non-JSON: {c.status_code} {c.text[:160]!r}") from exc
        if cj.get("bizCode") != 10000 or not cj.get("data"):
            raise SportyBetError(f"patron/cipher failed: {cj.get('bizCode')} {cj.get('message')!r}",
                                 biz_code=cj.get("bizCode"), response=cj, http_status=c.status_code)
        key = _b64d(cj["data"]["password"])
        urs = str(cj["data"]["ursId"])

        form = urllib.parse.urlencode({
            "username": self.phone,
            "password": _md5_hex(self.password),
            "keepSignedIn": "true",
        })
        body = _aes_encrypt_b64(form.encode("utf-8"), key)
        # the cipher response sets device-id/deviceId/usrId; deviceid header mirrors the cookie.
        device = s.cookies.get("device-id") or str(uuid.uuid4())
        a = s.post(
            API + "/patron/accessToken",
            headers=self._headers({"content-type": "text/plain", "ursid": urs, "deviceid": device}),
            data=body,
            timeout=self.timeout,
        )
        aj = self._decode_response(a.text, key)
        if not aj:
            raise SportyBetError(f"patron/accessToken returned undecodable response ({a.status_code})",
                                 response=a.text[:200], http_status=a.status_code)
        if aj.get("bizCode") != 10000:
            raise SportyBetError(f"login rejected: bizCode={aj.get('bizCode')} message={aj.get('message')!r}",
                                 biz_code=aj.get("bizCode"), response=aj, http_status=a.status_code)
        if not s.cookies.get("accessToken"):
            raise SportyBetError("login succeeded but no accessToken cookie was set")
        self.logged_in = True
        return True

    def is_logged_in(self) -> bool:
        j = self._get_json("/patron/isLoggedIn", {"_t": int(time.time() * 1000)})
        return bool(j.get("data"))

    # ------------------------------------------------------------------ account
    def get_balance(self) -> float:
        """Available balance in NGN (float, 2 dp).  API value / 10000."""
        j = self._get_json("/pocket/v1/finAccs/finAcc/userBal/NGN", {"_t": int(time.time() * 1000)})
        return round(float(j["data"]["avlBal"]) / NGN_UNITS, 2)

    def get_account_info(self) -> dict:
        return self._get_json("/patron/account/info", {"_t": int(time.time() * 1000)})["data"]

    def _history_raw(self, *, is_settled: int = 10, page_no: int = 1, page_size: int = 20,
                     start_ms: int | None = None, end_ms: int | None = None) -> dict:
        """One raw page of /orders/order/v2/realbetlist (data dict)."""
        params: dict[str, Any] = {
            "isSettled": str(is_settled), "pageSize": str(page_size),
            "pageNo": str(page_no), "_t": int(time.time() * 1000),
        }
        if start_ms is not None:
            params["startTime"] = str(int(start_ms))
        if end_ms is not None:
            params["endTime"] = str(int(end_ms))
        return self._get_json("/orders/order/v2/realbetlist", params).get("data") or {}

    def get_bet_history(self, *, is_settled: int = 10, page_no: int = 1,
                        page_size: int = 5, start_time_ms: int | None = None,
                        end_time_ms: int | None = None) -> dict:
        """Raw one-page ``{pageSize, pageNo, totalNum, entityList:[...]}``.

        isSettled (the site's Bet History tabs, confirmed by the order-page JS):
            0  = unsettled/open bets     (site tab "Unsettled")
            1  = settled bets            (site tab "Settled")
            10 = all bets                (site tab "All" — also the default)
        Optional startTime/endTime are epoch-millisecond filters (or use
        get_bet_history_range for date/datetime bounds and parsed results).
        """
        return self._history_raw(is_settled=is_settled, page_no=page_no, page_size=page_size,
                                 start_ms=start_time_ms, end_ms=end_time_ms)

    def get_bets(self, *, is_settled: int = 10, page_size: int = 50,
                 max_pages: int | None = None, time_from: Any = None,
                 time_to: Any = None) -> list[BetInfo]:
        """All pages of realbetlist as clean BetInfo dataclasses (no raw dicts).

        time_from / time_to accept date, datetime, ISO string or epoch (s/ms).
        A plain date covers the whole local day (inclusive); datetimes are exact.
        """
        start_ms = _to_epoch_ms(time_from)
        end_ms = _to_epoch_ms(time_to, end_of_day=True)
        if start_ms is not None and end_ms is not None and start_ms > end_ms:
            raise ValueError("time_from is after time_to")
        out: list[BetInfo] = []
        page = 1
        while True:
            data = self._history_raw(is_settled=is_settled, page_no=page, page_size=page_size,
                                     start_ms=start_ms, end_ms=end_ms)
            ents = data.get("entityList") or []
            if not ents:
                break
            out.extend(parse_bets(ents))
            total = _opt_int(data.get("totalNum"))
            if total is not None and len(out) >= total:
                break
            if total is None and len(ents) < page_size:
                break
            if max_pages is not None and page >= max_pages:
                break
            page += 1
        return out

    def get_settled_bets(self, *, page_size: int = 50, max_pages: int | None = None,
                         time_from: Any = None, time_to: Any = None) -> list[BetInfo]:
        """Settled orders (isSettled=1) parsed to BetInfo."""
        return self.get_bets(is_settled=IS_SETTLED_SETTLED, page_size=page_size, max_pages=max_pages,
                             time_from=time_from, time_to=time_to)

    def get_unsettled_bets(self, *, page_size: int = 50, max_pages: int | None = None,
                           time_from: Any = None, time_to: Any = None) -> list[BetInfo]:
        """Open/unsettled orders (isSettled=0) parsed to BetInfo."""
        return self.get_bets(is_settled=IS_SETTLED_OPEN, page_size=page_size, max_pages=max_pages,
                             time_from=time_from, time_to=time_to)

    def get_bet_history_range(self, time_from: Any, time_to: Any, *,
                              is_settled: int = 10, page_size: int = 50,
                              max_pages: int | None = None) -> list[BetInfo]:
        """Orders created inside a time interval (realbetlist startTime/endTime).

        ``time_from``/``time_to``: date or 'YYYY-MM-DD' = whole local days
        (both ends inclusive); datetime / ISO datetime = exact instants;
        numbers = epoch seconds or milliseconds.  Default is_settled=10 (all).
        """
        return self.get_bets(is_settled=is_settled, page_size=page_size, max_pages=max_pages,
                             time_from=time_from, time_to=time_to)

    def find_bets_by_event(self, event_id: str, *, is_settled: int = 10,
                           page_size: int = 50, max_pages: int | None = None) -> list[BetInfo]:
        """Orders that contain a selection for ``event_id`` (e.g. 'sr:match:72221526')."""
        return [b for b in self.get_bets(is_settled=is_settled, page_size=page_size, max_pages=max_pages)
                if any(s.event_id == event_id for s in b.selections)]

    def get_bet_details(self, order_id: str) -> list[BetDetailInfo]:
        """Per-bet details: GET /api/ng/realSportsGame/order?orderId=..&integrity=full.

        Returns one BetDetailInfo per sub-bet with stake/winnings in NGN, status,
        per-selection outcome (status/correctOutcome/scores) and cashOutHistorys.
        This is the endpoint behind the site's "Bet Details" dialog and works for
        both open and settled orders.
        """
        j = self._get_json("/realSportsGame/order", {"orderId": str(order_id), "integrity": "full"})
        data = j.get("data")
        if not isinstance(data, list):
            return []
        return [parse_bet_detail(b) for b in data if isinstance(b, dict)]

    def get_bet_status(self, order_id: str) -> BetInfo | None:
        """Full status/outcome for one order (order details + per-bet detail).

        Tries ticketDetail for the order summary, /realSportsGame/order for the
        per-bet detail, and falls back to the realbetlist row if ticketDetail is
        unavailable (old tickets return bizCode 19999 from ticketDetail).
        Returns None when the order is not found anywhere.
        """
        oid = str(order_id).strip()
        info: BetInfo | None = None
        try:
            tj = self._get_json("/orders/order/realsports/ticketDetail", {"orderId": oid})
            if isinstance(tj.get("data"), dict):
                info = parse_bet(tj["data"])
        except SportyBetError:
            info = None

        bets: list[BetDetailInfo] = []
        try:
            bets = self.get_bet_details(oid)
        except SportyBetError:
            bets = []

        if info is None:
            ent = self.find_order(oid, is_settled=IS_SETTLED_ALL, page_size=20, max_pages=10)
            if ent is not None:
                info = parse_bet(ent)
        if info is None and not bets:
            return None
        if info is None:
            b0 = bets[0]
            info = BetInfo(
                order_id=oid, created_at_ms=b0.create_time_ms, stake=b0.stake,
                total_return=b0.winnings, potential_winnings=b0.potential_winnings,
                total_odds=b0.total_odds, winning_status=None,
                winning_status_label=b0.status_label or "", result=b0.result,
                is_settled=bool(b0.is_settled), is_cashout_settle=b0.is_cashout,
                currency=b0.currency, bet_ids=tuple(b.bet_id for b in bets),
            )
        if bets:
            flat: list[BetSelectionInfo] = []
            for b in bets:
                flat.extend(b.selections)
            info = replace(info, bets=tuple(bets),
                           selections=tuple(flat) if flat else info.selections,
                           bet_ids=info.bet_ids or tuple(b.bet_id for b in bets))
            if any(b.is_cashout for b in bets) and info.result == "won":
                info = replace(info, result="cashout", is_cashout_settle=True)
        return info

    def find_order(self, order_id: str, *, is_settled: int = 10, page_size: int = 20,
                   max_pages: int = 3) -> dict | None:
        """Scan the first ``max_pages`` pages of bet history for ``order_id``."""
        for pg in range(1, max_pages + 1):
            data = self.get_bet_history(is_settled=is_settled, page_no=pg, page_size=page_size)
            for ent in data.get("entityList") or []:
                if str(ent.get("orderId")) == str(order_id):
                    return ent
            ents = data.get("entityList") or []
            if not ents:
                break
            total = _opt_int(data.get("totalNum"))
            if total is not None and pg * page_size >= total:
                break
            if len(ents) < page_size:
                break
        return None

    # ---------------------------------------------------------------- cash-out
    def get_cashout_count(self) -> int:
        """Number of currently cash-out-able bets (GET /realSportsGame/cashAbleBets/count)."""
        j = self._get_json("/realSportsGame/cashAbleBets/count")
        return int((j.get("data") or {}).get("totalNum") or 0)

    def get_cashout_candidates(self, *, page_size: int = 20, page_num: int = 1) -> dict:
        """Raw data of GET /realSportsGame/cashAbleBets?pageSize=..&pageNum=..

        Returns ``{totalNum, cashAbleBets:[{id: betId, orderId, isCashable, stake,
        totalOdds, selectionDescs, ...}], autoCashOuts:[...]}`` (same shape as
        /realSportsGame/openbets).  Use get_cashout_quote(betId) for the offer.
        """
        j = self._get_json("/realSportsGame/cashAbleBets",
                           {"pageSize": str(page_size), "pageNum": str(page_num)})
        return j.get("data") or {}

    def get_cashout_quote(self, bet_id: str) -> CashoutQuote:
        """Read-only cash-out availability/offer for one betId.

        GET /api/ng/realSportsGame/cashAbleBet?version=v2&betId=<betId>&integrity=full
        (betId is ``BetInfo.bet_ids[0]`` / the ``id`` of a cashAbleBets entry).
        It does NOT cash anything out.
        """
        j = self._get_json("/realSportsGame/cashAbleBet", {
            "version": "v2", "betId": str(bet_id), "integrity": "full",
        })
        d = j.get("data") or {}
        co = d.get("cashOut") or {}
        return CashoutQuote(
            bet_id=str(d.get("id") or bet_id),
            order_id=d.get("orderId"),
            is_cashable=bool(co.get("cashoutAvailable", d.get("isCashable", False))),
            max_cashout_amount=_opt_float(co.get("maxCashOutAmount")),
            available_stake=_opt_float(co.get("availableStake")),
            is_partial_supported=bool(co.get("isSupportPartial", False)),
            coefficient=_opt_float(co.get("coefficient")),
            remain_count=_opt_int(co.get("remainCount")),
            max_count=_opt_int(co.get("maxCount")),
            tax_ratio=_opt_float(co.get("taxRatio")),
            is_fallback_cashout=(bool(co["isFallbackCashOut"]) if "isFallbackCashOut" in co else None),
            not_cashable_reason=d.get("notCashableReason"),
            status=_opt_int(d.get("status")),
            is_settled=(bool(d["isSettled"]) if "isSettled" in d else None),
            currency=d.get("currency"),
            raw=d,
        )

    def is_cashout_available(self, bet_id: str) -> bool:
        """True when /realSportsGame/cashAbleBet offers a positive cash-out for bet_id."""
        q = self.get_cashout_quote(bet_id)
        return bool(q.is_cashable and (q.max_cashout_amount or 0) > 0)

    def find_cashout_for_order(self, order_id: str, *, page_size: int = 50,
                               max_pages: int = 10) -> CashoutQuote | None:
        """Scan cashAbleBets for order_id; return its CashoutQuote (or None)."""
        for page in range(1, max_pages + 1):
            data = self.get_cashout_candidates(page_size=page_size, page_num=page)
            bets = data.get("cashAbleBets") or []
            for b in bets:
                if str(b.get("orderId")) == str(order_id) and b.get("id"):
                    return self.get_cashout_quote(str(b["id"]))
            total = _opt_int(data.get("totalNum")) or 0
            if not bets or page * page_size >= total:
                break
        return None

    def cashout_bet(self, bet_id: str, *, amount: float | str | None = None,
                    used_stake: float | str | None = None,
                    is_partial: bool | None = None, dry_run: bool = True) -> dict:
        """Submit a cash-out (REAL MONEY).  ``dry_run=True`` by default → no POST.

        Reversed from the order-page bundle:
            POST /api/ng/realSportsGame/cashOut  (same type-2 AES body cipher as
            /orders/order: fresh /base/cipher transId + key, header ``transid``)
            JSON {betId, usedStake, isPartial, amount}
        Full cash-out (amount=None): isPartial=false, amount=maxCashOutAmount,
        usedStake=availableStake from get_cashout_quote().
        Partial cash-out: pass amount (and used_stake if the UI used one).
        Returns the decrypted response JSON.  Verified live 2026-12-26: bizCode
        10000 with data {} for a 10 NGN live bet; history reported result
        "cashout" ~25 s later.  Full cash-out is tested; partial cash-out is not
        (the quote had isSupportPartial=false).
        """
        q = self.get_cashout_quote(bet_id)
        if not q.is_cashable:
            raise SportyBetError(f"bet {bet_id} is not cash-out-able: {q.not_cashable_reason!r}")
        co = q.raw.get("cashOut") or {}
        max_amt = co.get("maxCashOutAmount")
        avail = co.get("availableStake")
        if amount is None:
            if max_amt is None:
                raise SportyBetError("cash-out quote has no maxCashOutAmount")
            amount = max_amt
            if is_partial is None:
                is_partial = False
            if used_stake is None:
                used_stake = avail
        else:
            if is_partial is None:
                is_partial = bool(q.is_partial_supported) and str(amount) != str(max_amt)
            if used_stake is None:
                used_stake = avail
        payload = {
            "betId": str(bet_id),
            "usedStake": used_stake,
            "isPartial": bool(is_partial),
            "amount": amount,
        }
        if dry_run:
            return {"dry_run": True, "payload": payload}

        trans_id, key = self._fresh_trans_cipher()
        body = _aes_encrypt_b64(
            json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), key
        )
        headers = self._headers({
            "content-type": "application/json;charset=UTF-8",
            "transid": trans_id,
        })
        r = self.session.post(API + "/realSportsGame/cashOut", headers=headers, data=body,
                              timeout=self.timeout)
        resp = self._decode_response(r.text, key)
        if not isinstance(resp, dict):
            raise SportyBetError(f"cashOut returned undecodable response ({r.status_code})",
                                 response=r.text[:500], http_status=r.status_code)
        if resp.get("bizCode") != 10000:
            raise SportyBetError(
                f"cashOut rejected: bizCode={resp.get('bizCode')} message={resp.get('message')!r}",
                biz_code=resp.get("bizCode"), response=resp, http_status=r.status_code,
            )
        return resp

    # ---------------------------------------------------------------- selection
    def _get_event(self, event_id: str, product: int) -> dict:
        j = self._get_json("/factsCenter/event", {
            "eventId": event_id, "productId": str(product), "_t": int(time.time() * 1000),
        })
        data = j.get("data")
        if not isinstance(data, dict):
            raise SportyBetError(f"factsCenter/event returned no data for {event_id}")
        return data

    def find_selection(self, event_id: str, market_id: str | int, outcome_id: str | int | None = None,
                       *, specifier: str | None = None, product: int | None = None) -> dict:
        """Look up a selection and its fresh odds/probability from factsCenter/event.

        product=None: auto — event ``status`` 0 (not started) => product 3
        (pre-match, same as the upcoming page); otherwise product 1 (in-play).
        Ambiguous market ids (e.g. Over/Under lines) need ``specifier``.
        """
        if product is None:
            base = self._get_event(event_id, 1)
            product = 3 if int(base.get("status") or 0) == 0 else 1
            data = base if product == 1 else self._get_event(event_id, product)
        else:
            data = self._get_event(event_id, int(product))

        markets = data.get("markets") or []
        cands = [m for m in markets if str(m.get("id")) == str(market_id)]
        if specifier is not None:
            cands = [m for m in cands if (m.get("specifier") or "") == specifier]
        if not cands:
            raise SportyBetError(f"market {market_id} (specifier={specifier!r}) not found for {event_id} in product {product}")
        if len(cands) > 1:
            specs = sorted({(m.get("specifier") or "") for m in cands})
            raise SportyBetError(
                f"market {market_id} is ambiguous for {event_id} in product {product}; pass specifier= one of {specs[:15]}"
            )
        m = cands[0]
        outcomes = m.get("outcomes") or []
        if outcome_id is None:
            if len(outcomes) != 1:
                raise SportyBetError("outcome_id is required when the market has several outcomes")
            outcome = outcomes[0]
        else:
            listed = [o for o in outcomes if str(o.get("id")) == str(outcome_id)]
            if not listed:
                raise SportyBetError(f"outcome {outcome_id} not found in market {market_id} for {event_id}")
            outcome = listed[0]

        return {
            "eventId": event_id,
            "sportId": (data.get("sport") or {}).get("id") or "sr:sport:1",
            "marketId": str(m.get("id")),
            "outcomeId": str(outcome.get("id")),
            "product": int(m.get("product", product)),
            "specifier": m.get("specifier") or "",
            "odds": str(outcome.get("odds")),
            "probability": str(outcome.get("probability", "")),
            "outcomeDesc": outcome.get("desc"),
            "marketName": m.get("name") or m.get("desc"),
            "homeTeam": data.get("homeTeamName"),
            "awayTeam": data.get("awayTeamName"),
            "startTimeMs": data.get("estimateStartTime"),
            "eventStatus": data.get("status"),
            "marketStatus": m.get("status"),
            "outcomeIsActive": outcome.get("isActive"),
        }

    # ----------------------------------------------------------------- payload
    @staticmethod
    def build_order_payload(selection: dict, stake: float) -> dict:
        """Build the exact JSON the betslip sends to /orders/order (pre-encryption).

        Mirrors the captured UI request for a single:
          {"bizType":1,"ticket":{"selections":[{eventId,id:"uof:...",odds,banker:false,probability}],
           "bets":[{"selectedSystems":[1],"stake":{"value":<stake*10000>}}]},
           "orderType":1,"paymentType":0,"isBonusFactor":false,"subBizType":1,
           "actualPayAmount":<stake*10000>,"loadingShareCode":"","toWin":<stake*odds*10000>}
        """
        stake = float(stake)
        if stake <= 0:
            raise ValueError("stake must be positive (NGN)")
        units = int(round(stake * NGN_UNITS))
        odds_s = str(selection["odds"])
        try:
            odds_f = float(odds_s)
        except Exception as exc:
            raise ValueError(f"bad odds in selection: {odds_s!r}") from exc
        product = int(selection.get("product") or 0)
        spec = selection.get("specifier") or ""
        ident = f"uof:{product}/{selection['sportId']}/{selection['marketId']}/{selection['outcomeId']}"
        if spec:
            ident += "?" + spec
        # same subBizType arithmetic as the bundle for one selection
        sub_biz = (2 if product == 1 else 0) + (1 if product == 3 else 0)
        return {
            "bizType": 1,
            "ticket": {
                "selections": [{
                    "eventId": selection["eventId"],
                    "id": ident,
                    "odds": odds_s,
                    "banker": False,
                    "probability": str(selection.get("probability", "")),
                }],
                "bets": [{"selectedSystems": [1], "stake": {"value": units}}],
            },
            "orderType": 1,
            "paymentType": 0,
            "isBonusFactor": False,
            "subBizType": sub_biz,
            "actualPayAmount": units,
            "loadingShareCode": "",
            "toWin": int(round(units * odds_f)),
        }

    # ---------------------------------------------------------------- order crypto
    def _fresh_trans_cipher(self) -> tuple[str, bytes]:
        """POST /api/ng/base/cipher (RSA-wrapped random key) -> (transId, 16-byte key)."""
        key = os.urandom(16)
        r = self.session.post(
            API + "/base/cipher",
            headers=self._headers({"content-type": "text/plain"}),
            data=_rsa_password_body(key),
            timeout=self.timeout,
        )
        try:
            j = r.json()
        except Exception as exc:
            raise SportyBetError(f"base/cipher non-JSON: {r.status_code} {r.text[:160]!r}") from exc
        if r.status_code != 200 or j.get("bizCode") != 10000 or not j.get("data", {}).get("transId"):
            raise SportyBetError(f"base/cipher failed: {j.get('bizCode')} {j.get('message')!r}",
                                 biz_code=j.get("bizCode"), response=j, http_status=r.status_code)
        trans_id = str(j["data"]["transId"])
        self._trans_key, self._trans_id, self._trans_ts = key, trans_id, time.time()
        return trans_id, key

    # ------------------------------------------------------------------ place
    def place_bet(self, event_id: str, market_id: str | int, outcome_id: str | int,
                  stake: float, *, specifier: str | None = None, product: int | None = None,
                  dry_run: bool = False) -> dict:
        """Place ONE single bet of ``stake`` NGN via POST /api/ng/orders/order.

        Does exactly one order POST (no retry).  On bizCode != 10000 raises
        ``SportyBetOrderError`` whose ``.response`` holds the server reply.
        ``dry_run=True`` returns the plaintext order payload and sends nothing.
        """
        if not self.logged_in:
            self.login()
        selection = self.find_selection(event_id, market_id, outcome_id, specifier=specifier, product=product)
        if str(selection.get("outcomeIsActive", 1)) != "1" or str(selection.get("marketStatus", 0)) != "0":
            raise SportyBetOrderError(f"selection not active: {selection}")
        payload = self.build_order_payload(selection, stake)
        if dry_run:
            return {"dry_run": True, "payload": payload, "selection": selection}

        trans_id, key = self._fresh_trans_cipher()
        body = _aes_encrypt_b64(
            json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), key
        )
        headers = self._headers({
            "content-type": "application/json;charset=UTF-8",
            "transid": trans_id,
        })
        r = self.session.post(API + "/orders/order", headers=headers, data=body, timeout=self.timeout)
        self.last_order_response = self._decode_response(r.text, key)
        resp = self.last_order_response
        if not isinstance(resp, dict):
            raise SportyBetOrderError(
                f"orders/order returned undecodable response ({r.status_code})",
                response=r.text[:500], http_status=r.status_code,
            )
        if resp.get("bizCode") != 10000:
            raise SportyBetOrderError(
                f"order rejected: bizCode={resp.get('bizCode')} message={resp.get('message')!r}",
                biz_code=resp.get("bizCode"), response=resp, http_status=r.status_code,
            )
        data = resp.get("data") or {}
        if isinstance(data, dict):
            data.setdefault("_bizCode", resp.get("bizCode"))
        return data


def main(argv=None):  # tiny read-only CLI (never places a bet)
    import argparse

    ap = argparse.ArgumentParser(description="SportyBet API client (read-only helper CLI)")
    ap.add_argument("--balance", action="store_true", help="print available NGN balance")
    ap.add_argument("--history", action="store_true", help="print open bet history page 1")
    ap.add_argument("--find", nargs=3, metavar=("EVENT_ID", "MARKET_ID", "OUTCOME_ID"),
                    help="look up a selection and print its fresh odds")
    args = ap.parse_args(argv)
    c = SportyBetClient()
    if args.balance:
        print("balance NGN:", c.get_balance())
    if args.history:
        print(json.dumps(c.get_bet_history(), ensure_ascii=False)[:2000])
    if args.find:
        print(json.dumps(c.find_selection(*args.find), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
