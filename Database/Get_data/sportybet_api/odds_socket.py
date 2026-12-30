"""SportyBet live-odds push client (socket.io v2 over Engine.IO v3 websocket).

This is the same channel the SportyBet live-match page uses (verified with a CDP
capture of the real page; see ``_probe/api_parity/REALTIME_UPDATE_MECHANISM.md``):

    wss://alive-ng.sportybet.com/socket.io/?EIO=3&transport=websocket
      <- 0{"sid": ..., "pingInterval":25000, "pingTimeout":20000}
      <- 40                                  (socket.io namespace connected)
      -> 42["data",{"type":"reg","data":"{\"devType\":\"WEB\",\"deviceId\":\"<uuid>\",
                                          \"requestId\":1,\"productCode\":7}"}]
      -> 42["data",{"type":"sub","data":"{\"topic\":\"<odds topic>\",\"subType\":\"SUB\",
                                          \"pushType\":\"GROUP\",\"requestId\":2,\"productCode\":7}"}]
      <- 42["data",{"type":"resp","data":"{\"requestId\":2,\"retCode\":1}"}]
      <- 42["data",{"type":"ret","data":"{\"body\":\"<base64>\",\"pushType\":\"GROUP\",\"topic\":\"...\"}"}]
      -> 2   (engine.io ping, every pingInterval)      <- 3 (pong)

The **odds push topic** (built exactly like the page's ``fetchEventDetail``):

    <sportVal>^<categoryVal>^<tournamentId>^<eventId>^<m>^~^~^odds

where:
  * sportVal      = last colon segment of ``event.sport.id``       e.g. "sr:sport:1"      -> "1"
  * categoryVal   = last colon segment of ``event.sport.category.id`` e.g. "sr:category:252" -> "252"
  * tournamentId  = RAW ``event.sport.category.tournament.id``       e.g. "sr:tournament:176"
  * eventId       = RAW ``event.eventId``                            e.g. "sr:match:72759612"
  * m             = 1 if event is live (status != 0), else 3       (page JS: 0==+status ? 3 : 1)

Example: 1^252^sr:tournament:176^sr:match:72759612^1^~^~^odds

Push type: **GROUP** is the only pushType the page uses for odds, and the only one
that delivered data in our tests.  MULTI is accepted (retCode 1) only when a
logged-in accountId is supplied, but then pushed nothing; SPECIAL pushed nothing.
A per-market topic ``...^1^<marketId>^<specifier>^odds`` (``~`` for no
specifier) gives the same GROUP feed for a single market.  No faster mode exists.

Body format (base64 -> JSON array, one market per ret)::

    [topic, sportId, status, name, group, isActive, description, timestampMs,
     ["<outcomeId>#<desc>#<odds>#<active>###<probability>", ...]]

**Cadence** (measured on the real page, Brackley 72759612, 2026-12-26):
  * odds-change driven, NOT a fixed timer: quiet phases ~23-30 s between batches,
    bursts 0.1-5 s around events (same as the scraper CSV's own odds changes:
    median gap 29 s);
  * each batch reaches the client ~0.5-2.0 s after its payload timestamp
    (mean 0.89 s, median 0.79 s) -> updates arrive within ~1-2 s of a change;
  * factsCenter/event is called ONCE by the page on load (no REST polling; the
    endpoint rate-limits at 3 s polling with bizCode 19411).  The page polls
    gismo itself for stats: match_timelinedelta every 4 s,
    stats_match_situation / match_detailsextended every 11 s.

Usage (iterator)::

    from Database.Get_data.sportybet_api import api_data, odds_socket as sbs

    event = api_data.factscenter_event("72759612")      # or a live-list event dict
    sock = sbs.SportyBetSocket()
    sock.subscribe_match(event)                         # odds topic (+ status topics)
    for upd in sock.updates(max_seconds=120):           # parsed market updates
        print(upd["market_key"], upd["name"], upd["odds"])
    # or grouped by payload timestamp (one "batch"):
    for batch in sock.odds_batches(max_seconds=120):
        print(batch["timestamp_ms"], len(batch["markets"]))

Usage (callback, blocking)::

    sbs.run_match(event, lambda upd: print(upd["market_key"], upd["odds"]))

Snapshot of the latest state of every market::

    sock.state            # {market_key: parsed market dict}

Build a topic without factsCenter (e.g. from a live-list event)::

    sbs.odds_topic_from_event(event)          # event: factsCenter/event data OR live-list item
    sbs.odds_topic("sr:sport:1", "sr:category:252", "sr:tournament:176",
                   "sr:match:72759612", live=True)

CLI::

    python -m Database.Get_data.sportybet_api.odds_socket 72759612 --seconds 120
    python -m Database.Get_data.sportybet_api.odds_socket --topic "1^252^sr:tournament:176^sr:match:72759612^1^~^~^odds" --seconds 120

No Chrome/Selenium needed.  ``api_data.fetch_live_snapshot()`` remains the
REST-based full-market snapshot (factsCenter is rate-limited: do not poll it).
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import uuid
from datetime import datetime, timezone

try:
    import websocket  # websocket-client
except ImportError as e:  # pragma: no cover
    raise ImportError("sportybet_socket needs the 'websocket-client' package "
                      "(import name: websocket)") from e

__all__ = [
    "SportyBetSocket", "SOCKET_URL", "odds_topic", "odds_topic_from_event",
    "status_topics_from_event", "match_topic_base", "parse_outcome_string",
    "parse_market_body", "parse_odds_body", "market_key_of", "odds_batches",
    "iter_match_odds", "run_match",
]

SOCKET_URL = "wss://alive-ng.sportybet.com/socket.io/?EIO=3&transport=websocket"
DEFAULT_PRODUCT_CODE = 7          # window.__countryConfig__.productCode for /ng/
PUSH_TYPE_GROUP = "GROUP"
PUSH_TYPE_SPECIAL = "SPECIAL"
PUSH_TYPE_MULTI = "MULTI"
HEADERS = [
    "Origin: https://www.sportybet.com",
    "Referer: https://www.sportybet.com/ng/",
    "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
]


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ------------------------------------------------------------------ topic helpers
def _vq(value) -> str:
    """The page's vq(): last colon segment. 'sr:sport:1' -> '1'."""
    if value is None:
        return ""
    return str(value).rsplit(":", 1)[-1]


def odds_topic(sport, category, tournament, event_id, live=True):
    """Build the whole-match odds topic from raw factsCenter id fields.

    sport / category: either the raw id ("sr:sport:1") or just the numeric
    value ("1"); tournament: RAW tournament id ("sr:tournament:176");
    event_id: RAW "sr:match:...". live=False -> prematch m=3.
    """
    m = 1 if live else 3
    return f"{_vq(sport)}^{_vq(category)}^{tournament}^{event_id}^{m}^~^~^odds"


def _event_parts(event):
    sport = event.get("sport") or {}
    cat = sport.get("category") or event.get("category") or {}
    tour = cat.get("tournament") or event.get("tournament") or {}
    return {
        "sport_id": sport.get("id"),
        "category_id": cat.get("id"),
        "tournament_id": tour.get("id"),
        "event_id": event.get("eventId") or event.get("event_id") or event.get("id"),
        "status": event.get("status"),
    }


def match_topic_base(event, live=None):
    """`g` = sportVal^categoryVal^tournamentId^eventId (the page builds all its
    subscriptions on this prefix).  Returns (g, m)."""
    p = _event_parts(event)
    if live is None:
        live = str(p["status"]) != "0"          # page: 0==+status ? 3 : 1
    m = 1 if live else 3
    g = f"{_vq(p['sport_id'])}^{_vq(p['category_id'])}^{p['tournament_id']}^{p['event_id']}"
    return g, m


def odds_topic_from_event(event, live=None):
    """Whole-match odds topic from a factsCenter/event data dict or a live-list
    event item (both carry sport.id / sport.category.id / sport.category.tournament.id)."""
    g, m = match_topic_base(event, live)
    return f"{g}^{m}^~^~^odds"


def status_topics_from_event(event, live=None):
    """Topics the page also subscribes to: `g^m^~^~^status` (per-market status
    wildcard) and `g^status` (match status incl. clock/score)."""
    g, m = match_topic_base(event, live)
    return [f"{g}^{m}^~^~^status", f"{g}^status"]


def market_topic_from_event(event, market_id, specifier="", live=None):
    """Per-market odds topic: g^m^<marketId>^<specifier>^odds  ('~' if none)."""
    g, m = match_topic_base(event, live)
    spec = specifier if specifier not in (None, "", "~") else "~"
    return f"{g}^{m}^{market_id}^{spec}^odds"


# ------------------------------------------------------------------ body parsing
def _to_float(value):
    if value is None:
        return None
    try:
        s = str(value).strip()
        return float(s) if s != "" else None
    except (TypeError, ValueError):
        return None


def market_key_of(market_id, specifier=""):
    """Stable dict key for a market: '18|total=2.5' (or just '1')."""
    spec = specifier or ""
    if spec in ("~", "None"):
        spec = ""
    return f"{market_id}|{spec}" if spec else str(market_id)


def parse_outcome_string(text):
    """'1718#Home/Draw & Yes#4.90#1###0.1510886622'
    -> {outcome_id, desc, odds, active, probability, extras}."""
    p = str(text).split("#")
    active_raw = p[3] if len(p) > 3 else "1"
    return {
        "outcome_id": p[0] if len(p) > 0 else "",
        "desc": p[1] if len(p) > 1 else "",
        "odds": _to_float(p[2]) if len(p) > 2 else None,
        "active": str(active_raw).strip().lower() in ("1", "true"),
        "active_raw": active_raw,
        "probability": _to_float(p[6]) if len(p) > 6 else None,
        "extras": p[4:6] if len(p) > 6 else [],
    }


def _decode_json_body(body):
    """Accept base64 body (what the socket sends) or already-JSON list."""
    if isinstance(body, (list, dict)):
        return body
    s = str(body or "")
    if s.lstrip().startswith(("[", "{")):
        return json.loads(s)
    return json.loads(base64.b64decode(s).decode("utf-8"))


def parse_market_body(topic, body):
    """Decode one `ret` body (base64) for an odds topic -> parsed market dict.

    Returns dict:
      topic, market_id, specifier, market_key, name, group, status, active,
      description, timestamp_ms, timestamp, received_at,
      outcomes: [{outcome_id, desc, odds, active, probability, extras}],
      odds: {desc: odds}, odds_by_id: {outcome_id: odds}, probability_by_desc.
    """
    data = _decode_json_body(body)
    if not isinstance(data, list) or len(data) < 9:
        raise ValueError(f"unexpected odds body shape: {str(data)[:120]}")
    td = data[0] if isinstance(data[0], str) and "^" in data[0] else topic
    parts = str(td).split("^")
    market_id = parts[5] if len(parts) > 5 else ""
    specifier = parts[6] if len(parts) > 6 else ""
    if specifier == "~":
        specifier = ""
    outcomes = [parse_outcome_string(x) for x in (data[8] or [])]
    ts_raw = data[7]
    try:
        ts_ms = int(ts_raw)
    except (TypeError, ValueError):
        ts_ms = None
    return {
        "topic": td,
        "market_id": market_id,
        "specifier": specifier,
        "market_key": market_key_of(market_id, specifier),
        "name": data[3],
        "group": data[4],
        "status": data[2],
        "active": data[5],
        "description": data[6],
        "timestamp_ms": ts_ms,
        "timestamp": (datetime.fromtimestamp(ts_ms / 1000, timezone.utc).isoformat()
                      if ts_ms else None),
        "received_at": _utcnow_iso(),
        "outcomes": outcomes,
        "odds": {o["desc"]: o["odds"] for o in outcomes},
        "odds_by_id": {o["outcome_id"]: o["odds"] for o in outcomes},
        "probability": {o["desc"]: o["probability"] for o in outcomes},
    }


def parse_odds_body(body, topic=""):
    """Alias for parse_market_body (body first) — convenience for tests."""
    return parse_market_body(topic, body)


# ------------------------------------------------------------------ socket class
class SportyBetSocket:
    """Thin EIO3 / socket.io-v2 client for SportyBet's live odds push.

    Parameters
    ----------
    account_id : optional logged-in userId cookie (only needed for pushType
                 MULTI; GROUP, the page's own mode, works anonymously).
    on_update  : optional callback(parsed_market_dict) used by run().
    auto_reconnect : reconnect + re-subscribe on connection loss / ping timeout.
    heartbeat_interval : seconds between engine.io `2` pings (server sends 3).
    recv_timeout : websocket read timeout (loop tick), seconds.
    logger : callable(str) for diagnostic messages (default: silent).

    Public attributes
    -----------------
    state : {market_key: parsed market dict} — latest state of every market seen
    topics : list of (topic, push_type) currently subscribed
    stats : counters (connects, rets, odds_updates, resp)
    """

    def __init__(self, topics=None, *, device_id=None,
                 product_code=DEFAULT_PRODUCT_CODE, dev_type="WEB",
                 socket_url=SOCKET_URL,
                 origin="https://www.sportybet.com",
                 referer="https://www.sportybet.com/ng/",
                 user_agent=None,
                 account_id=None, auto_reconnect=True, heartbeat_interval=25.0,
                 recv_timeout=1.0, connect_timeout=15.0, max_backoff=30.0,
                 logger=None, on_update=None, may_connect=None, on_connect_error=None):
        # may_connect() -> False: do not open a connection now (e.g. refused, cooling down)
        self.may_connect = may_connect
        self.on_connect_error = on_connect_error
        # kept between updates() calls: live_runner calls updates(max_seconds=1) in a
        # loop, and a local backoff there meant one connection attempt per second
        self._backoff = 1.0
        self._next_connect = 0.0
        self._connected_at = 0.0
        self.topics = []  # list[(topic, push_type)]
        for t in (topics or []):
            if isinstance(t, (tuple, list)):
                self.add_topic(t[0], t[1])
            else:
                self.add_topic(t)
        self.device_id = device_id or str(uuid.uuid4())
        self.product_code = product_code
        self.dev_type = dev_type
        self.socket_url = socket_url
        self.headers = [
            f"Origin: {origin}",
            f"Referer: {referer}",
            "User-Agent: " + (user_agent or (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36")),
        ]
        self.account_id = account_id
        self.auto_reconnect = auto_reconnect
        self.heartbeat_interval = heartbeat_interval
        self.recv_timeout = recv_timeout
        self.connect_timeout = connect_timeout
        self.max_backoff = max_backoff
        self.logger = logger or (lambda msg: None)
        self.on_update = on_update

        self.state = {}
        self.stats = {"connects": 0, "messages": 0, "ret": 0, "odds_updates": 0,
                      "resp": 0, "pings_sent": 0, "subs_sent": 0}
        self.last_ret_codes = []

        self._ws = None
        self._request_id = 0
        self._ping_interval = 25.0
        self._ping_timeout = 20.0
        self._last_ping = 0.0
        self._last_pong = 0.0
        # subscription bookkeeping: requestId -> (topic, push_type); rejections
        # (retCode != 1, seen intermittently as retCode 2) are re-sent a few times.
        self._pending_subs = {}
        self._retry_queue = []          # [(due_epoch, topic, push_type)]
        self._retry_counts = {}

    # ---- topics
    def add_topic(self, topic, push_type=PUSH_TYPE_GROUP):
        pair = (topic, push_type)
        if pair not in self.topics:
            self.topics.append(pair)
        if self._ws is not None:
            try:
                self._send_sub(topic, push_type)
            except Exception as e:
                self.logger(f"subscribe-send failed: {e!r}")
        return topic

    # alias
    subscribe = add_topic

    def subscribe_match(self, event=None, *, event_id=None, live=None,
                        include_status=True, push_type=PUSH_TYPE_GROUP,
                        market_ids=None):
        """Subscribe to a match's odds (whole-match wildcard by default).

        `event` is a factsCenter/event `data` dict OR a live-list event item
        (the fields sport.id / sport.category.id / sport.category.tournament.id /
        eventId / status are used).  Alternatively pass raw `event_id` ONLY if
        you already called add_topic(...) yourself.

        market_ids: optional iterable of market ids -> per-market topics instead
        of the wildcard (same GROUP feed).
        Returns the list of topics added.
        """
        if event is None:
            if not event_id:
                raise ValueError("event or event_id required")
            topic = (f"1^0^sr:tournament:0^{event_id}^{1 if live is not False else 3}^~^~^odds")
            self.add_topic(topic, push_type)
            return [topic]
        added = []
        if market_ids:
            for mid in market_ids:
                t = market_topic_from_event(event, mid, "", live)
                self.add_topic(t, push_type)
                added.append(t)
        else:
            t = odds_topic_from_event(event, live)
            self.add_topic(t, push_type)
            added.append(t)
        if include_status:
            for st in status_topics_from_event(event, live):
                self.add_topic(st, push_type)
                added.append(st)
        return added

    # ---- low level send
    def _next_rid(self):
        self._request_id += 1
        return self._request_id

    def _emit_data(self, payload_obj):
        self._ws.send("42" + json.dumps(["data", payload_obj]))
        self.stats["messages"] += 1

    def _send_reg(self):
        rid = self._next_rid()
        o = {"devType": self.dev_type, "deviceId": self.device_id,
             "requestId": rid, "productCode": self.product_code}
        self._emit_data({"type": "reg", "data": json.dumps(o)})

    def _send_sub(self, topic, push_type=PUSH_TYPE_GROUP):
        rid = self._next_rid()
        o = {"topic": topic, "subType": "SUB", "pushType": push_type,
             "requestId": rid, "productCode": self.product_code}
        if push_type == PUSH_TYPE_MULTI and self.account_id:
            o["accountId"] = self.account_id
        self._emit_data({"type": "sub", "data": json.dumps(o)})
        self._pending_subs[rid] = (topic, push_type)
        self.stats["subs_sent"] += 1

    def _schedule_sub_retry(self, request_id, ret_code):
        """A sub was refused (retCode != 1, sporadically retCode 2): re-send it
        with a small backoff instead of running a connection without odds."""
        key = self._pending_subs.get(request_id)
        if not key:
            return
        n = self._retry_counts.get(key, 0)
        if n >= 5:
            return
        self._retry_counts[key] = n + 1
        self._retry_queue.append((time.time() + 0.5 * (n + 1), key[0], key[1]))
        self.logger(f"sub retCode {ret_code} requestId {request_id} -> retry #{n + 1}")

    def _run_due_retries(self):
        if not self._retry_queue:
            return
        now = time.time()
        keep = []
        for due, topic, pt in self._retry_queue:
            if due <= now:
                try:
                    self._send_sub(topic, pt)
                except Exception:
                    keep.append((due + 0.5, topic, pt))
            else:
                keep.append((due, topic, pt))
        self._retry_queue = keep

    def _send_ping(self):
        self._ws.send("2")
        self.stats["pings_sent"] += 1
        self._last_ping = time.time()

    # ---- connection
    def close(self):
        ws, self._ws = self._ws, None
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass

    def connect(self, timeout=None):
        """Open the websocket, complete EIO open + socket.io 40 + send reg."""
        timeout = timeout or self.connect_timeout
        self.close()
        ws = websocket.create_connection(self.socket_url, header=self.headers, timeout=timeout)
        t0 = time.time()
        got_open = False
        # engine.io OPEN packet: 0{...json...}
        while time.time() - t0 < timeout:
            try:
                m = ws.recv()
            except Exception:
                break
            if isinstance(m, str) and m.startswith("0{"):
                try:
                    j = json.loads(m[1:])
                    self._ping_interval = float(j.get("pingInterval", 25000)) / 1000.0
                    self._ping_timeout = float(j.get("pingTimeout", 20000)) / 1000.0
                except Exception:
                    pass
                got_open = True
                break
        if not got_open:
            try:
                ws.close()
            except Exception:
                pass
            raise ConnectionError("no Engine.IO OPEN packet from SportyBet socket")
        # socket.io CONNECT packet '40' (may be preceded by engine pings)
        while time.time() - t0 < timeout:
            try:
                m = ws.recv()
            except Exception:
                break
            if m == "40":
                break
            if m == "2":
                try:
                    ws.send("3")
                except Exception:
                    pass
        ws.settimeout(self.recv_timeout)
        self._ws = ws
        self._last_ping = time.time()
        self._last_pong = time.time()
        self._pending_subs = {}
        self._retry_queue = []
        self._retry_counts = {}
        self.stats["connects"] += 1
        self._send_reg()
        self.logger(f"connected (sid open, pingInterval={self._ping_interval}s)")

    # ---- receive loop
    def _handle_frame(self, raw):
        """Process one websocket text frame. Returns a parsed odds update or None."""
        if raw == "2":                       # server ping -> pong
            self._ws.send("3")
            return None
        if raw == "3":                       # pong to our ping
            self._last_pong = time.time()
            return None
        if raw == "40" or not isinstance(raw, str):
            return None
        if not raw.startswith("42"):
            return None
        try:
            arr = json.loads(raw[2:])
            o = arr[1] if isinstance(arr, list) and len(arr) > 1 else None
        except Exception:
            return None
        if not isinstance(o, dict):
            return None
        typ = o.get("type")
        if typ == "resp":
            self.stats["resp"] += 1
            try:
                d = json.loads(o.get("data") or "{}")
                self.last_ret_codes.append(d)
                rc = d.get("retCode")
                rid = d.get("requestId")
                if rc == 1:
                    key = self._pending_subs.get(rid)
                    if key:
                        self._retry_counts.pop(key, None)
                else:
                    self._schedule_sub_retry(rid, rc)
            except Exception:
                pass
            return None
        if typ != "ret":
            return None
        self.stats["ret"] += 1
        try:
            inner = json.loads(o.get("data") or "{}")
        except Exception:
            return None
        topic = inner.get("topic") or ""
        if not topic.endswith("^odds"):
            # status / other topics are acknowledged but not yielded by updates()
            return None
        try:
            rec = parse_market_body(topic, inner.get("body") or "")
        except Exception as e:
            self.logger(f"parse error: {e!r}")
            return None
        rec["push_type"] = inner.get("pushType")
        self.state[rec["market_key"]] = rec
        self.stats["odds_updates"] += 1
        return rec

    def updates(self, *, max_seconds=None, stop_event=None, reconnect=None):
        """Generator of parsed per-market odds updates (dict).

        Each yield is one `ret` for one market (see parse_market_body).  Many
        yields share the same `timestamp_ms` -> one server batch.
        Reconnects automatically (re-subscribing self.topics) unless disabled.
        """
        reconnect = self.auto_reconnect if reconnect is None else reconnect
        t_start = time.time()
        while True:
            if max_seconds is not None and time.time() - t_start >= max_seconds:
                return
            if stop_event is not None and stop_event.is_set():
                return
            if self._ws is None:
                if reconnect and time.time() < self._next_connect:
                    time.sleep(0.2)
                    continue
                if self.may_connect is not None and not self.may_connect():
                    if not reconnect:
                        raise ConnectionError("not allowed to connect now")
                    self._next_connect = time.time() + 15
                    continue
                try:
                    self.connect()
                    for topic, pt in list(self.topics):
                        self._send_sub(topic, pt)
                    self._connected_at = time.time()
                except Exception as e:
                    self.logger(f"connect failed: {str(e)[:200]!r}")
                    self.close()
                    if self.on_connect_error is not None:
                        self.on_connect_error(e)
                    if not reconnect:
                        raise
                    self._wait_before_connect()
                    continue
            try:
                self._ws.settimeout(self.recv_timeout)
                try:
                    raw = self._ws.recv()
                except websocket.WebSocketTimeoutException:
                    raw = None
                except Exception as e:
                    raise ConnectionError(f"recv failed: {e!r}")
            except Exception as e:
                self.logger(f"connection lost: {e!r}")
                self.close()
                if not reconnect:
                    raise
                self._wait_before_connect()
                continue
            now = time.time()
            self._run_due_retries()
            if raw:
                try:
                    rec = self._handle_frame(raw)
                except Exception as e:
                    self.logger(f"frame error: {e!r}")
                    rec = None
                if rec is not None:
                    yield rec
            # heartbeat: engine.io v3 client pings server every pingInterval
            try:
                if now - self._last_ping >= self.heartbeat_interval:
                    self._send_ping()
                if now - self._last_pong > self._ping_interval + self._ping_timeout + 5:
                    raise ConnectionError("ping timeout")
            except ConnectionError:
                self.logger("ping timeout -> reconnect")
                self.close()
                if not reconnect:
                    raise
                self._wait_before_connect()

    def _wait_before_connect(self):
        """Next attempt after 1, 2, 4 ... max_backoff s; a connection that held resets it."""
        if self._connected_at and time.time() - self._connected_at > 60:
            self._backoff = 1.0
        self._connected_at = 0.0
        self._next_connect = time.time() + min(self._backoff, self.max_backoff)
        self._backoff = min(self._backoff * 2, self.max_backoff)

    def odds_batches(self, *, max_seconds=None, stop_event=None, reconnect=None,
                     gap=1.0):
        """Generator of batches: group `updates()` by their payload timestamp.

        Yields {"timestamp_ms", "timestamp", "markets": {market_key: parsed},
                "n": len(markets)}.

        A batch is flushed once `gap` seconds have passed with no new update for
        it (or immediately when a different timestamp arrives), so it is yielded
        promptly after the server burst — it does NOT wait for the next odds
        change.  A burst may occasionally be split across two yields if the
        server sends it spaced > gap apart; merge by `timestamp_ms` if you need
        the complete snapshot.  `updates()` is the immediate per-market interface.
        """
        t_start = time.time()
        cur_ts = None
        cur = {}
        last_update_t = None
        while True:
            if max_seconds is not None and time.time() - t_start >= max_seconds:
                break
            if stop_event is not None and stop_event.is_set():
                break
            remain = None if max_seconds is None else max(0.05, max_seconds - (time.time() - t_start))
            step = gap if remain is None else min(gap, remain)
            for upd in self.updates(max_seconds=step, stop_event=stop_event,
                                    reconnect=reconnect):
                last_update_t = time.time()
                ts = upd.get("timestamp_ms")
                if cur_ts is not None and ts != cur_ts and cur:
                    yield {"timestamp_ms": cur_ts, "timestamp": upd_prev_ts(cur_ts),
                           "markets": cur, "n": len(cur)}
                    cur = {}
                cur_ts = ts
                cur[upd["market_key"]] = upd
            # flush only after `gap` seconds of real idle time since the last msg
            if cur and last_update_t is not None and (time.time() - last_update_t) >= gap - 0.05:
                yield {"timestamp_ms": cur_ts, "timestamp": upd_prev_ts(cur_ts),
                       "markets": cur, "n": len(cur)}
                cur = {}
                cur_ts = None
        if cur:
            yield {"timestamp_ms": cur_ts, "timestamp": upd_prev_ts(cur_ts),
                   "markets": cur, "n": len(cur)}

    def run(self, on_update=None, *, max_seconds=None, stop_event=None,
            reconnect=None):
        """Blocking loop: call on_update(parsed_market_dict) for every odds update."""
        cb = on_update or self.on_update
        n = 0
        for upd in self.updates(max_seconds=max_seconds, stop_event=stop_event,
                                reconnect=reconnect):
            n += 1
            if cb is not None:
                try:
                    cb(upd)
                except Exception as e:
                    self.logger(f"on_update raised: {e!r}")
        return n

    def __enter__(self):
        self.connect()
        for topic, pt in list(self.topics):
            self._send_sub(topic, pt)
        return self

    def __exit__(self, *exc):
        self.close()
        return False


def upd_prev_ts(ts_ms):
    try:
        return datetime.fromtimestamp(int(ts_ms) / 1000, timezone.utc).isoformat()
    except Exception:
        return None


# ------------------------------------------------------------------ convenience
def odds_batches(updates, *_a, **_k):
    """Group an iterable of parsed updates by timestamp_ms (pure function)."""
    cur_ts = None
    cur = {}
    for upd in updates:
        ts = upd.get("timestamp_ms")
        if cur_ts is not None and ts != cur_ts and cur:
            yield {"timestamp_ms": cur_ts, "timestamp": upd_prev_ts(cur_ts),
                   "markets": cur, "n": len(cur)}
            cur = {}
        cur_ts = ts
        cur[upd["market_key"]] = upd
    if cur:
        yield {"timestamp_ms": cur_ts, "timestamp": upd_prev_ts(cur_ts),
               "markets": cur, "n": len(cur)}


def iter_match_odds(event, *, include_status=False, auto_reconnect=True,
                    max_seconds=None, stop_event=None, logger=None):
    """One-liner iterator: subscribe to an event dict and yield parsed updates."""
    sock = SportyBetSocket(auto_reconnect=auto_reconnect, logger=logger)
    sock.subscribe_match(event, include_status=include_status)
    try:
        yield from sock.updates(max_seconds=max_seconds, stop_event=stop_event)
    finally:
        sock.close()


def run_match(event, on_update, *, include_status=False, max_seconds=None,
              stop_event=None, logger=None):
    """One-liner blocking callback runner. Returns number of updates."""
    sock = SportyBetSocket(on_update=on_update, logger=logger)
    sock.subscribe_match(event, include_status=include_status)
    try:
        return sock.run(on_update, max_seconds=max_seconds, stop_event=stop_event)
    finally:
        sock.close()


# ------------------------------------------------------------------ CLI demo
def _cli():
    ap = argparse.ArgumentParser(description="SportyBet live odds socket client (EIO3, GROUP)")
    ap.add_argument("match_id", nargs="?", help="SportyBet match id (uses factsCenter/event once to build the topic)")
    ap.add_argument("--topic", help="raw odds topic; skips the factsCenter call")
    ap.add_argument("--seconds", type=float, default=120.0)
    ap.add_argument("--batches", action="store_true", help="print grouped batches instead of per-market lines")
    a = ap.parse_args()

    sock = SportyBetSocket()
    if a.topic:
        sock.add_topic(a.topic)
        print("topic:", a.topic)
    elif a.match_id:
        from Database.Get_data.sportybet_api import api_data
        ev = api_data.factscenter_event(a.match_id)
        ts = sock.subscribe_match(ev)
        print("topics:", ts)
    else:
        ap.error("pass match_id or --topic")

    if a.batches:
        for b in sock.odds_batches(max_seconds=a.seconds):
            print(f"[batch] ts={b['timestamp_ms']} n={b['n']}")
            for k in ("1", "18|total=2.5", "18|total=3.5"):
                if k in b["markets"]:
                    print("   ", k, b["markets"][k]["name"], b["markets"][k]["odds"])
    else:
        for upd in sock.updates(max_seconds=a.seconds):
            print(f"[{upd['received_at'][11:23]}] {upd['market_key']:<22} {upd['name']:<32} "
                  f"ts={upd['timestamp_ms']} odds={upd['odds']}")
    print("stats:", sock.stats)
    sock.close()


if __name__ == "__main__":
    _cli()
