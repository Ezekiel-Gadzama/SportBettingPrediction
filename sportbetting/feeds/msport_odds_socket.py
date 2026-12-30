"""MSport odds push — same GROUP topic encoding as SportyBet UOF family (EIO4, product 3000).

Page bundles reference ``wss://wsxx.msport.com`` for prematch; live pipeline uses
``wsng.msport.com`` for status.  We try both when collecting odds updates.
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Iterator

try:
    import websocket
except ImportError as e:
    raise ImportError("msport_odds_socket needs websocket-client") from e

from Database.Get_data.sportybet_api import odds_socket as sbs

PRODUCT = 3000
URLS = (
    "wss://wsxx.msport.com/socket.io/?EIO=4&transport=websocket",
    "wss://wsng.msport.com/socket.io/?EIO=4&transport=websocket",
)
HEADERS = ["Origin: https://www.msport.com", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64)"]


def _connect(url: str):
    return websocket.create_connection(url, timeout=15, header=HEADERS)


def collect_odds_updates(
    event_uof: dict,
    *,
    max_seconds: float = 30.0,
    live: bool | None = None,
) -> Iterator[dict]:
    """Yield parsed market dicts (same shape as SportyBetSocket state values)."""
    topic = sbs.odds_topic_from_event(event_uof, live=live)
    end = time.time() + max_seconds
    for url in URLS:
        if time.time() >= end:
            break
        ws = None
        try:
            ws = _connect(url)
            ws.settimeout(2.0)
            registered = False
            rid = 1

            def send(typ: str, obj: dict):
                nonlocal rid
                payload = json.dumps(
                    ["data", {"type": typ, "data": json.dumps(obj, separators=(",", ":"))}],
                    separators=(",", ":"),
                )
                ws.send("42" + payload)

            while time.time() < end:
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", "replace")
                if raw.startswith("0"):
                    ws.send("40")
                    continue
                if raw == "2":
                    ws.send("3")
                    continue
                if raw.startswith("40") and not registered:
                    send("reg", {
                        "devType": "WEB",
                        "deviceId": str(uuid.uuid4()),
                        "requestId": rid,
                        "productCode": PRODUCT,
                    })
                    rid += 1
                    continue
                if not raw.startswith("42"):
                    continue
                body = json.loads(raw[2:])[1]
                inner = json.loads(body["data"]) if isinstance(body.get("data"), str) else body
                if body.get("type") == "resp" and not registered:
                    if str(inner.get("retCode")) in ("SUCCESS", "1", "0"):
                        registered = True
                        send("sub", {
                            "topic": topic,
                            "subType": "SUB",
                            "pushType": "GROUP",
                            "requestId": rid,
                            "productCode": PRODUCT,
                        })
                        rid += 1
                    continue
                if body.get("type") != "ret" or not inner.get("body"):
                    continue
                try:
                    parsed = sbs.parse_market_body(topic, inner.get("body"))
                except (ValueError, json.JSONDecodeError):
                    continue
                yield parsed
        except Exception:
            continue
        finally:
            if ws:
                try:
                    ws.close()
                except Exception:
                    pass